package engine

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/emiago/sipgo/sip"
	"github.com/emiago/sipgo/sip/portable"
	"sipbridge/internal/admissionconfig"
	"sipbridge/internal/control"
	pb "sipbridge/internal/controlpb"
	"sipbridge/internal/rediscore"
)

type redisInviteSuccessFault string

const (
	lostSelectorReply redisInviteSuccessFault = "lost-selector-reply"
	slowSelectorReply redisInviteSuccessFault = "slow-selector-reply"
	selectorOutage    redisInviteSuccessFault = "selector-unavailable-until-deadline"
	lostCommitReply   redisInviteSuccessFault = "lost-commit-reply"
)

func TestRedisInviteSuccessCompletionAfterTransientSelectionFailure(t *testing.T) {
	for _, fault := range []redisInviteSuccessFault{lostSelectorReply, slowSelectorReply, selectorOutage, lostCommitReply} {
		t.Run(string(fault), func(t *testing.T) { testRedisNativeOpenUACCommand(t, 0, fault) })
	}
}

type redisInviteSuccessWire struct {
	ingress *Ingress
	flow    *physicalFlow
	phone   net.Conn
	reader  *bufio.Reader
	timing  chan IngressRouteTiming
}

func newRedisInviteSuccessWire(t *testing.T, process *pb.ProcessRef, server *control.Server, engine **redisNative, fault redisInviteSuccessFault) *redisInviteSuccessWire {
	t.Helper()
	local, phone := outboundStreamPair(t, "tls")
	limits := admissionconfig.Defaults()
	if fault == selectorOutage {
		limits.OrdinaryDecisionMS = 350
	}
	notes := make(chan IngressRouteTiming, 1)
	ingress := NewIngress(process, server, "sip.example.test:5061", 1, IngressOptions{
		Limits: &limits,
		DirectCompletion: func(ctx context.Context, flow *pb.FlowRef, msg *pb.SipMessage, parsed sip.Message, frozen portable.Message) (bool, error) {
			return (*engine).TryNativeCompletionParsed(ctx, flow, msg, parsed, frozen)
		},
		OnRouteTiming: func(note IngressRouteTiming) { notes <- note },
	})
	endpoint := local.RemoteAddr().(*net.TCPAddr)
	flow, err := ingress.addStream(local, endpoint.IP.String(), endpoint.Port, "tls")
	if err != nil {
		t.Fatal(err)
	}
	return &redisInviteSuccessWire{ingress: ingress, flow: flow, phone: phone, reader: bufio.NewReader(phone), timing: notes}
}

func (w *redisInviteSuccessWire) readInvite(t *testing.T, expected []byte) {
	t.Helper()
	wire := make([]byte, len(expected))
	if err := w.phone.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(w.reader, wire); err != nil || !bytes.Equal(wire, expected) {
		t.Fatal("initial INVITE did not arrive on the TLS flow", err)
	}
}

func testRedisInviteSuccessRecovery(t *testing.T, ctx context.Context, wire *redisInviteSuccessWire, fault redisInviteSuccessFault, proxy *redisReservationFaultProxy, root string, store *rediscore.Store, id rediscore.Identity, origin portable.Message) {
	t.Helper()
	contact := "<sips:phone@" + wire.phone.LocalAddr().String() + ">"
	final, err := portable.BuildResponseWithHeaders(origin, 200, "OK", nil, "phone-tag", contact, nil)
	if err != nil {
		t.Fatal(err)
	}
	facts, err := final.Facts()
	if err != nil {
		t.Fatal(err)
	}
	var lookups, droppedCommit atomic.Int32
	retry := make(chan struct{})
	isLookup := func(frame redisFaultFrame) bool {
		args := frame.children
		return len(args) >= 5 && string(args[2].scalar) == "2" && string(args[4].scalar) == root+"core:selectors"
	}
	proxy.mu.Lock()
	proxy.beforeCommand = func(frame redisFaultFrame) error {
		if !isLookup(frame) {
			return nil
		}
		attempt := lookups.Add(1)
		switch fault {
		case lostSelectorReply:
			if attempt == 1 {
				// Hold the first lookup until a new connection carries its retry.
				select {
				case <-retry:
				case <-proxy.ctx.Done():
				}
				return io.EOF
			}
			if attempt == 2 {
				close(retry)
			}
		case selectorOutage:
			return io.EOF
		}
		return nil
	}
	switch fault {
	case slowSelectorReply:
		proxy.afterReply = func(command, reply redisFaultFrame) error {
			if !isLookup(command) || len(reply.children) == 0 || string(reply.children[0].scalar) != "OK" {
				return nil
			}
			// Each real Redis result arrives later than the first read's 500 ms slice.
			timer := time.NewTimer(650 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
				return nil
			case <-proxy.ctx.Done():
				return proxy.ctx.Err()
			}
		}
	case lostCommitReply:
		proxy.afterReply = func(command, reply redisFaultFrame) error {
			args := command.children
			if len(args) < 5 || string(args[4].scalar) != root+"core:context:"+id.Context ||
				len(reply.children) != 2 || string(reply.children[0].scalar) != "OK" {
				return nil
			}
			for index := 5; index+1 < len(args); index++ {
				if strings.HasPrefix(string(args[index].scalar), "r:uac-response-") && string(args[index+1].scalar) == "set" {
					if droppedCommit.Add(1) == 1 {
						return io.EOF
					}
					break
				}
			}
			return nil
		}
	}
	proxy.mu.Unlock()
	if _, err := wire.phone.Write(final.WireBytes()); err != nil {
		t.Fatal(err)
	}
	var route IngressRouteTiming
	select {
	case route = <-wire.timing:
	case <-ctx.Done():
		t.Fatal("no route timing for the single TLS final response", ctx.Err())
	}
	if route.CallIDHash != diagnosticCallIDHash(facts.CallID) || route.SipStatus != 200 {
		t.Fatalf("route timing is missing the final response correlation: %+v", route)
	}
	if fault == selectorOutage {
		if route.Outcome != "completion-error" || route.CompletionStage != "transaction-lookup" || route.CompletionError != "datastore-unavailable" ||
			route.RemainingMS > 1 || route.TotalMS < route.InitialBudgetMS || lookups.Load() < 2 {
			t.Fatalf("failed lookups did not stop at the original ingress deadline: %+v, %d attempts", route, lookups.Load())
		}
	} else {
		if (fault == lostSelectorReply || fault == slowSelectorReply) && (route.Outcome != "native-completed" || lookups.Load() < 2) {
			t.Fatalf("the first TLS final was not recovered after the lookup stalled: %+v, %d attempts", route, lookups.Load())
		}
		if fault == lostCommitReply && (route.Outcome != "completion-error" || route.CompletionStage != "native-completion" || route.CompletionError != "publication-unknown" ||
			droppedCommit.Load() != 1 || lookups.Load() != 1) {
			t.Fatalf("uncertain publication repeated the final response: %+v, %d lookups, %d commits", route, lookups.Load(), droppedCommit.Load())
		}
		if err := wire.phone.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		var raw strings.Builder
		for {
			line, readErr := wire.reader.ReadString('\n')
			if readErr != nil {
				t.Fatal("callee did not receive the native ACK", readErr)
			}
			raw.WriteString(line)
			if line == "\r\n" {
				break
			}
		}
		ack, parseErr := sip.ParseMessage([]byte(raw.String()))
		if parseErr != nil || ack.CSeq() == nil || ack.CSeq().MethodName != sip.ACK || ack.CSeq().SeqNo != facts.CSeq || ack.CallID() == nil || ack.CallID().Value() != facts.CallID {
			t.Fatal("unexpected SIP output after the final response", parseErr)
		}
	}
	if err := wire.phone.SetReadDeadline(time.Now().Add(150 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := wire.reader.Peek(1); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal("unexpected extra SIP output", err)
	}
	view, err := store.Read(ctx, id, "r:context")
	if err != nil {
		t.Fatal(err)
	}
	call, err := decodeNativeContext(view.Records["r:context"])
	if err != nil {
		t.Fatal(err)
	}
	if fault == selectorOutage {
		if call.Answered || len(call.Dialogs) != 0 {
			t.Fatal("expired response created a native dialog")
		}
	} else if !call.Answered || len(call.Dialogs) != 1 {
		t.Fatal("the final response did not create exactly one answered dialog")
	}
}
