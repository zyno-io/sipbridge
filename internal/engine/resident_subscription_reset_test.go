package engine

import (
	"context"
	"strings"
	"testing"

	"github.com/emiago/sipgo/sip"
	"github.com/emiago/sipgo/sip/portable"
	"google.golang.org/protobuf/proto"
	"sipbridge/internal/control"
	pb "sipbridge/internal/controlpb"
)

func TestResidentSubscriptionResetUsesOwnedDialogsAndPreservesNewGeneration(t *testing.T) {
	e, peer, conn, ctx, session, writes, count := residentControlFixture(t, true)
	flow := residentDirectFlow(e)
	subscribe := func(id, event string, generation *uint64) (*residentContext, portable.Message) {
		t.Helper()
		message := stateTestRequest("SUBSCRIBE", 1, "", id)
		wire := strings.ReplaceAll(string(message.Wire), "redis-native-call@example.test", id+"@example.test")
		message.Wire = []byte(strings.Replace(wire, "Content-Length:", "Event: "+event+"\r\nExpires: 90\r\nContent-Length:", 1))
		request := residentDirectRequest(t, e, peer, conn, ctx, flow, message)
		decision := residentDirectDecision(request, 1, 200)
		decision.SubscriptionGeneration = generation
		result := residentSendDecision(t, ctx, conn, session, id, decision)
		if result.Certainty != pb.OperationResult_ACCEPTED {
			t.Fatal("initial SUBSCRIBE was refused", result)
		}
		c, err := e.findContext(request.Snapshot.Context)
		if err != nil {
			t.Fatal(err)
		}
		<-writes // acceptance response
		return c, portable.RestoreMessage(<-writes, "tls", "", "")
	}

	old, oldNotify := subscribe("old", "dialog;id=device", nil)
	current, _ := subscribe("current", "message-summary", proto.Uint64(2))
	replacement, resetConn, resetSession := residentSecondController(t, e, ctx, control.SubscriptionResetCapability)
	var presentedTo string
	ingress := NewIngress(e.cfg.Process, e.control, "", 1, IngressOptions{
		PreferredController:    peer.Process().InstanceId,
		SubscriptionGeneration: e.SubscriptionGeneration,
		DirectRequest: func(_ context.Context, selected *control.Peer, _ *pb.FlowRef, _ *pb.SipMessage, _ sip.Message, _ portable.Message) error {
			presentedTo = selected.SessionID()
			return nil
		},
	})
	assertRoute := func(method string, want *control.Peer) {
		t.Helper()
		presentedTo = ""
		ingress.routeWithin(ctx, &physicalFlow{ref: flow}, stateTestRequest(method, 1, "", "generation-routing"),
			func(status int) { t.Fatalf("%s rejected with %d", method, status) },
			func() { t.Fatalf("%s unavailable", method) })
		if presentedTo != want.SessionID() {
			t.Fatalf("%s presented to %s, want %s", method, presentedTo, want.SessionID())
		}
	}
	assertRoute("SUBSCRIBE", peer)
	reset := func(id string, generation uint64) *pb.OperationResult {
		t.Helper()
		writeControllerEnvelope(t, ctx, resetConn, &pb.Envelope{SessionId: resetSession, CorrelationId: id, RemainingBudgetMs: 2000,
			Payload: &pb.Envelope_SubscriptionReset{SubscriptionReset: &pb.SubscriptionReset{Generation: generation}}})
		for {
			frame := readControllerEnvelope(t, ctx, resetConn)
			if ping := frame.GetPing(); ping != nil {
				writeControllerEnvelope(t, ctx, resetConn, &pb.Envelope{SessionId: resetSession, CorrelationId: frame.CorrelationId, Payload: &pb.Envelope_Pong{Pong: ping}})
				continue
			}
			if frame.CorrelationId != id || frame.GetResult() == nil {
				t.Fatal("missing reset result", frame)
			}
			return frame.GetResult()
		}
	}
	if result := reset("reset", 2); result.Certainty != pb.OperationResult_COMPLETED {
		t.Fatal("reset did not schedule the terminal request", result)
	}

	var terminal portable.Message
	select {
	case wire := <-writes:
		terminal = portable.RestoreMessage(wire, "tls", "", "")
	case <-ctx.Done():
		t.Fatal("no terminal NOTIFY on the original flow")
	}
	facts, err := terminal.Facts()
	if err != nil {
		t.Fatal(err)
	}
	original, err := oldNotify.Facts()
	if err != nil {
		t.Fatal(err)
	}
	if facts.CallID != original.CallID || facts.FromTag != original.FromTag || facts.ToTag != original.ToTag || facts.CSeq != original.CSeq+1 ||
		!strings.Contains(string(terminal.WireBytes()), "Event: dialog;id=device\r\nSubscription-State: terminated;reason=deactivated\r\n") {
		t.Fatal("terminal NOTIFY lost its subscription identity", string(terminal.WireBytes()))
	}
	assertRoute("SUBSCRIBE", replacement)
	assertRoute("REGISTER", peer)
	assertRoute("INVITE", peer)
	if result := reset("reset-retry", 2); result.Certainty != pb.OperationResult_COMPLETED {
		t.Fatal("retry did not finish", result)
	}
	if result := reset("reset-stale", 1); result.Certainty != pb.OperationResult_NOT_ACCEPTED {
		t.Fatal("stale command lowered the fence", result)
	}
	current.mu.Lock()
	currentOK := current.subscriptionGeneration == 2 && !current.subscription.Terminating && !current.snapshot.Ended
	current.mu.Unlock()
	if !currentOK || count.Load() != 5 {
		t.Fatal("reset disturbed new-generation subscription or repeated a terminal send")
	}

	ack := func(notify portable.Message) {
		t.Helper()
		reply, err := portable.ResponseFor(notify, 200, "OK", nil, "")
		if err != nil {
			t.Fatal(err)
		}
		if handled, err := e.TryNativeCompletion(ctx, flow, &pb.SipMessage{Wire: reply.WireBytes()}); err != nil || !handled {
			t.Fatal("NOTIFY response did not complete natively", handled, err)
		}
	}
	ack(oldNotify)
	old.mu.Lock()
	waitingForTerminal := !old.snapshot.Ended && old.subscription.Final
	old.mu.Unlock()
	if !waitingForTerminal {
		t.Fatal("an earlier NOTIFY response ended the dialog before the terminal response")
	}
	ack(terminal)
	old.mu.Lock()
	ended := old.snapshot.Ended
	old.mu.Unlock()
	if !ended {
		t.Fatal("terminal NOTIFY response did not retire the old subscription")
	}
}
