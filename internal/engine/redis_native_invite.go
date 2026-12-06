package engine

import (
	"context"
	"errors"
	"time"

	"github.com/emiago/sipgo/sip"
	"github.com/emiago/sipgo/sip/portable"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"sipbridge/internal/capture"
	"sipbridge/internal/control"
	pb "sipbridge/internal/controlpb"
	"sipbridge/internal/rediscore"
)

// receiveInitialInvite is a private qualification boundary; the serving
// selector remains unchanged until the complete UAS lifecycle qualifies.
func (e *redisNative) receiveInitialInvite(parent context.Context, peer *control.Peer, flow *pb.FlowRef, message portable.Message) error {
	if !validPolicyFlow(flow) || !sameProcess(flow.Ingress, e.cfg.Process) {
		return errors.New("invalid initial INVITE flow")
	}
	witness, err := e.controllerWitness(peer)
	if err != nil {
		return err
	}
	facts, err := message.Facts()
	if err != nil || !facts.IsRequest || facts.Method != sip.INVITE || facts.ToTag != "" {
		return errors.New("fresh initial INVITE required")
	}
	deadline := requestDecisionDeadline(parent, e.cfg.Limits, true)
	ctx, cancel, store, err := e.operation(parent, deadline)
	if err != nil {
		return err
	}
	defer cancel()
	id, incarnation, requestID := uuid.NewString(), uuid.NewString(), uuid.NewString()
	ref := &pb.ContextRef{Id: id, Owner: proto.Clone(e.cfg.Process).(*pb.ProcessRef), State: &pb.StateRef{Authority: e.StateAuthority(), GroupId: id, Incarnation: incarnation, CallId: facts.CallID}}
	localTag := nativeCompactIdentity(e.cfg.StateIdentityKey, "native-invite-tag", id, incarnation)
	presentation, err := receiveRedisInvite(ctx, store, redisRegisterReceive{IdentityKey: e.cfg.StateIdentityKey, Context: ref, Authority: e.StateAuthority(), Application: peer.Application(), Executor: e.cfg.Process, Lease: witness, Flow: flow, Message: message, RequestID: requestID, LocalTag: localTag, Timer: rediscore.TimerAssignment{Worker: e.worker, Epoch: e.cfg.Process.Epoch, Term: e.cfg.Process.Epoch}, Deadline: deadline})
	if err != nil {
		return err
	}
	remaining := time.Until(deadline).Milliseconds()
	if ctx.Err() != nil || remaining <= 0 {
		return rediscore.ErrUnknown
	}
	capture.Hold(parent, captureContextKey(ref), deadline.Add(50*time.Millisecond), func(lookup context.Context) string {
		observed, observeErr := store.ObserveContext(lookup, ref.Id, ref.State.Incarnation, "r:context")
		if observeErr != nil {
			return ""
		}
		current, decodeErr := decodeNativeContext(observed.View.Records["r:context"])
		if decodeErr != nil || !proto.Equal(current.Context, ref) {
			return ""
		}
		return current.NativeCallId
	})
	if err := peer.SendWithin(ctx, &pb.Envelope{CorrelationId: uuid.NewString(), RemainingBudgetMs: uint32(min(requestPresentationBudget(presentation), remaining)), Payload: &pb.Envelope_Request{Request: presentation}}); err != nil {
		e.cfg.Capture.Bind(captureContextKey(ref), "")
		return err
	}
	return nil
}
