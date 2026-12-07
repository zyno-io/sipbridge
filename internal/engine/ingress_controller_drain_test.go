package engine

import (
	"context"
	"testing"

	"github.com/emiago/sipgo/sip"
	"github.com/emiago/sipgo/sip/portable"
	"sipbridge/internal/control"
	pb "sipbridge/internal/controlpb"
)

func TestDirectIngressRoutesFreshInvitesAwayFromDrainingController(t *testing.T) {
	process := &pb.ProcessRef{InstanceId: "sip", Epoch: "one"}
	firstProcess := &pb.ProcessRef{InstanceId: "controller-a", Epoch: "one"}
	secondProcess := &pb.ProcessRef{InstanceId: "controller-b", Epoch: "one"}
	server, first, second := publicationControllerPair(t, process, firstProcess, secondProcess)
	setStatus := func(controller publicationTestController, admitCalls bool) {
		t.Helper()
		writeControllerEnvelope(t, controller.ctx, controller.connection, &pb.Envelope{SessionId: controller.session, CorrelationId: "status",
			Payload: &pb.Envelope_Status{Status: &pb.SessionStatus{
				RetainedReady: true, BindingsReady: true, AdmitCalls: admitCalls, AdmitSubscriptions: true, Draining: !admitCalls,
			}}})
		writeControllerEnvelope(t, controller.ctx, controller.connection, &pb.Envelope{SessionId: controller.session, CorrelationId: "barrier",
			Payload: &pb.Envelope_Ping{Ping: &pb.Heartbeat{Nonce: "barrier"}}})
		if readControllerEnvelope(t, controller.ctx, controller.connection).GetPong().GetNonce() != "barrier" {
			t.Fatal("controller status barrier failed")
		}
	}

	var recipients []string
	ingress := NewIngress(process, server, "", 1, IngressOptions{
		PreferredController: firstProcess.InstanceId,
		DirectRequest: func(_ context.Context, peer *control.Peer, _ *pb.FlowRef, _ *pb.SipMessage, _ sip.Message, _ portable.Message) error {
			recipients = append(recipients, peer.Process().InstanceId)
			return nil
		},
	})
	flow := &physicalFlow{ref: &pb.FlowRef{Ingress: process, ConnectionId: "phone", Transport: "tls", SourceIp: "192.0.2.1", SourcePort: 5061}}
	route := func(method, toTag, wantPeer string, wantStatus int) {
		t.Helper()
		recipients = nil
		var refusals []int
		ingress.routeWithin(first.ctx, flow, stateTestRequest(method, 1, toTag, "drain-test"),
			func(status int) { refusals = append(refusals, status) }, func() { t.Fatal("unexpected state unavailability") })
		if wantPeer == "" {
			if len(recipients) != 0 || len(refusals) != 1 || refusals[0] != wantStatus {
				t.Fatalf("%s: want one SIP %d without presentation, got peers %v and refusals %v", method, wantStatus, recipients, refusals)
			}
		} else if len(refusals) != 0 || len(recipients) != 1 || recipients[0] != wantPeer {
			t.Fatalf("%s (To tag %q): want exactly one presentation to %s, got peers %v and refusals %v", method, toTag, wantPeer, recipients, refusals)
		}
	}

	setStatus(first, true)
	setStatus(second, true)
	route("INVITE", "", firstProcess.InstanceId, 0)
	setStatus(first, false)
	route("INVITE", "", secondProcess.InstanceId, 0)
	route("INVITE", "existing-dialog", firstProcess.InstanceId, 0)
	route("REGISTER", "", firstProcess.InstanceId, 0)
	route("SUBSCRIBE", "", firstProcess.InstanceId, 0)
	setStatus(second, false)
	route("INVITE", "", "", 503)

	ingress.directCompletion = func(context.Context, *pb.FlowRef, *pb.SipMessage, sip.Message, portable.Message) (bool, error) {
		return true, nil
	}
	ingress.routeWithin(first.ctx, flow, stateTestRequest("INVITE", 1, "", "retained-transaction"),
		func(status int) { t.Fatalf("native completion received SIP %d", status) },
		func() { t.Fatal("unexpected state unavailability") })
	if len(recipients) != 0 {
		t.Fatalf("native completion was presented to a controller: %v", recipients)
	}
}
