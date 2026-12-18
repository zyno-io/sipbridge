package engine

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/emiago/sipgo/sip"
	"github.com/emiago/sipgo/sip/portable"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	pb "sipbridge/internal/controlpb"
	"sipbridge/internal/nativepb"
	"sipbridge/internal/rediscore"
)

func (e *redisNative) prepareStandaloneDigest(s selectedRedisTransaction, tx portable.Transaction, response portable.Message, deadline time.Time) (*stateDigestChallenge, error) {
	metadata := s.procedure.Metadata
	if s.current.Ended || metadata.Credential.GetId() == "" || metadata.Credential.GetVersion() == "" ||
		metadata.DigestHandled || metadata.DigestAttempts >= stateDigestRetryLimit || !time.Now().Before(deadline) {
		return nil, nil
	}
	facts, err := response.Facts()
	if err != nil {
		return nil, err
	}
	header := "WWW-Authenticate"
	if facts.Status == 407 {
		header = "Proxy-Authenticate"
	}
	values, err := response.HeaderValues(header)
	if err != nil || len(values) == 0 {
		return nil, err
	}
	attempt := metadata.DigestAttempts + 1
	id := nativeIdentity(e.cfg.StateIdentityKey, "digest", s.selected.Identity.Incarnation, s.selected.Identity.Context,
		tx.Key, strconv.FormatUint(uint64(attempt), 10), string(response.WireBytes()))
	return &stateDigestChallenge{Origin: tx.Origin, Challenge: response, Credential: proto.Clone(metadata.Credential).(*pb.CredentialRef),
		Cnonce: id[:32], Count: int(attempt), Branch: sip.RFC3261BranchMagicCookie + id[32:], Attempt: attempt}, nil
}

// A retry replaces the existing procedure only after the original writer
// has acknowledged the settled output, so the old record layout stays valid.
func waitStandaloneWriteClosure(ctx context.Context, store *rediscore.Store, s selectedRedisTransaction, deadline time.Time) (bool, error) {
	ref, err := nativeOutputRef(s.output.Write)
	if err != nil {
		return false, err
	}
	wait, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for wait.Err() == nil {
		_, err = store.InspectOutput(wait, ref)
		if errors.Is(err, rediscore.ErrAbsent) {
			return true, nil
		}
		if err != nil && wait.Err() == nil {
			return false, err
		}
		select {
		case <-tick.C:
		case <-wait.Done():
		}
	}
	return false, nil
}

// Claim the lookup without changing the original transaction or Timer F.
// Its existing timeout still retires the procedure if the claimant is lost.
func claimStandaloneDigest(ctx context.Context, store *rediscore.Store, s selectedRedisTransaction, flow *pb.FlowRef, tx portable.Transaction, work stateDigestChallenge, executor rediscore.TimerAssignment, deadline time.Time) error {
	s.procedure.Metadata.DigestHandled = true
	s.procedure.Metadata.DigestAttempts = work.Attempt
	procedure, err := encodeNativeProcedure(tx, s.procedure.Refs, s.procedure.Metadata)
	if err != nil {
		return err
	}
	var hint *rediscore.UDPHint
	if flow.Transport == "udp" {
		worker, err := nativeWorkerReference(flow.Ingress)
		if err != nil {
			return err
		}
		hint = &rediscore.UDPHint{Worker: worker, Context: s.selected.Identity.Context,
			Incarnation: s.selected.Identity.Incarnation, Procedure: s.names.procedure, Stop: true}
	}
	return redisTransactionCommit(ctx, store, s, []rediscore.Change{{Field: s.names.procedure, Value: procedure}}, nil, executor, deadline, false, hint)
}

func (e *redisNative) retryStandaloneDigest(ctx context.Context, store *rediscore.Store, claimed selectedRedisTransaction, work stateDigestChallenge, deadline time.Time, executor rediscore.TimerAssignment) error {
	identity := claimed.selected.Identity
	peer, err := e.control.Peer(claimed.current.Application)
	var lease rediscore.ApplicationLeaseRef
	var message portable.Message
	if err == nil {
		lease, err = e.controllerWitness(peer)
	}
	if err == nil && (lease.Application != identity.Owner || lease.Term != identity.Term) {
		err = rediscore.ErrConflict
	}
	if err == nil {
		var witness rediscore.ApplicationLease
		witness, err = store.ObserveAttachedApplication(ctx, lease)
		if err == nil {
			deadline = minTime(deadline, witness.Until)
			callCtx, cancel := context.WithDeadline(ctx, deadline)
			remaining := time.Until(deadline).Milliseconds()
			if remaining > 0 {
				var reply *pb.Envelope
				reply, err = peer.Call(callCtx, &pb.Envelope{RemainingBudgetMs: uint32(remaining),
					Payload: &pb.Envelope_CredentialLookup{CredentialLookup: &pb.CredentialLookup{
						Context: claimed.current.Context, Credential: work.Credential,
					}},
				})
				if err == nil {
					message, err = stateBuildDigestNative(work, reply.GetCredentialResult())
				}
			} else {
				err = rediscore.ErrExpired
			}
			cancel()
		}
	}
	if err == nil {
		for attempt := 0; attempt < 8 && ctx.Err() == nil && time.Now().Before(deadline); attempt++ {
			s, readErr := selectRedisTransaction(ctx, store, identity.Context, identity.Incarnation, claimed.names.id)
			if errors.Is(readErr, rediscore.ErrAbsent) || readErr == nil && s.current.Ended {
				return nil
			}
			if readErr != nil {
				return readErr
			}
			if s.selected.Identity != identity || !s.procedure.Metadata.DigestHandled ||
				s.procedure.Metadata.DigestAttempts != work.Attempt || !s.procedure.Metadata.OutputConsumed {
				return rediscore.ErrConflict
			}
			err = e.publishStandaloneDigest(ctx, store, s, lease, work, message, deadline)
			if err == nil || errors.Is(err, rediscore.ErrUnknown) {
				return err
			}
			if !errors.Is(err, rediscore.ErrConflict) {
				break
			}
		}
	}
	// A failed or late lookup cannot authorize another write. Complete with
	// the matched challenge when the original ingress budget still allows it.
	if ctx.Err() == nil {
		_, err = receiveRedisStandaloneResponse(ctx, store, claimed.output.Write.Flow, work.Challenge, executor,
			deadlineOr(ctx, deadline), nil)
		return err
	}
	return nil
}

func (e *redisNative) publishStandaloneDigest(ctx context.Context, store *rediscore.Store, s selectedRedisTransaction, lease rediscore.ApplicationLeaseRef, work stateDigestChallenge, request portable.Message, deadline time.Time) error {
	metadata := s.procedure.Metadata
	now := time.Now()
	physicalUntil := minTime(minTime(deadline, now.Add(2*time.Second)), time.UnixMilli(metadata.DeadlineMs))
	if !now.Before(physicalUntil) || s.current.Revision >= 1<<53-1 || !proto.Equal(metadata.Credential, work.Credential) {
		return errNativeRecord
	}
	challenged, err := s.attach(ctx, store, nil)
	if err != nil {
		return err
	}
	if !portable.MatchResponse(challenged.Origin, work.Challenge) || challenged.Origin.WireHash() != work.Origin.WireHash() ||
		(challenged.Phase != portable.Trying && challenged.Phase != portable.Proceeding) {
		return rediscore.ErrConflict
	}
	if err = stateValidateDigestRetry(work, request); err != nil {
		return err
	}
	tx, err := portable.NewTransaction(portable.NonInviteClient, request, portable.DefaultTimers(), "")
	if err != nil {
		return err
	}
	tx, effects, err := portable.StepTransaction(tx, portable.Input{Kind: portable.Start, Now: now.UnixMilli()})
	if err != nil {
		return err
	}
	selector, err := nativeSelectorIDs(request, true, false)
	if err != nil || len(selector) != 1 || selector[0].Kind != rediscore.SelectorClientTransaction {
		return errNativeRecord
	}
	facts, err := request.Facts()
	if err != nil {
		return err
	}
	id := nativeIdentity(e.cfg.StateIdentityKey, "standalone-digest", s.selected.Identity.Incarnation, s.names.id,
		strconv.FormatUint(uint64(work.Attempt), 10))[:32]
	names, err := redisTransactionNames(id)
	if err != nil {
		return err
	}
	retry := proto.Clone(metadata).(*nativepb.Procedure)
	retry.DigestHandled, retry.OutputConsumed = false, false
	retry.Outputs = []string{names.output}
	procedure, err := encodeNativeProcedure(tx, nativeProcedureRefs{Origin: names.origin}, retry)
	if err != nil {
		return err
	}
	s.current.InitialProcedures = []string{names.procedure}
	s.current.Selectors, err = nativeMessageSelectors(request, true)
	if err != nil {
		return err
	}
	s.current.Revision++
	current, err := encodeNativeContext(s.current)
	if err != nil {
		return err
	}
	snapshot, err := nativeProjectSnapshot(s.current, nil, nil, nil)
	if err != nil {
		return err
	}
	output := proto.Clone(s.output).(*nativepb.Output)
	output.Procedure = names.procedure
	ref := &pb.StateEffectRef{Context: snapshot.Context, AttemptId: "a-" + uuid.NewString()}
	auth := output.Write.Permit.Authorization
	auth.Effect = ref
	auth.DeadlineMs = uint64(physicalUntil.UnixMilli())
	auth.Fingerprint = ""
	method := string(facts.Method)
	hash, err := SendFingerprint(snapshot, &pb.SipMessage{Method: method, Wire: request.WireBytes()}, auth, output.Write.Flow)
	if err != nil {
		return err
	}
	ref.Id, auth.Fingerprint = "e-"+hash, hash
	output.Write.Effect = ref
	output.Write.Permit.OrderingProof = nativeIdentity(e.cfg.StateIdentityKey, "native-write-authority-v1", hash)
	drain := drainNativeMessageObservation(request, facts)
	output.Drain = &nativepb.DrainObservation{Transaction: drain.Transaction[:], Ack: drain.ACK[:], Status: uint32(drain.Status),
		Request: drain.Request, Invite: drain.Invite, IsAck: drain.Ack, Cancel: drain.Cancel, Initial: drain.Initial}
	intent, changes, err := nativePreparePhysicalOutput(output, request, names.origin, names.output, &lease, nil)
	if err != nil {
		return err
	}
	s.result.Pending, s.result.Certainty = true, pb.OperationResult_UNKNOWN
	s.result.Error, s.result.Request, s.result.Response = "", "", ""
	s.result.Output = names.output
	result, err := encodeNativeResult(s.result)
	if err != nil {
		return err
	}
	changes = append(changes, rediscore.Change{Field: "r:context", Value: current},
		rediscore.Change{Field: names.procedure, Value: procedure}, rediscore.Change{Field: "r:result-1", Value: result})
	oldSelector, err := nativeSelectorIDs(challenged.Origin, true, false)
	if err != nil || len(oldSelector) != 1 || oldSelector[0].Kind != rediscore.SelectorClientTransaction {
		return errNativeRecord
	}
	for _, field := range []string{s.names.procedure, s.names.origin, s.names.output, s.procedure.Refs.LastResponse} {
		if field != "" {
			changes = append(changes, rediscore.Change{Field: field, Delete: true})
		}
	}
	timerChanges := []rediscore.TimerChange{
		{Member: "transaction-" + s.names.id + "-F", Delete: true},
		{Member: s.names.member, Delete: true},
		{Member: names.member, Due: physicalUntil},
	}
	for _, effect := range effects {
		if effect.Kind == portable.Schedule && effect.Timer == portable.TimerF {
			timerChanges = append(timerChanges, rediscore.TimerChange{Member: "transaction-" + id + "-F", Due: time.UnixMilli(effect.Deadline.At)})
		}
	}
	_, err = store.Commit(ctx, rediscore.Publication{
		Identity: s.selected.Identity, Revision: s.selected.View.Revision, Deadline: physicalUntil, Application: &lease,
		SpendReservation: true, Changes: changes, NewOutputs: []rediscore.OutputIntent{intent},
		Selectors: []rediscore.SelectorChange{{Selector: oldSelector[0], Record: s.names.procedure, Delete: true}, {Selector: selector[0], Record: names.procedure}},
		Timers:    &rediscore.TimerMutation{Expected: s.selected.View.Timer, Target: s.selected.View.Timer, RequireLease: true, Changes: timerChanges},
	})
	return err
}
