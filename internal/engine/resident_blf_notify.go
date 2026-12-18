package engine

import (
	"crypto/sha256"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/emiago/sipgo/sip/portable"
	"google.golang.org/protobuf/proto"
	"sipbridge/internal/control"
	pb "sipbridge/internal/controlpb"
	"sipbridge/internal/state"
)

// The latest accepted version is the only active-update receipt. It retains
// no XML or SIP wire after the native transaction is retired.
type residentBlfReceipt struct {
	version     uint64
	revision    uint64
	fingerprint [32]byte
	accepted    bool
	failure     *residentEvent
}

func (e *ResidentMemory) replaceResidentBlfReceiptLocked(c *residentContext, receipt residentBlfReceipt) {
	previous := c.blf.failure
	c.blf = receipt
	if previous != receipt.failure {
		e.releaseResidentEventLocked(c, previous)
	}
}

func (e *ResidentMemory) reportResidentBlfFailureLocked(c *residentContext) {
	event := c.blf.failure
	if event == nil || !event.next.IsZero() || c.snapshot.Ended || c.subscription == nil ||
		c.subscription.Terminating || time.Now().UnixMilli() >= c.subscription.ExpiresMS ||
		c.subscriptionGeneration < e.subscriptionGeneration.Load() || c.blf.revision != c.blfSubscriptionRevision {
		return
	}
	// Retain bounded delivery debt on the existing lifecycle channel.
	event.deadline = time.Now().Add(2 * time.Minute)
	e.scheduleResidentEventsLocked(c, []*residentEvent{event})
}

func blfResult(disposition pb.BlfNotifyResult_Disposition, version uint64) *pb.OperationResult {
	certainty := pb.OperationResult_COMPLETED
	if disposition == pb.BlfNotifyResult_ACCEPTED {
		certainty = pb.OperationResult_ACCEPTED
	} else if disposition == pb.BlfNotifyResult_BUSY {
		certainty = pb.OperationResult_NOT_ACCEPTED
	}
	return &pb.OperationResult{Certainty: certainty, BlfNotify: &pb.BlfNotifyResult{Disposition: disposition, Version: version}}
}

func residentBlfUnstarted(c *residentContext) bool {
	for _, output := range c.outputs {
		tx := c.transactions[output.transaction]
		if tx != nil && tx.blfVersion != 0 && (output.state == residentOutputAuthorized || output.state == residentOutputStarted) {
			return true
		}
	}
	return false
}

func residentNotifyPending(c *residentContext) bool {
	if c.requiredNotifyBudget != nil {
		return true
	}
	for _, tx := range c.transactions {
		if tx.native.Family != portable.NonInviteClient || (tx.native.Phase != portable.Trying && tx.native.Phase != portable.Proceeding) {
			continue
		}
		if facts, err := tx.native.Origin.Facts(); err == nil && facts.Method == "NOTIFY" {
			return true
		}
	}
	return residentBlfUnstarted(c)
}

func (e *ResidentMemory) settleResidentBlfLocked(c *residentContext, tx *residentTransaction, status uint32) {
	if tx.blfVersion == 0 || c.blf.version != tx.blfVersion || c.blf.revision != tx.blfRevision {
		return
	}
	if status >= 200 && status < 300 {
		e.releaseResidentEventLocked(c, c.blf.failure)
	} else {
		e.reportResidentBlfFailureLocked(c)
	}
}

func (e *ResidentMemory) residentBlfNotify(peer *control.Peer, cmd *pb.Command, deadline time.Time) (*pb.OperationResult, error) {
	work := cmd.GetBlfNotify()
	if !peer.HasCapability(control.BlfNotifyAcceptanceCapability) || cmd.Sequence != 0 ||
		work.Version == 0 || work.Version >= 1<<53 || work.Generation == 0 || work.SubscriptionRevision == 0 {
		return nil, errors.New("invalid BLF operation")
	}
	c, err := e.findContext(cmd.Context)
	if errors.Is(err, state.ErrNotFound) {
		result := blfResult(pb.BlfNotifyResult_GONE, work.Version)
		result.RetirementProof = &pb.ContextRetirementProof{Context: proto.Clone(cmd.Context).(*pb.ContextRef), Reason: pb.ContextRetirementProof_CONTEXT_ABSENT}
		return result, nil
	}
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return e.admitResidentBlfLocked(c, peer, cmd, deadline, false)
}

func (e *ResidentMemory) admitResidentBlfLocked(c *residentContext, peer *control.Peer, cmd *pb.Command, deadline time.Time, dispatch bool) (*pb.OperationResult, error) {
	work := cmd.GetBlfNotify()
	if !e.residentContextCurrentLocked(c, cmd.Context) || c.subscription == nil ||
		strings.SplitN(c.subscription.Event, ";", 2)[0] != "dialog" {
		return nil, errors.New("BLF subscription context required")
	}
	now := time.Now()
	policy := cmd.Admission
	application, term := peer.Application(), peer.ApplicationLease().GetTerm()
	if !e.phoneDomain {
		if err := e.validateController(e.ctx, peer); err != nil {
			return commandRefusal(err), nil
		}
	}
	capability := peer.ApplicationCapability(e.control)
	if err := capability.Guard(application, term, nil); err != nil {
		return commandRefusal(err), nil
	}
	if policy == nil || policy.SelectedFlow == nil || !proto.Equal(policy.SelectedFlow, c.flow) ||
		work.Generation != c.subscriptionGeneration || work.Generation < e.subscriptionGeneration.Load() {
		return commandRefusal(errors.New("BLF subscription authority changed")), nil
	}
	sameApplication := sameProcess(c.snapshot.Application, application)
	currentOwner := !c.ownerLost && (!e.phoneDomain || c.applicationCapability == capability) &&
		sameApplication && c.snapshot.ApplicationLeaseTerm == term
	if !currentOwner && ((!sameApplication && !e.phoneDomain) || !e.releasedPhoneSubscriptionLocked(c)) {
		return blfResult(pb.BlfNotifyResult_BUSY, work.Version), nil
	}
	snapshot := c.snapshot
	if !currentOwner {
		snapshot = proto.Clone(snapshot).(*pb.ContextSnapshot)
		snapshot.Application, snapshot.ApplicationLeaseTerm = cloneResidentApplication(application), term
	}
	operation := "blf-" + strconv.FormatUint(work.Version, 10)
	if err := validateNativeCommandPolicy(snapshot, cmd, operation, now, deadline); err != nil {
		return commandRefusal(err), nil
	}
	if c.snapshot.Ended || c.subscription.Terminating || now.UnixMilli() >= c.subscription.ExpiresMS {
		// Terminating subscriptions retain their separate final NOTIFY path.
		return blfResult(pb.BlfNotifyResult_SUPERSEDED, work.Version), nil
	}
	if work.SubscriptionRevision != c.blfSubscriptionRevision {
		// The active projection can be briefly behind native refresh publication.
		return blfResult(pb.BlfNotifyResult_BUSY, work.Version), nil
	}
	if work.Version < c.blf.version {
		return blfResult(pb.BlfNotifyResult_SUPERSEDED, work.Version), nil
	}
	if work.Notify == nil || work.Notify.Method != "NOTIFY" || work.Notify.GetBlfVersion() != work.Version {
		return commandRefusal(errors.New("invalid BLF NOTIFY content")), nil
	}
	content := &pb.DialogRequest{Method: work.Notify.Method, Body: work.Notify.Body, Headers: work.Notify.Headers, BlfVersion: work.Notify.BlfVersion}
	wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(&pb.BlfNotify{Notify: content, FailureRepair: work.FailureRepair})
	if err != nil {
		return nil, err
	}
	fingerprint := sha256.Sum256(wire)
	if work.Version == c.blf.version && !dispatch {
		if c.blf.revision != work.SubscriptionRevision || !c.blf.accepted {
			return blfResult(pb.BlfNotifyResult_SUPERSEDED, work.Version), nil
		}
		if c.blf.fingerprint != fingerprint {
			return commandRefusal(errors.New("conflicting BLF version")), nil
		}
		return blfResult(pb.BlfNotifyResult_ACCEPTED, work.Version), nil
	}
	if c.flow.Transport != "udp" && e.cfg.LiveFlow != nil && !e.cfg.LiveFlow(c.flow) {
		e.endResidentSubscriptionFlowLocked(c)
		return blfResult(pb.BlfNotifyResult_GONE, work.Version), nil
	}
	if snapshot.Revision >= 1<<53-1 {
		return commandRefusal(errors.New("subscription observation revision exhausted")), nil
	}
	receipt := c.blf
	if !dispatch {
		receipt = residentBlfReceipt{version: work.Version, revision: work.SubscriptionRevision, fingerprint: fingerprint, accepted: true}
		if !work.FailureRepair {
			old := c.snapshot
			c.snapshot = snapshot
			event, err := e.stageResidentEventLocked(c, pb.DialogEvent_FAILED, nil, "", now.Add(2*time.Minute))
			c.snapshot = old
			if err != nil {
				return blfResult(pb.BlfNotifyResult_BUSY, work.Version), nil
			}
			receipt.failure = event
			event.blfFailure = &pb.BlfNotifyFailure{Context: event.message.Snapshot.Context, Version: work.Version, Generation: work.Generation, SubscriptionRevision: work.SubscriptionRevision}
			defer func() {
				if c.blf.failure != event {
					e.releaseResidentEventLocked(c, event)
				}
			}()
		}
	}
	if c.pendingBlf != nil || residentNotifyPending(c) || c.subscription.Pending != "" {
		if dispatch {
			return blfResult(pb.BlfNotifyResult_BUSY, work.Version), nil
		}
		refusal := capability.Guard(application, term, func(until time.Time) error {
			if !time.Now().Before(minTime(deadline, until)) || work.Generation < e.subscriptionGeneration.Load() {
				return errors.New("BLF queue admission changed")
			}
			return e.queueResidentBlfLocked(c, work)
		})
		if errors.Is(refusal, state.ErrCapacity) {
			return blfResult(pb.BlfNotifyResult_BUSY, work.Version), nil
		}
		if refusal != nil {
			return commandRefusal(refusal), nil
		}
		if !currentOwner {
			c.snapshot = snapshot
			c.snapshot.Revision++
			c.revision++
			c.ownerLost, c.applicationCapability = false, capability
			e.indexResidentOwnerLocked(c)
		}
		e.replaceResidentBlfReceiptLocked(c, receipt)
		e.kickResidentBlfLocked(c)
		return blfResult(pb.BlfNotifyResult_ACCEPTED, work.Version), nil
	}
	old := c.snapshot
	if currentOwner {
		snapshot = proto.Clone(snapshot).(*pb.ContextSnapshot)
	}
	c.snapshot = snapshot
	sub, tx, effects, err := e.prepareResidentNotify(c, work.Notify, operation, now)
	c.snapshot = old
	if err != nil {
		return commandRefusal(err), nil
	}
	if sub.Terminating || sub.Final {
		return commandRefusal(errors.New("only active BLF NOTIFY is supported")), nil
	}
	tx.blfVersion, tx.blfRevision = work.Version, work.SubscriptionRevision
	tx.selectors, err = nativeMessageSelectors(tx.native.Origin, true)
	if err != nil {
		return commandRefusal(err), nil
	}
	tx.budget, err = e.openResidentBudgetLocked(c, residentSmallBudget)
	if err != nil {
		return blfResult(pb.BlfNotifyResult_BUSY, work.Version), nil
	}
	tx.charged = residentTransactionBytes(tx)
	tx.borrowed, err = e.chargeResidentBudgetLocked(c, tx.budget, tx.charged)
	if err != nil {
		e.closeResidentBudgetLocked(c, tx.budget)
		return blfResult(pb.BlfNotifyResult_BUSY, work.Version), nil
	}
	c.snapshot = snapshot
	writes, err := e.stageResidentOutputGroupsLocked(c, []residentOutputGroup{{
		tx: tx, effects: effects, policy: policy, capability: capability, application: application, term: term,
	}}, operation, deadline, func() error {
		if work.Generation < e.subscriptionGeneration.Load() {
			return errors.New("BLF subscription generation changed")
		}
		return nil
	})
	if err != nil {
		c.snapshot = old
		_ = e.refundResidentBudgetLocked(c, tx.budget, tx.charged, tx.borrowed)
		e.closeResidentBudgetLocked(c, tx.budget)
		return commandRefusal(err), nil
	}
	c.snapshot.Revision++
	c.revision++
	c.subscription = sub
	if !currentOwner {
		c.ownerLost, c.applicationCapability = false, capability
		e.indexResidentOwnerLocked(c)
	}
	e.replaceResidentBlfReceiptLocked(c, receipt)
	c.transactions[tx.native.Key] = tx
	e.mu.Lock()
	for _, selector := range tx.selectors {
		e.transactions[selector] = c
	}
	e.mu.Unlock()
	_ = e.scheduleResidentTransactionLocked(c, tx, effects)
	e.dispatchResidentTimerOutputs(writes)
	return blfResult(pb.BlfNotifyResult_ACCEPTED, work.Version), nil
}
