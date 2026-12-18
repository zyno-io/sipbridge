package engine

import (
	"context"
	"time"

	"github.com/emiago/sipgo/sip/portable"
	"google.golang.org/protobuf/proto"
	"sipbridge/internal/control"
	pb "sipbridge/internal/controlpb"
	"sipbridge/internal/state"
)

const residentBlfGrantTimeout = 2 * time.Second

// One replaceable full snapshot. A grant is scoped to its subscription
// revision, so it can dispatch a newer snapshot admitted while the grant waits.
type residentPendingBlf struct {
	work    *pb.BlfNotify
	cancel  context.CancelFunc
	charged int64
	expires time.Time
	token   uint64
}

func (e *ResidentMemory) queueResidentBlfLocked(c *residentContext, work *pb.BlfNotify) error {
	size := proto.Size(work)
	if size > stateWireLimit {
		return state.ErrCapacity
	}
	// Include the decoded header objects as well as their strings and wire.
	charge := int64(2*size + 64*len(work.Notify.Headers) + stateProofMetadataBytes)
	pending := c.pendingBlf
	if pending == nil {
		sipWait := 64 * time.Duration(portable.DefaultTimers().T1) * time.Millisecond
		pending = &residentPendingBlf{
			expires: time.Now().Add(sipWait + residentBlfGrantTimeout + time.Second), token: work.Version,
		}
	}
	if err := e.accountResidentLocked(c, charge-pending.charged, 0); err != nil {
		return err
	}
	pending.work = proto.Clone(work).(*pb.BlfNotify)
	pending.charged = charge
	if c.pendingBlf == nil {
		e.mu.Lock()
		e.deadlines.set(residentDeadlineKey{kind: residentBlfQueueDeadline, contextID: c.snapshot.Context.Id}, pending.token, pending.expires)
		e.mu.Unlock()
		e.wakeDeadline()
	}
	c.pendingBlf = pending
	return nil
}

func (e *ResidentMemory) discardResidentBlfLocked(c *residentContext) {
	pending := c.pendingBlf
	if pending == nil {
		return
	}
	c.pendingBlf = nil
	e.mu.Lock()
	e.deadlines.remove(residentDeadlineKey{kind: residentBlfQueueDeadline, contextID: c.snapshot.Context.Id})
	e.mu.Unlock()
	if pending.cancel != nil {
		pending.cancel()
		pending.cancel = nil
	}
	_ = e.accountResidentLocked(c, -pending.charged, 0)
	pending.work = nil
	pending.charged = 0
}

func (e *ResidentMemory) retireResidentBlfLocked(c *residentContext) {
	e.discardResidentBlfLocked(c)
	e.replaceResidentBlfReceiptLocked(c, residentBlfReceipt{})
}

func (e *ResidentMemory) fireResidentBlfQueueDeadline(item residentDeadline) bool {
	if item.key.kind != residentBlfQueueDeadline {
		return false
	}
	e.mu.Lock()
	c := e.contexts[item.key.contextID]
	e.mu.Unlock()
	if c != nil {
		c.mu.Lock()
		if pending := c.pendingBlf; pending != nil && pending.token == item.generation && !time.Now().Before(pending.expires) {
			e.discardResidentBlfLocked(c)
			e.reportResidentBlfFailureLocked(c)
		}
		c.mu.Unlock()
	}
	return true
}

func (e *ResidentMemory) kickResidentBlfLocked(c *residentContext) {
	pending := c.pendingBlf
	if pending == nil {
		return
	}
	now := time.Now()
	if c.snapshot.Ended || c.subscription == nil || c.subscription.Terminating ||
		now.UnixMilli() >= c.subscription.ExpiresMS || c.subscriptionGeneration < e.subscriptionGeneration.Load() {
		e.retireResidentBlfLocked(c)
		return
	}
	if c.ownerLost || !now.Before(pending.expires) || pending.work.SubscriptionRevision != c.blfSubscriptionRevision {
		e.discardResidentBlfLocked(c)
		e.reportResidentBlfFailureLocked(c)
		return
	}
	if pending.cancel != nil || residentNotifyPending(c) || c.subscription.Pending != "" {
		return
	}
	ctx, cancel := context.WithDeadline(e.ctx, minTime(pending.expires, time.Now().Add(residentBlfGrantTimeout)))
	pending.cancel = cancel
	ready := &pb.BlfNotifyReady{
		Context: c.snapshot.Context, Generation: pending.work.Generation, SubscriptionRevision: pending.work.SubscriptionRevision,
	}
	owner := c.snapshot.Application
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		defer cancel()
		e.dispatchQueuedResidentBlf(ctx, c, pending, ready, owner)
	}()
}

func (e *ResidentMemory) dispatchQueuedResidentBlf(ctx context.Context, c *residentContext, pending *residentPendingBlf, ready *pb.BlfNotifyReady, owner *pb.ProcessRef) {
	var grant *pb.CommandAdmission
	peer, err := e.control.Peer(owner)
	if err == nil && peer.HasCapability(control.BlfNotifyAcceptanceCapability) {
		reply, callErr := peer.Call(ctx, &pb.Envelope{
			RemainingBudgetMs: uint32(residentBlfGrantTimeout / time.Millisecond),
			Payload:           &pb.Envelope_BlfNotifyReady{BlfNotifyReady: ready},
		})
		if callErr == nil {
			grant = reply.GetBlfNotifyGrant().GetAdmission()
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pendingBlf != pending {
		return
	}
	work := pending.work
	if grant == nil || ctx.Err() != nil || !sameProcess(c.snapshot.Application, owner) ||
		ready.Generation != work.Generation || ready.SubscriptionRevision != work.SubscriptionRevision {
		e.discardResidentBlfLocked(c)
		e.reportResidentBlfFailureLocked(c)
		return
	}
	// Release the slot's charge before the actual SIP procedure reserves its
	// own bytes and output proofs. A refusal triggers the reserved failure notice.
	deadline, _ := ctx.Deadline()
	e.discardResidentBlfLocked(c)
	result, err := e.admitResidentBlfLocked(c, peer, &pb.Command{
		Context: ready.Context, Admission: grant, Action: &pb.Command_BlfNotify{BlfNotify: work},
	}, deadline, true)
	if err != nil || result.GetBlfNotify().GetDisposition() != pb.BlfNotifyResult_ACCEPTED {
		e.reportResidentBlfFailureLocked(c)
	}
}
