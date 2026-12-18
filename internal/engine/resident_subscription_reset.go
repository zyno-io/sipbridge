package engine

import (
	"context"
	"errors"
	"strconv"
	"time"

	"sipbridge/internal/control"
	pb "sipbridge/internal/controlpb"
)

const (
	subscriptionResetBatchSize     = 8
	subscriptionResetBatchInterval = 500 * time.Millisecond
)

func (e *ResidentMemory) SubscriptionGeneration() uint64 {
	return e.subscriptionGeneration.Load()
}

func (e *ResidentMemory) resetSubscriptions(ctx context.Context, peer *control.Peer, generation uint64) *pb.OperationResult {
	refused := func(reason string) *pb.OperationResult {
		return &pb.OperationResult{Certainty: pb.OperationResult_NOT_ACCEPTED, Error: reason}
	}
	if !e.subscriptionResetMu.TryLock() {
		return refused("subscription reset already running")
	}
	defer e.subscriptionResetMu.Unlock()
	if generation == 0 || generation < e.subscriptionGeneration.Load() {
		return refused("stale subscription reset generation")
	}
	if ctx.Err() != nil {
		return refused("subscription reset deadline elapsed")
	}
	if !peer.SetSubscriptionGeneration(generation) {
		return refused("subscription reset controller not ready")
	}
	if generation == e.subscriptionResetDone {
		return &pb.OperationResult{Certainty: pb.OperationResult_COMPLETED}
	}

	// A decision that passed the old fence already holds a lock on a context
	// in this snapshot. The sweep takes the same lock before testing its generation.
	e.subscriptionGeneration.Store(generation)
	if time.Now().Before(e.subscriptionResetNextBatch) {
		return &pb.OperationResult{Certainty: pb.OperationResult_ACCEPTED}
	}
	e.mu.Lock()
	contexts := make([]*residentContext, 0, len(e.contexts))
	for _, c := range e.contexts {
		contexts = append(contexts, c)
	}
	e.mu.Unlock()

	writes := make([]*pb.FlowWrite, 0, subscriptionResetBatchSize)
	incomplete := false
	for _, c := range contexts {
		if ctx.Err() != nil || len(writes) >= subscriptionResetBatchSize {
			incomplete = true
			break
		}
		c.mu.Lock()
		write, err := e.resetResidentSubscriptionLocked(c, generation)
		c.mu.Unlock()
		if err != nil {
			incomplete = true
		}
		writes = append(writes, write...)
	}
	e.dispatchResidentTimerOutputs(writes)
	if len(writes) != 0 {
		e.subscriptionResetNextBatch = time.Now().Add(subscriptionResetBatchInterval)
	}
	if incomplete {
		return &pb.OperationResult{Certainty: pb.OperationResult_ACCEPTED}
	}
	e.subscriptionResetDone = generation
	return &pb.OperationResult{Certainty: pb.OperationResult_COMPLETED}
}

func (e *ResidentMemory) resetResidentSubscriptionLocked(c *residentContext, generation uint64) ([]*pb.FlowWrite, error) {
	if c.subscription == nil || c.snapshot.Ended || c.subscription.Final || c.subscriptionGeneration >= generation ||
		!e.residentContextCurrentLocked(c, c.snapshot.Context) {
		return nil, nil
	}
	e.retireResidentBlfLocked(c)
	if c.flow == nil || (c.flow.Transport != "udp" && e.cfg.LiveFlow != nil && !e.cfg.LiveFlow(c.flow)) {
		e.endResidentSubscriptionFlowLocked(c)
		return nil, nil
	}
	// The acceptance response and its mandatory NOTIFY own first use of the
	// connection. Let them settle before beginning terminal output.
	for _, output := range c.outputs {
		if (output.method == "SUBSCRIBE" || output.method == "NOTIFY") && output.state <= residentOutputStarted {
			return nil, errors.New("subscription output is pending")
		}
	}
	op := "subscription-reset-" + strconv.FormatUint(generation, 10)
	sub, tx, effects, err := e.prepareResidentNotify(c, &pb.DialogRequest{
		Method:  "NOTIFY",
		Headers: []*pb.Header{{Name: "Subscription-State", Value: "terminated;reason=deactivated"}},
	}, op, time.Now())
	if err != nil {
		return nil, err
	}
	tx.selectors, err = nativeMessageSelectors(tx.native.Origin, true)
	if err != nil {
		return nil, err
	}
	tx.budget, err = e.openResidentBudgetLocked(c, residentSmallBudget)
	if err != nil {
		return nil, err
	}
	tx.charged = residentTransactionBytes(tx)
	tx.borrowed, err = e.chargeResidentBudgetLocked(c, tx.budget, tx.charged)
	if err != nil {
		e.closeResidentBudgetLocked(c, tx.budget)
		return nil, err
	}
	writes, err := e.stageResidentOutputGroupsLocked(c, []residentOutputGroup{{tx: tx, effects: effects, nativeCompletion: true}}, op, time.Time{})
	if err != nil {
		_ = e.refundResidentBudgetLocked(c, tx.budget, tx.charged, tx.borrowed)
		e.closeResidentBudgetLocked(c, tx.budget)
		return nil, err
	}
	c.subscription = sub
	c.snapshot.Revision++
	c.revision++
	c.transactions[tx.native.Key] = tx
	e.mu.Lock()
	for _, selector := range tx.selectors {
		e.transactions[selector] = c
	}
	e.mu.Unlock()
	_ = e.scheduleResidentTransactionLocked(c, tx, effects)
	e.scheduleResidentSubscriptionLocked(c)
	return writes, nil
}
