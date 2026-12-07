package engine

import (
	"context"
	"log/slog"
	"maps"
	"sync"
	"time"
)

type admissionPool string

const (
	admissionRegister  admissionPool = "register"
	admissionSubscribe admissionPool = "subscribe"
	admissionInvite    admissionPool = "invite"
	admissionOther     admissionPool = "other"
)

func poolForMethod(method string) admissionPool {
	switch method {
	case "REGISTER":
		return admissionRegister
	case "SUBSCRIBE":
		return admissionSubscribe
	case "INVITE":
		return admissionInvite
	default:
		return admissionOther
	}
}

// AdmissionCounters contains fixed-cardinality worker counters. It retains no
// addresses or SIP identifiers. The warning and counter describe the same event.
type AdmissionCounters struct {
	mu     sync.Mutex
	events map[AdmissionEvent]uint64
}

type AdmissionEvent struct {
	Pool   string
	Reason string
}

func (c *AdmissionCounters) record(pool admissionPool, reason string) {
	if c != nil {
		c.mu.Lock()
		if c.events == nil {
			c.events = make(map[AdmissionEvent]uint64)
		}
		c.events[AdmissionEvent{Pool: string(pool), Reason: reason}]++
		c.mu.Unlock()
	}
	slog.Warn("SIP admission rejected", "pool", string(pool), "reason", reason)
}

func (c *AdmissionCounters) Snapshot() map[AdmissionEvent]uint64 {
	c.mu.Lock()
	snapshot := maps.Clone(c.events)
	c.mu.Unlock()
	if snapshot == nil {
		snapshot = make(map[AdmissionEvent]uint64)
	}
	// Zero-valued series let monitoring detect the first event after a scrape.
	for _, pool := range []admissionPool{admissionRegister, admissionSubscribe, admissionInvite, admissionOther} {
		for _, reason := range []string{"per_source", "pending", "inbound_reserve", "refusal_reserve", "context_capacity",
			"call_id", "execution_capacity", "native_refusal_capacity", "decision_unavailable", "decision_timeout",
			"udp_queue", "connection_capacity", "flow_capacity", "write_capacity"} {
			key := AdmissionEvent{Pool: string(pool), Reason: reason}
			if _, exists := snapshot[key]; !exists {
				snapshot[key] = 0
			}
		}
	}
	return snapshot
}

type AdmissionPoolStatistics struct {
	Pool                                   string
	Pending, Limit, MaxSource, SourceLimit int
}

func (e *ResidentMemory) AdmissionPools(_ context.Context) []AdmissionPoolStatistics {
	e.mu.Lock()
	defer e.mu.Unlock()
	pools := []admissionPool{admissionRegister, admissionSubscribe}
	if !e.phoneDomain {
		pools = append(pools, admissionInvite, admissionOther)
	}
	result := make([]AdmissionPoolStatistics, 0, len(pools))
	for _, pool := range pools {
		limits := pendingPool(e.cfg.Limits.Resolve(), pool)
		stat := AdmissionPoolStatistics{Pool: string(pool), Limit: limits.Pending, SourceLimit: limits.Source}
		if pending := e.pendingPools[pool]; pending != nil {
			stat.Pending = pending.total
			for _, count := range pending.sources {
				stat.MaxSource = max(stat.MaxSource, count)
			}
		}
		result = append(result, stat)
	}
	return result
}

func (e *RedisNative) AdmissionPools(ctx context.Context) []AdmissionPoolStatistics {
	if e.phone == nil {
		return nil
	}
	result := e.phone.AdmissionPools(ctx)
	ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	store, _, _, err := e.driver.Current()
	if err != nil {
		return result
	}
	instance := nativeIdentity(e.cfg.StateIdentityKey, "admission-instance", e.cfg.Process.GetInstanceId())
	pending, source, err := store.PendingAdmissionUsage(ctx, instance)
	if err == nil {
		limits := e.cfg.Limits.Resolve().Invite
		result = append(result, AdmissionPoolStatistics{
			Pool: string(admissionInvite), Pending: pending, Limit: limits.Pending,
			MaxSource: source, SourceLimit: limits.Source,
		})
	}
	return result
}
