// Package admissionconfig defines process-local SIP limits shared by the
// ingress, control server, and the two native state owners.
package admissionconfig

import (
	"fmt"
	"strconv"
	"time"
)

const (
	DefaultPending          = 1024
	DefaultSource           = 128
	DefaultResidentRefusal  = 4096
	DefaultInviteDecisionMS = 10000
	MaxInviteDecisionMS     = 30000
	MaxOrdinaryDecisionMS   = 2000
)

type Pool struct {
	Pending, Source int
}

type Settings struct {
	Register, Subscribe, Invite, Other               Pool
	ResidentRefusal, RedisRefusal, NativeRefusal     int
	RedisInbound, RedisOutbound, RedisStandalone     int
	FlowLimit, UDPQueue, WriteLimit, RefusalReceipts int
	ControlPending, ControlRetained                  int
	InviteDecisionMS, OrdinaryDecisionMS             int
}

func Defaults() Settings {
	pool := Pool{Pending: DefaultPending, Source: DefaultSource}
	return Settings{
		Register: pool, Subscribe: pool, Invite: pool, Other: pool,
		ResidentRefusal: DefaultResidentRefusal, RedisRefusal: 2048, NativeRefusal: 1024,
		RedisInbound: 1024, RedisOutbound: 1024, RedisStandalone: 512,
		ControlPending: 4096, ControlRetained: 8192,
		FlowLimit: 4096, UDPQueue: 128, WriteLimit: 128, RefusalReceipts: 4096,
		InviteDecisionMS: DefaultInviteDecisionMS, OrdinaryDecisionMS: MaxOrdinaryDecisionMS,
	}
}

// Resolve supplies defaults to library callers which omit admission settings.
func (s *Settings) Resolve() Settings {
	if s == nil {
		return Defaults()
	}
	return *s
}

func (s Settings) DecisionBudget(freshInvite bool) time.Duration {
	if freshInvite {
		return time.Duration(s.InviteDecisionMS) * time.Millisecond
	}
	return time.Duration(s.OrdinaryDecisionMS) * time.Millisecond
}

// Load checks all env overrides once, before opening any listeners or stores.
func Load(get func(string) string) (*Settings, error) {
	limits := Defaults()
	for _, setting := range []struct {
		name    string
		value   *int
		maximum int
	}{
		{"REGISTER_PENDING_LIMIT", &limits.Register.Pending, 1 << 20},
		{"REGISTER_SOURCE_LIMIT", &limits.Register.Source, 1 << 20},
		{"SUBSCRIBE_PENDING_LIMIT", &limits.Subscribe.Pending, 1 << 20},
		{"SUBSCRIBE_SOURCE_LIMIT", &limits.Subscribe.Source, 1 << 20},
		{"INVITE_PENDING_LIMIT", &limits.Invite.Pending, 1 << 20},
		{"INVITE_SOURCE_LIMIT", &limits.Invite.Source, 1 << 20},
		{"OTHER_PENDING_LIMIT", &limits.Other.Pending, 1 << 20},
		{"OTHER_SOURCE_LIMIT", &limits.Other.Source, 1 << 20},
		{"RESIDENT_REFUSAL_LIMIT", &limits.ResidentRefusal, 1 << 20},
		{"REDIS_REFUSAL_LIMIT", &limits.RedisRefusal, 1 << 20},
		{"NATIVE_REFUSAL_LIMIT", &limits.NativeRefusal, 1 << 20},
		{"REDIS_INBOUND_LIMIT", &limits.RedisInbound, 1 << 20},
		{"REDIS_OUTBOUND_LIMIT", &limits.RedisOutbound, 1 << 20},
		{"REDIS_STANDALONE_LIMIT", &limits.RedisStandalone, 1 << 20},
		{"FLOW_LIMIT", &limits.FlowLimit, 1 << 20},
		{"UDP_QUEUE_LIMIT", &limits.UDPQueue, 1 << 20},
		{"WRITE_LIMIT", &limits.WriteLimit, 1 << 20},
		{"REFUSAL_RECEIPT_LIMIT", &limits.RefusalReceipts, 1 << 20},
		{"CONTROL_PENDING_LIMIT", &limits.ControlPending, 1 << 20},
		{"CONTROL_RETAINED_LIMIT", &limits.ControlRetained, 1 << 20},
		{"INVITE_DECISION_TIMEOUT_MS", &limits.InviteDecisionMS, MaxInviteDecisionMS},
		{"DECISION_TIMEOUT_MS", &limits.OrdinaryDecisionMS, MaxOrdinaryDecisionMS},
	} {
		name := "SIPBRIDGE_" + setting.name
		if raw := get(name); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil || value < 1 || value > setting.maximum {
				return nil, fmt.Errorf("%s must be an integer between 1 and %d", name, setting.maximum)
			}
			*setting.value = value
		}
	}
	return &limits, nil
}
