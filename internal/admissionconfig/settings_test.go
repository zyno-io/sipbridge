package admissionconfig

import (
	"strings"
	"testing"
	"time"
)

func TestLoadAdmissionSettings(t *testing.T) {
	env := map[string]string{
		"SIPBRIDGE_REGISTER_PENDING_LIMIT":     "64",
		"SIPBRIDGE_INVITE_DECISION_TIMEOUT_MS": "12000",
	}
	get := func(name string) string { return env[name] }
	limits, err := Load(get)
	if err != nil {
		t.Fatal(err)
	}
	if limits.Register.Pending != 64 || limits.Subscribe != Defaults().Subscribe || limits.DecisionBudget(true) != 12*time.Second {
		t.Fatalf("unexpected limits: %+v", limits)
	}
	for _, invalid := range []string{"0", "30001", "1.5", "long"} {
		env["SIPBRIDGE_INVITE_DECISION_TIMEOUT_MS"] = invalid
		if _, err := Load(get); err == nil || !strings.Contains(err.Error(), "SIPBRIDGE_INVITE_DECISION_TIMEOUT_MS") {
			t.Fatalf("expected named startup error for %q, got %v", invalid, err)
		}
	}
}
