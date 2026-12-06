package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"sipbridge/internal/admissionconfig"
	pb "sipbridge/internal/controlpb"
	"sipbridge/internal/rediscore"
)

func TestResidentPhoneAdmissionPools(t *testing.T) {
	limits := admissionconfig.Defaults()
	limits.Register = admissionconfig.Pool{Pending: 6, Source: 2}
	e := &ResidentMemory{
		phoneDomain: true, maxContexts: 4096,
		authority: &pb.StateAuthority{PrimaryId: "test"}, deadlineWake: make(chan struct{}, 1),
		cfg: Config{Limits: &limits, Process: &pb.ProcessRef{InstanceId: "test", Epoch: "test"}, StateIdentityKey: bytes.Repeat([]byte{1}, 32)},
	}
	attempt := func(method string, serial int, address string) (*pb.ContextSnapshot, error) {
		t.Helper()
		identity := fmt.Sprintf("%s-%d", method, serial)
		message := stateTestRequest(method, 1, "", identity)
		wire := bytes.Replace(message.Wire, []byte("redis-native-call"), []byte(identity), 1)
		parsed, err := parseObservedMessage(wire)
		if err != nil {
			t.Fatal(err)
		}
		return e.locateResidentParsed(context.Background(), wire, parsed, nil, true, &pb.FlowRef{SourceIp: address})
	}
	var first *pb.ContextSnapshot
	for i := 0; i < limits.Register.Pending; i++ {
		address := fmt.Sprintf("192.0.2.%d", i/limits.Register.Source+1)
		result, err := attempt("REGISTER", i, address)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = result
		}
	}
	for _, check := range []struct{ address, reason string }{{"::ffff:192.0.2.1", "per_source"}, {"192.0.2.254", "pending"}} {
		_, err := attempt("REGISTER", limits.Register.Pending, check.address)
		var capacity *rediscore.AdmissionCapacityError
		if !errors.As(err, &capacity) || capacity.Reason != check.reason {
			t.Fatalf("want %s, got %v", check.reason, err)
		}
	}
	if _, err := attempt("SUBSCRIBE", 0, "192.0.2.1"); err != nil {
		t.Fatalf("REGISTER exhausted a SUBSCRIBE slot: %v", err)
	}
	id := first.Context.Id
	e.mu.Lock()
	e.releaseResidentAdmissionLocked(id, e.admissions[id], false)
	e.mu.Unlock()
	if _, err := attempt("REGISTER", limits.Register.Pending, "192.0.2.1"); err != nil {
		t.Fatalf("released slot was not reusable: %v", err)
	}
	stats := e.AdmissionPools(context.Background())
	if stats[0].Pending != 6 || stats[0].Limit != 6 || stats[0].MaxSource != 2 || stats[0].SourceLimit != 2 || stats[1].Limit != 1024 || stats[1].Pending != 1 || stats[1].MaxSource != 1 {
		t.Fatalf("unexpected occupancy: %+v", stats)
	}
}

func TestAdmissionWarningMatchesCounter(t *testing.T) {
	var output bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	counters := &AdmissionCounters{}
	counters.record(admissionRegister, "per_source")
	counters.record(admissionRegister, "per_source")
	key := AdmissionEvent{Pool: "register", Reason: "per_source"}
	if counters.Snapshot()[key] != 2 || strings.Count(output.String(), `"level":"WARN"`) != 2 {
		t.Fatalf("expected one warning and count per rejection: %s", &output)
	}
}
