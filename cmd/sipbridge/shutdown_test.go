package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"testing"
	"time"

	"sipbridge/internal/engine"
)

func TestShutdownLogHelper(t *testing.T) {
	mode := os.Getenv("SIPBRIDGE_SHUTDOWN_LOG_HELPER")
	if mode == "" {
		return
	}
	log := startShutdownLog(engine.DrainOptions{WithdrawalGrace: 10 * time.Millisecond, Timeout: 350 * time.Millisecond})
	if mode == "deadline" {
		log.observe(engine.DrainStatus{Phase: "flow_drain", HeldFlows: 1, PendingInviteACKs: 1})
		log.observe(engine.DrainStatus{Phase: "flow_drain", HeldFlows: 1, LockedFlows: 1})
		// Simulate ingress stalling before it can publish another scan.
		select {}
	}
	log.observe(engine.DrainStatus{Phase: "completion_reports"})
	log.beginCleanup()
	log.finish(nil)
	os.Exit(0)
}

func TestShutdownLogReportsOnlyFirstWaitAndLatestDeadlineSnapshot(t *testing.T) {
	for _, mode := range []string{"completed", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestShutdownLogHelper$")
			cmd.Env = append(os.Environ(), "SIPBRIDGE_SHUTDOWN_LOG_HELPER="+mode)
			output, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("shutdown subprocess: %v\n%s", err, output)
			}
			type record struct {
				Event         string              `json:"event"`
				Outcome       string              `json:"outcome"`
				Phase         string              `json:"phase"`
				ElapsedMS     int64               `json:"elapsed_ms"`
				SnapshotAgeMS *int64              `json:"snapshot_age_ms"`
				Snapshot      *engine.DrainStatus `json:"snapshot"`
			}
			var records []record
			for _, line := range bytes.Split(bytes.TrimSpace(output), []byte{'\n'}) {
				var entry record
				if err := json.Unmarshal(line, &entry); err != nil {
					t.Fatalf("decode shutdown log %q: %v", line, err)
				}
				records = append(records, entry)
			}
			finished := records[len(records)-1]
			if finished.Event != "sipbridge-drain-finished" || finished.Outcome != mode || finished.Snapshot == nil || finished.SnapshotAgeMS == nil {
				t.Fatalf("unexpected final record: %s", output)
			}
			if mode == "completed" {
				if len(records) != 1 || finished.Phase != "cleanup" {
					t.Fatalf("unexpected completion diagnostics: %s", output)
				}
				return
			}
			waiting := records[0]
			if len(records) != 2 || waiting.Event != "sipbridge-drain-waiting" || waiting.Snapshot == nil || waiting.Snapshot.PendingInviteACKs != 1 {
				t.Fatalf("unexpected first wait record: %s", output)
			}
			if finished.Phase != "flow_drain" || finished.Snapshot.LockedFlows != 1 || finished.Snapshot.PendingInviteACKs != 0 || finished.ElapsedMS < 350 || *finished.SnapshotAgeMS <= 0 {
				t.Fatalf("deadline did not report the latest scan: %s", output)
			}
		})
	}
}
