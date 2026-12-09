package main

import (
	"encoding/json"
	"os"
	"sync/atomic"
	"time"

	"sipbridge/internal/engine"
)

const shutdownLogWait = 25 * time.Millisecond

type shutdownSnapshot struct {
	status        engine.DrainStatus
	observedAt    time.Time
	waitingLogged chan struct{}
}

type shutdownLog struct {
	started  time.Time
	options  engine.DrainOptions
	watchdog *time.Timer
	snapshot atomic.Pointer[shutdownSnapshot]
	cleanup  atomic.Bool
}

func startShutdownLog(options engine.DrainOptions) *shutdownLog {
	log := &shutdownLog{started: time.Now(), options: options}
	// The watchdog remains independent of sockets, reports and deferred cleanup.
	log.watchdog = time.AfterFunc(options.Timeout, func() {
		log.emitFinal("deadline")
		os.Exit(0)
	})
	return log
}

func (log *shutdownLog) observe(status engine.DrainStatus) {
	snapshot := &shutdownSnapshot{status: status, observedAt: time.Now()}
	if previous := log.snapshot.Load(); previous != nil {
		snapshot.waitingLogged = previous.waitingLogged
	}
	firstWait := snapshot.waitingLogged == nil && (status.HeldFlows != 0 || status.CompletionReports != 0)
	if firstWait {
		snapshot.waitingLogged = make(chan struct{})
	}
	log.snapshot.Store(snapshot)
	if firstWait {
		go func() {
			log.emit("sipbridge-drain-waiting", "", snapshot)
			close(snapshot.waitingLogged)
		}()
	}
}

func (log *shutdownLog) beginCleanup() {
	if time.Since(log.started) < log.options.Timeout {
		log.cleanup.Store(true)
	}
}

func (log *shutdownLog) finish(err error) {
	if !log.watchdog.Stop() {
		// The watchdog owns the final record and will exit after a bounded write.
		select {}
	}
	outcome := "completed"
	if time.Since(log.started) >= log.options.Timeout {
		outcome = "deadline"
	} else if err != nil {
		outcome = "failed"
	}
	log.emitFinal(outcome)
}

func (log *shutdownLog) emitFinal(outcome string) {
	done := make(chan struct{})
	go func() {
		snapshot := log.snapshot.Load()
		if snapshot != nil && snapshot.waitingLogged != nil {
			<-snapshot.waitingLogged
		}
		log.emit("sipbridge-drain-finished", outcome, snapshot)
		close(done)
	}()
	// A blocked log collector must not keep the process alive.
	timer := time.NewTimer(shutdownLogWait)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
	}
}

func (log *shutdownLog) emit(event, outcome string, snapshot *shutdownSnapshot) {
	now := time.Now()
	record := struct {
		Event             string              `json:"event"`
		Outcome           string              `json:"outcome,omitempty"`
		Phase             string              `json:"phase"`
		ElapsedMS         int64               `json:"elapsed_ms"`
		WithdrawalGraceMS int64               `json:"withdrawal_grace_ms"`
		TimeoutMS         int64               `json:"timeout_ms"`
		SnapshotAgeMS     *int64              `json:"snapshot_age_ms,omitempty"`
		Snapshot          *engine.DrainStatus `json:"snapshot,omitempty"`
	}{
		Event: event, Outcome: outcome, Phase: "withdrawal",
		ElapsedMS:         now.Sub(log.started).Milliseconds(),
		WithdrawalGraceMS: log.options.WithdrawalGrace.Milliseconds(),
		TimeoutMS:         log.options.Timeout.Milliseconds(),
	}
	if snapshot != nil {
		record.Phase = snapshot.status.Phase
		age := now.Sub(snapshot.observedAt).Milliseconds()
		record.SnapshotAgeMS = &age
		record.Snapshot = &snapshot.status
	}
	if outcome != "" && log.cleanup.Load() {
		record.Phase = "cleanup"
	}
	_ = json.NewEncoder(os.Stdout).Encode(record)
}
