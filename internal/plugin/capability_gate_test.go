package plugin

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/szporwolik/WarnFlux/internal/core"
)

// TestPausedInformationComesBackWhenTheCallReturns is the prod failure of
// 2026-12-09: one network blip made a single information publish overrun its
// timeout, and the capability stayed off for the life of the process — three
// days of failed weather/air-quality snapshots and a warning on every poll.
// The pause must lift as soon as the abandoned call comes back.
func TestPausedInformationComesBackWhenTheCallReturns(t *testing.T) {
	var g capabilityGate
	returned := make(chan struct{})
	now := time.Now()
	g.close(returned, now)
	if !g.blocked(now) {
		t.Fatal("the gate is open while the abandoned call is still running")
	}
	// The abandoned call comes back: that alone re-opens the gate.
	close(returned)
	if g.blocked(now.Add(time.Millisecond)) {
		t.Fatal("the gate stayed closed after the abandoned call returned")
	}
}

// TestPausedCapabilityReopensAtTheHardCap pins the safety net for a callback
// that never returns at all: the feed comes back after the cap instead of
// staying dead forever, and only one call is ever in flight until then.
func TestPausedCapabilityReopensAtTheHardCap(t *testing.T) {
	var g capabilityGate
	never := make(chan struct{})
	now := time.Now()
	g.close(never, now)

	if !g.blocked(now.Add(capabilityGateCap - time.Minute)) {
		t.Fatal("the gate opened before the hard cap")
	}
	if g.blocked(now.Add(capabilityGateCap)) {
		t.Fatal("the gate is still closed at the hard cap")
	}
}

// pausedInfoOutput is an output whose information callback blocks until the
// channel is closed — the plugin that ignores its context, exactly like the paho
// client did when the broker was unreachable.
type pausedInfoOutput struct {
	calls   chan struct{}
	release chan struct{}
}

func (o *pausedInfoOutput) Name() string                                   { return "paused-info" }
func (o *pausedInfoOutput) Handle(context.Context, core.EventChange) error { return nil }
func (o *pausedInfoOutput) PublishInformation(context.Context, core.InformationMessage) error {
	select {
	case o.calls <- struct{}{}:
	default:
	}
	<-o.release
	return nil
}

// TestInformationWarningIsReportedOnce pins the noise half: while the capability
// is paused, a producer gets the sentinel (so it can stay quiet) instead of a
// fresh warning per station and per poll.
func TestInformationWarningIsReportedOnce(t *testing.T) {
	out := &pausedInfoOutput{calls: make(chan struct{}, 4), release: make(chan struct{})}
	defer close(out.release)
	tracker := newStatusTracker("paused-info", "paused", KindOutput)
	w := newOutputWorker(outputCfgForTest(), out, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), tracker)
	w.timeout = 20 * time.Millisecond

	if err := w.enqueueInfo(core.InformationMessage{Source: "src", ProducerID: "p", Key: "k", Kind: "snapshot", Payload: []byte("{}")}); err != nil {
		t.Fatalf("enqueueInfo: %v", err)
	}
	w.deliverPendingInfo(context.Background()) // times out and pauses the capability

	var sentinel bool
	for i := 0; i < 3; i++ {
		err := w.enqueueInfo(core.InformationMessage{Source: "src", ProducerID: "p2", Key: "k", Kind: "snapshot", Payload: []byte("{}")})
		if errors.Is(err, ErrInformationDisabled) {
			sentinel = true
		}
	}
	if !sentinel {
		t.Fatal("a paused capability reported a generic error, not ErrInformationDisabled")
	}
	if got := len(out.calls); got != 1 {
		t.Fatalf("information calls = %d, want exactly one while paused", got)
	}
}

// TestRepeatedInformationFailuresAreLoggedOnce pins the noise half of the same
// incident: a broker outage fails every snapshot of every station, and the log
// used to carry one warning per message — hundreds a day, all the same sentence.
func TestRepeatedInformationFailuresAreLoggedOnce(t *testing.T) {
	var th logThrottle
	th.window = time.Minute
	now := time.Now()
	if !th.allow(now) {
		t.Fatal("the first failure must be logged")
	}
	for i := 0; i < 50; i++ {
		if th.allow(now.Add(time.Duration(i) * time.Second)) {
			t.Fatalf("failure %d was logged again inside the window", i)
		}
	}
	if !th.allow(now.Add(2 * time.Minute)) {
		t.Fatal("the throttle never re-opened")
	}
}
