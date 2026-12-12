package plugin

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sort"
	"time"

	"github.com/szporwolik/WarnFlux/internal/config"
	"github.com/szporwolik/WarnFlux/internal/core"
	"github.com/szporwolik/WarnFlux/internal/storage"
)

const (
	defaultPollInterval     = time.Second
	defaultRecoveryInterval = 30 * time.Second
	pollBatchSize           = 32
	// maxInfoPending bounds the latest-state information queue per output
	// worker (coalesced by source+producer+key+kind). It counts UNIQUE
	// pending information identities, not updates: replacing an already
	// pending key never consumes an extra slot. Worst-case memory per
	// output is maxInfoPending × 256 KiB payloads (32 MiB at 128), and
	// updates to existing keys are free.
	maxInfoPending = 128
	// activeSyncPageSize bounds one SQLite query batch during startup
	// active-state synchronization (materialized active views).
	activeSyncPageSize = 256
)

// outputWorker delivers journaled changes to one output plugin with
// at-least-once semantics: it polls the durable journal, invokes the plugin
// and acknowledges only after a successful delivery. Each output progresses
// independently, so one broken destination cannot delay another.
type outputWorker struct {
	id      string
	kind    string
	plugin  OutputPlugin
	store   storage.EventStore
	logger  *slog.Logger
	tracker *statusTracker
	done    chan struct{}

	timeout          time.Duration
	threshold        int
	pollInterval     time.Duration
	recoveryInterval time.Duration

	// health optionally provides application status for StatusPublisher
	// plugins. It receives the bounded status context so database queries
	// inside status generation can never block hazard delivery indefinitely.
	health func(ctx context.Context) Status

	// mu serializes the small worker state below (channel semaphore).
	mu chan struct{}

	// suspended stops delivery attempts (except periodic recovery probes).
	suspended bool

	// nextProbeAt schedules the next recovery probe for a suspended
	// worker, so probes happen at recoveryInterval granularity rather than
	// on every poll tick.
	nextProbeAt time.Time

	// statusGate/infoGate track a callback that violated its timeout. The
	// heartbeat is auxiliary, so it is switched off at once instead of being
	// allowed to block hazard delivery — but NOT for the lifetime of the
	// process: the gate re-opens as soon as the abandoned call returns, and a
	// hard cap re-opens it anyway (a callback that never returns must not kill
	// the feed for good; that is what kept the station "degraded" for days
	// after one network blip).
	statusGate capabilityGate

	// Information state (only when the plugin implements
	// InformationPublisher): a bounded latest-value queue coalesced by
	// source+producer+key+kind, owned exclusively by this worker so every
	// callback into the plugin has exactly one runtime owner.
	infoPending map[string]core.InformationMessage
	infoNotify  chan struct{}
	infoGate    capabilityGate
	infoErrLog  logThrottle

	// pendingCache mirrors the last persisted unresolved-deletion set of
	// a PendingDeleteTracker plugin (serial worker: no extra locking).
	pendingCache []PendingDelete
}

func newOutputWorker(cfg config.Output, p OutputPlugin, store storage.EventStore, logger *slog.Logger, tracker *statusTracker) *outputWorker {
	w := &outputWorker{
		id:               cfg.ID,
		kind:             cfg.Type,
		plugin:           p,
		store:            store,
		logger:           logger,
		tracker:          tracker,
		done:             make(chan struct{}),
		timeout:          cfg.Runtime.Timeout,
		threshold:        cfg.Runtime.FailureThreshold,
		pollInterval:     defaultPollInterval,
		recoveryInterval: defaultRecoveryInterval,
		mu:               make(chan struct{}, 1),
	}
	if _, ok := p.(InformationPublisher); ok {
		w.infoPending = make(map[string]core.InformationMessage)
		w.infoNotify = make(chan struct{}, 1)
	}
	return w
}

// logThrottle admits one log line per window, so a repeating failure is one
// event in the log rather than one line per message.
type logThrottle struct {
	window time.Duration
	last   time.Time
}

const defaultLogThrottle = time.Minute

// allow reports whether a line may be written now.
func (t *logThrottle) allow(now time.Time) bool {
	w := t.window
	if w <= 0 {
		w = defaultLogThrottle
	}
	if !t.last.IsZero() && now.Sub(t.last) < w {
		return false
	}
	t.last = now
	return true
}

// capabilityGateState bounds how long one auxiliary capability (the heartbeat,
// the information stream) stays switched off after a callback violated its
// timeout. It is a PAUSE, not a death sentence: the gate re-opens when the
// abandoned call returns, and a hard cap re-opens it even if it never does.
//
// The permanent switch-off this replaces looked safer than it was: one network
// blip on 2026-12-09 left the station publishing no weather or air-quality
// snapshots for three days, logging a warning on every poll, because nothing
// could ever turn the capability back on.
type capabilityGate struct {
	// disabled is true while the capability is paused.
	disabled bool
	// since is when the pause started (the hard cap is measured from here).
	since time.Time
	// returned is closed by the abandoned call; nil when nothing is in flight.
	returned <-chan struct{}
}

// capabilityGateCap is how long a paused capability stays off when the
// abandoned call never comes back. Long enough that a healthy plugin's return
// always wins, short enough that a wedged one cannot kill the feed for a day.
const capabilityGateCap = 15 * time.Minute

// blocked reports whether the capability is paused right now, re-opening the
// gate when the abandoned call is back or the cap has passed. Callers hold the
// worker's state lock.
func (g *capabilityGate) blocked(now time.Time) bool {
	if !g.disabled {
		return false
	}
	if g.returned == nil || now.Sub(g.since) >= capabilityGateCap {
		g.disabled, g.returned = false, nil
		return false
	}
	select {
	case <-g.returned:
		g.disabled, g.returned = false, nil
		return false
	default:
		return true
	}
}

// close pauses the capability, remembering the abandoned call so the pause can
// lift the moment it returns.
func (g *capabilityGate) close(returned <-chan struct{}, now time.Time) {
	g.disabled, g.since, g.returned = true, now, returned
}

// infoCapable reports whether this worker owns an information queue.
func (w *outputWorker) infoCapable() bool {
	return w.infoNotify != nil
}

// enqueueInfo coalesces a latest-state information message into the
// worker's bounded queue: a newer snapshot with the same
// source+producer+key+kind replaces the pending one. The message is
// deep-copied here so every output owns its payload independently.
func (w *outputWorker) enqueueInfo(message core.InformationMessage) error {
	if !w.infoCapable() {
		return fmt.Errorf("output %q does not support information messages", w.id)
	}
	message = message.Clone()
	key := infoKey(message)
	w.mu <- struct{}{}
	if w.infoGate.blocked(time.Now()) {
		<-w.mu
		return fmt.Errorf("%w: output %q", ErrInformationDisabled, w.id)
	}
	if _, exists := w.infoPending[key]; !exists && len(w.infoPending) >= maxInfoPending {
		<-w.mu
		return fmt.Errorf("information queue of output %q is full (%d pending keys)", w.id, maxInfoPending)
	}
	w.infoPending[key] = message
	<-w.mu

	// Wake the worker; the notification is coalesced (never blocking).
	select {
	case w.infoNotify <- struct{}{}:
	default:
	}
	return nil
}

func infoKey(m core.InformationMessage) string {
	return m.Source + "\x00" + m.ProducerID + "\x00" + m.Key + "\x00" + m.Kind
}

// run polls the durable journal until ctx is cancelled. The worker is
// running (accepting deliveries) from the moment it starts.
func (w *outputWorker) run(ctx context.Context) {
	defer close(w.done)
	w.tracker.setState(StateRunning)

	// Restore the durably persisted retained deletions BEFORE the startup
	// seeding: SeedActiveState removes a pending delete for a key that is
	// active again, so the restored set always converges to the current
	// state — and the rehydration pass deletes the retained topic of
	// every still-retired key (a deletion collected while the category
	// was masked must survive the restart).
	if tracker, ok := w.plugin.(PendingDeleteTracker); ok {
		if ps, ok := w.store.(storage.PendingDeleteStore); ok {
			deletes, err := ps.LoadPendingDeletes(context.Background(), w.id)
			if err != nil {
				w.logger.Warn("pending delete restore failed", "plugin_id", w.id, "error", err)
			} else if len(deletes) > 0 {
				restored := make([]PendingDelete, 0, len(deletes))
				for _, d := range deletes {
					restored = append(restored, PendingDelete{Key: d.Key, Topic: d.Topic})
				}
				tracker.RestorePendingDeletes(restored)
				w.pendingCache = restored
			}
		}
	}

	// Startup active-state reconstruction: seed the output's desired
	// active cache from the authoritative SQLite current state (LOCAL
	// registration only — no per-event network waits), then trigger one
	// background rehydration pass and enter normal journal delivery
	// immediately. A slow or unavailable broker can therefore never add
	// an N × timeout delay before durable hazard delivery starts.
	if seeder, ok := w.plugin.(ActiveStateSeeder); ok {
		if lister, ok := w.store.(storage.ActiveEventLister); ok {
			w.seedActiveState(ctx, seeder, lister)
		}
		if rehydrater, ok := w.plugin.(ActiveStateRehydrater); ok {
			rehydrater.RehydrateActiveState()
		}
	}

	poll := time.NewTicker(w.pollInterval)
	defer poll.Stop()

	publisher, isPublisher := w.plugin.(StatusPublisher)
	var nextStatusAt time.Time
	if isPublisher && publisher.StatusInterval() > 0 {
		nextStatusAt = time.Now().Add(publisher.StatusInterval())
	}

	for {
		// Hazard journal delivery has strict priority over information
		// snapshots: a pending poll tick is handled before any queued
		// information message.
		select {
		case <-ctx.Done():
			w.stop()
			return
		case <-poll.C:
			w.pollDeliveries(ctx)
			continue
		default:
		}

		// One status publication per interval, never concurrent with
		// Handle. Status publishing stops permanently for this output once
		// the callback violates its timeout (see publishStatus).
		if isPublisher && w.statusEnabled() && !nextStatusAt.IsZero() && time.Now().After(nextStatusAt) {
			nextStatusAt = time.Now().Add(publisher.StatusInterval())
			w.publishStatus(ctx, publisher)
			continue
		}

		// Wait for the next tick, an information snapshot or shutdown.
		select {
		case <-ctx.Done():
			w.stop()
			return
		case <-poll.C:
			w.pollDeliveries(ctx)
		case <-w.infoNotify:
			w.deliverPendingInfo(ctx)
		}
	}
}

// deliverPendingInfo pops ONE pending information message (latest state,
// coalesced) and invokes the plugin with a bounded per-call timeout and
// panic recovery. A callback that violates its timeout permanently
// disables this output's information capability and is immediately
// abandoned (the late result is never waited for, so a plugin that ignores
// ctx forever cannot block hazard delivery); at most one abandoned
// information goroutine can ever exist per output. Information failures
// are logged only: they never touch hazard failure accounting.
func (w *outputWorker) deliverPendingInfo(ctx context.Context) {
	w.mu <- struct{}{}
	if w.infoGate.blocked(time.Now()) {
		<-w.mu
		return
	}
	var message core.InformationMessage
	var found bool
	for key, m := range w.infoPending {
		message, found = m, true
		delete(w.infoPending, key)
		break
	}
	<-w.mu
	if !found {
		return
	}

	pub, ok := w.plugin.(InformationPublisher)
	if !ok {
		return
	}

	callCtx, cancel := context.WithTimeout(ctx, w.timeout)
	result := make(chan error, 1)
	// returned is closed by the abandoned call when (if ever) it comes back:
	// that is what re-opens the gate.
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		result <- invokeInformation(pub, callCtx, message)
	}()

	select {
	case err := <-result:
		cancel()
		if err != nil {
			// A broker outage fails every snapshot of every station: the FIRST
			// failure is news, the next hundred are the same outage. Warn once a
			// minute, debug in between, so a degraded broker no longer buries
			// the log (and the operator's "is anything wrong?" question).
			if w.infoErrLog.allow(time.Now()) {
				w.logger.Warn("information publish failed",
					"output_id", w.id,
					"source", message.Source, "producer_id", message.ProducerID,
					"key", message.Key, "kind", message.Kind, "error", err)
			} else {
				w.logger.Debug("information publish failed (repeat)",
					"output_id", w.id, "key", message.Key, "error", err)
			}
		}
	case <-callCtx.Done():
		// Context-contract violation: cancel, disable information
		// publishing for this output's lifetime and RETURN TO THE WORKER
		// LOOP IMMEDIATELY. The late result is deliberately NOT waited
		// for: a plugin that ignores ctx forever must never block
		// durable hazard delivery. The abandoned goroutine sends into a
		// buffered channel (it cannot leak into any wait), and at most
		// ONE can ever exist per output because no new information call
		// is started after the disable.
		cancel()
		w.mu <- struct{}{}
		alreadyBlocked := w.infoGate.blocked(time.Now())
		w.infoGate.close(returned, time.Now())
		<-w.mu
		if !alreadyBlocked {
			w.logger.Warn("information publish violated its timeout; information capability paused for this output",
				"output_id", w.id, "timeout", w.timeout,
				"retry_when", "the abandoned call returns, or after the hard cap")
		}
		return
	}

	// Re-arm the notification if more pending messages remain: the worker
	// loop then re-checks hazard journal priority before the next
	// information delivery, so an information backlog can never starve
	// hazard delivery. The re-arm is non-blocking (the wakeup is
	// coalesced), and the loop still pops ONE message per pass.
	w.mu <- struct{}{}
	more := len(w.infoPending) > 0
	<-w.mu
	if more {
		select {
		case w.infoNotify <- struct{}{}:
		default:
		}
	}
}

// invokeInformation runs an information publish under recover(), converting
// panics into errors with a stack trace.
func invokeInformation(p InformationPublisher, ctx context.Context, message core.InformationMessage) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("plugin panic: %v\n%s", r, debug.Stack())
		}
	}()
	return p.PublishInformation(ctx, message)
}

// seedActiveState reconstructs the desired active view of an output from
// the authoritative current-state table, page by page. Seeding is LOCAL
// desired-state registration (the ActiveStateSeeder contract forbids
// network I/O), so it cannot serialize on a slow broker. A callback that
// violates its timeout disables the seeding capability for the rest of
// this startup pass (at most ONE abandoned goroutine can ever exist per
// output) and normal journal delivery starts regardless.
func (w *outputWorker) seedActiveState(ctx context.Context, seeder ActiveStateSeeder, lister storage.ActiveEventLister) {
	after := ""
	disabled := false
	for {
		if ctx.Err() != nil {
			return
		}
		events, err := lister.ListActiveEvents(ctx, after, activeSyncPageSize)
		if err != nil {
			if ctx.Err() == nil {
				w.logger.Warn("active-state seeding query failed", "output_id", w.id, "error", err)
			}
			return
		}
		for i := range events {
			if ctx.Err() != nil {
				return
			}
			if disabled {
				return
			}
			callCtx, cancel := context.WithTimeout(ctx, w.timeout)
			result := make(chan error, 1)
			go func(ev core.HazardEvent) {
				result <- invokeSeeder(seeder, ev)
			}(events[i])
			select {
			case err := <-result:
				cancel()
				if err != nil {
					w.logger.Warn("active-state seed failed", "output_id", w.id,
						"source", events[i].Source, "event_key", events[i].Key(), "error", err)
				}
			case <-callCtx.Done():
				// The callback violated its context contract: abandon it
				// (the buffered channel absorbs the late result) and stop
				// seeding — at most one abandoned goroutine exists.
				cancel()
				disabled = true
				w.logger.Warn("active-state seed violated its timeout; seeding disabled for this startup pass",
					"output_id", w.id, "event_key", events[i].Key(), "timeout", w.timeout)
			}
		}
		if len(events) < activeSyncPageSize {
			return
		}
		after = events[len(events)-1].Key()
	}
}

// invokeSeeder runs SeedActiveState under recover(). The call is bounded
// by the per-call context held by the caller (seedActiveState).
func invokeSeeder(s ActiveStateSeeder, event core.HazardEvent) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("plugin panic: %v\n%s", r, debug.Stack())
		}
	}()
	return s.SeedActiveState(event)
}

// pollDeliveries fetches unacknowledged changes and delivers them serially
// in journal order. On the first failure it stops, keeping durable order
// and acknowledging only what was actually delivered.
func (w *outputWorker) pollDeliveries(ctx context.Context) {
	if w.isSuspended() && !w.probeDue() {
		return
	}

	changes, err := w.store.PollChanges(ctx, w.id, pollBatchSize)
	if err != nil {
		if ctx.Err() == nil {
			w.onFailure(fmt.Errorf("poll journal: %w", err))
		}
		return
	}

	for _, change := range changes {
		if !w.deliver(ctx, change) {
			return // keep the rest pending for the next attempt
		}
	}
}

// deliver invokes the plugin for one change and acknowledges it only after
// a successful delivery. The worker is serial, so at most one Handle call
// is ever in flight per plugin instance: a handler that ignores its context
// blocks this worker (never the application) and no further calls are made
// to the plugin until the stuck call returns or shutdown abandons it.
func (w *outputWorker) deliver(ctx context.Context, change storage.Change) bool {
	eventChange := core.EventChange{ID: change.ID, Type: change.ChangeType, Event: change.Event.Clone(), Publisher: change.Publisher}

	callCtx, cancel := context.WithTimeout(ctx, w.timeout)
	result := make(chan error, 1)
	go func() {
		result <- invokeOutput(w.plugin, callCtx, eventChange)
	}()

	var err error
	timedOut := false
	select {
	case err = <-result:
	case <-callCtx.Done():
		// ONE failure is recorded for this invocation. The late result is
		// absorbed: a late success is NOT trusted as timely delivery (no
		// ACK — the change stays pending for at-least-once redelivery)
		// and a late error is not counted a second time.
		timedOut = true
		w.onFailure(fmt.Errorf("timed out after %s", w.timeout))
		w.logger.Warn("output plugin timed out; waiting for the stuck call",
			"plugin_id", w.id, "plugin_type", w.kind, "timeout", w.timeout)
		select {
		case late := <-result:
			if late != nil {
				w.logger.Warn("output plugin returned an error after its timeout (already counted as one failure)",
					"plugin_id", w.id, "plugin_type", w.kind, "error", late)
			} else {
				w.logger.Warn("output plugin returned success after its timeout; not trusted as timely delivery, change stays pending",
					"plugin_id", w.id, "plugin_type", w.kind)
			}
		case <-ctx.Done():
			// Shutdown while the plugin is wedged: abandon the stuck
			// call. The goroutine is unkillable, but shutdown must not
			// hang; the change stays pending in the journal for the next
			// process.
			w.logger.Warn("abandoning stuck output call during shutdown",
				"plugin_id", w.id, "plugin_type", w.kind)
		}
	}
	cancel()

	if timedOut {
		// Already accounted: exactly one failure for one invocation.
		return false
	}
	if err != nil {
		w.onFailure(err)
		return false
	}
	// Durable pending-delete persistence BEFORE the journal ack: once the
	// change is acknowledged it will never be redelivered, so the
	// plugin's unresolved retained deletions are the only memory of a
	// masked/failed delete. A failed save keeps the change pending — the
	// journal replays it and the save retries, so a restart can never
	// lose a deletion the journal no longer remembers.
	if err := w.persistPendingDeletes(ctx); err != nil {
		w.onFailure(err)
		return false
	}
	if err := w.store.AckChanges(ctx, w.id, change.ID); err != nil {
		w.onFailure(fmt.Errorf("ack change %d: %w", change.ID, err))
		return false
	}
	w.onSuccess()
	return true
}

// persistPendingDeletes durably saves the plugin's unresolved retained
// deletions (no-op for plugins without the capability or stores without
// the durable surface). The save is skipped when the set did not change
// since the last persistence, keeping the steady state write-free.
func (w *outputWorker) persistPendingDeletes(ctx context.Context) error {
	tracker, ok := w.plugin.(PendingDeleteTracker)
	if !ok {
		return nil
	}
	ps, ok := w.store.(storage.PendingDeleteStore)
	if !ok {
		// No durable surface: the plugin keeps its in-memory retries
		// (degraded but functional).
		return nil
	}
	current := tracker.PendingDeletes()
	if pendingDeletesEqual(current, w.pendingCache) {
		return nil
	}
	toSave := make([]storage.PendingDelete, 0, len(current))
	for _, d := range current {
		toSave = append(toSave, storage.PendingDelete{Key: d.Key, Topic: d.Topic})
	}
	if err := ps.SavePendingDeletes(ctx, w.id, toSave); err != nil {
		return fmt.Errorf("persist pending deletes: %w", err)
	}
	w.pendingCache = current
	return nil
}

// pendingDeletesEqual compares two unresolved-deletion sets regardless of
// map iteration order.
func pendingDeletesEqual(a, b []PendingDelete) bool {
	if len(a) != len(b) {
		return false
	}
	sortedA := append([]PendingDelete(nil), a...)
	sortedB := append([]PendingDelete(nil), b...)
	sort.Slice(sortedA, func(i, j int) bool { return sortedA[i].Key < sortedA[j].Key })
	sort.Slice(sortedB, func(i, j int) bool { return sortedB[i].Key < sortedB[j].Key })
	for i := range sortedA {
		if sortedA[i] != sortedB[i] {
			return false
		}
	}
	return true
}

// publishStatus publishes one application status snapshot. Status health is
// auxiliary: failures are logged only and never count toward the
// delivery-failure threshold. A callback that ignores its timeout violates
// its context contract — status publishing is then disabled for this output
// instance permanently, and hazard delivery continues. The abandoned
// callback may still overlap later Handle calls; the StatusPublisher
// contract documents this.
func (w *outputWorker) publishStatus(ctx context.Context, publisher StatusPublisher) {
	if w.health == nil {
		return
	}

	callCtx, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	// Status generation (including its database queries) shares the same
	// bounded context as the callback: a stalled database can make the
	// snapshot degraded, never hang hazard delivery.
	status := w.health(callCtx)
	result := make(chan error, 1)
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		result <- invokeStatus(publisher, callCtx, status)
	}()
	select {
	case err := <-result:
		if err != nil {
			// Auxiliary: logged, never counted toward suspension.
			w.logger.Warn("output plugin status publish failed",
				"plugin_id", w.id, "plugin_type", w.kind, "error", err)
		}
	case <-callCtx.Done():
		// The callback violated its context contract. Pause status publishing
		// and move on: hazard event delivery must never be blocked by a broken
		// heartbeat. The pause lifts when the abandoned call returns (or at the
		// hard cap), so one slow broker moment cannot silence the heartbeat for
		// the rest of the process's life.
		w.pauseStatus(returned)
		w.logger.Error("output plugin status publish violated its timeout; status publishing paused for this output",
			"plugin_id", w.id, "plugin_type", w.kind, "timeout", w.timeout)
	}
}

// onFailure records the failure and suspends the plugin once the threshold
// is reached.
func (w *outputWorker) onFailure(err error) {
	suspended := w.tracker.failure(err, w.threshold, time.Now())
	w.logger.Error("output plugin failed",
		"plugin_id", w.id, "plugin_type", w.kind, "error", err)
	if suspended && !w.isSuspended() {
		w.setSuspended(true)
		w.logger.Warn("output plugin suspended",
			"plugin_id", w.id, "plugin_type", w.kind,
			"consecutive_failures", w.tracker.failures())
	}
}

// onSuccess resets the failure counter and reports recovery.
func (w *outputWorker) onSuccess() {
	wasSuspended := w.isSuspended()
	w.tracker.success(time.Now())
	if wasSuspended {
		w.setSuspended(false)
		w.logger.Info("output plugin recovered",
			"plugin_id", w.id, "plugin_type", w.kind)
	}
}

// stop marks the worker stopped and releases plugin resources, bounded by
// the configured timeout and protected by recover.
func (w *outputWorker) stop() {
	w.tracker.setState(StateStopping)
	if closer, ok := w.plugin.(Closer); ok {
		closeCtx, cancel := context.WithTimeout(context.Background(), w.timeout+5*time.Second)
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer func() { _ = recover() }()
			_ = closer.Close()
		}()
		select {
		case <-done:
		case <-closeCtx.Done():
			w.logger.Warn("output plugin failed to close cleanly",
				"plugin_id", w.id, "plugin_type", w.kind)
		}
		cancel()
	}
	w.tracker.setState(StateStopped)
}

func (w *outputWorker) setSuspended(v bool) {
	w.mu <- struct{}{}
	w.suspended = v
	if v {
		w.nextProbeAt = time.Now().Add(w.recoveryInterval)
	}
	<-w.mu
}

// statusEnabled reports whether the heartbeat may run, re-opening the gate once
// the abandoned call is back (or at the hard cap).
func (w *outputWorker) statusEnabled() bool {
	w.mu <- struct{}{}
	ok := !w.statusGate.blocked(time.Now())
	<-w.mu
	return ok
}

// pauseStatus closes the status gate until the abandoned call returns.
func (w *outputWorker) pauseStatus(returned <-chan struct{}) {
	w.mu <- struct{}{}
	w.statusGate.close(returned, time.Now())
	<-w.mu
}

// probeDue reports whether a suspended worker should attempt a recovery
// probe now, rescheduling the next probe.
func (w *outputWorker) probeDue() bool {
	w.mu <- struct{}{}
	defer func() { <-w.mu }()
	now := time.Now()
	if now.Before(w.nextProbeAt) {
		return false
	}
	w.nextProbeAt = now.Add(w.recoveryInterval)
	return true
}

func (w *outputWorker) isSuspended() bool {
	w.mu <- struct{}{}
	defer func() { <-w.mu }()
	return w.suspended
}

// invokeOutput runs the plugin handler under recover(), converting panics
// into errors with a stack trace. The named return value lets the deferred
// recover modify the result.
func invokeOutput(p OutputPlugin, ctx context.Context, change core.EventChange) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("plugin panic: %v\n%s", r, debug.Stack())
		}
	}()
	return p.Handle(ctx, change)
}

// invokeStatus runs PublishStatus under recover().
func invokeStatus(p StatusPublisher, ctx context.Context, status Status) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("plugin panic: %v\n%s", r, debug.Stack())
		}
	}()
	return p.PublishStatus(ctx, status)
}

// ErrInformationDisabled is what an output returns while its information
// capability is paused after a callback violated its timeout. It is wrapped by
// the worker's own error, so a producer can tell "the broker is down right now"
// apart from "this output does not carry information at all" and can log it
// once instead of on every poll.
var ErrInformationDisabled = errors.New("information capability paused after a timeout violation")
