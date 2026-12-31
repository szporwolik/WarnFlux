// Package mqtt implements the single built-in MQTT output: it publishes
// meaningful EventChange values (non-retained event stream) and an optional
// retained application status topic (heartbeat). This replaces the legacy
// top-level mqtt configuration and internal/mqtt package.
package mqtt

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"gopkg.in/yaml.v3"

	"github.com/szporwolik/WarnFlux/internal/core"
	"github.com/szporwolik/WarnFlux/internal/mqttpolicy"
	"github.com/szporwolik/WarnFlux/internal/plugin"
	"github.com/szporwolik/WarnFlux/internal/trail"
)

// Type is the plugin type name used in the YAML configuration.
const Type = "mqtt"

// wireSchemaVersion is the version of the MQTT wire schema described below.
const wireSchemaVersion = 1

const connectTimeout = 10 * time.Second

// maxReconnectInterval caps paho's automatic reconnection backoff (default
// would be 10 minutes). Hazard delivery must recover promptly after the
// broker returns: without this cap, an extended outage makes the next
// reconnect attempt minutes away and the durable journal stays undelivered
// that much longer.
const maxReconnectInterval = 30 * time.Second

// Active-view rehydration bounds: each republish after a (re)connect waits
// at most activeRehydrateTimeout for the broker acknowledgment, and the
// convergence loop (concurrent Handle updates vs. rehydration snapshot)
// runs at most maxRehydratePasses iterations.
const (
	activeRehydrateTimeout = 10 * time.Second
	maxRehydratePasses     = 4
)

// Input bounds: sane high caps so configuration cannot force pathological
// memory/network behavior, not tiny policy limits.
const (
	maxClientIDBytes      = 256
	maxTopicPrefixBytes   = 256
	maxPasswordFileBytes  = 64 * 1024
	offlinePublishTimeout = time.Second
)

// Config is the plugin-specific configuration. Credentials are never
// logged.
type Config struct {
	Broker   string `yaml:"broker"`
	ClientID string `yaml:"client_id"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
	// PasswordFile, when set, reads the broker password from a Docker
	// secret / mounted file (e.g. /run/secrets/mqtt_password). Mutually
	// exclusive with password.
	PasswordFile string `yaml:"password_file"`
	TopicPrefix  string `yaml:"topic_prefix"`
	// QoS is a pointer so an omitted value defaults to 1 while an explicit
	// 0 is rejected (QoS 0 would downgrade hazard delivery to best effort).
	QoS *byte `yaml:"qos"`
	// HeartbeatInterval publishes the retained status topic periodically.
	// Zero disables the heartbeat.
	HeartbeatInterval time.Duration `yaml:"heartbeat_interval"`
}

// Output publishes EventChange values to MQTT and, optionally, the retained
// application status topic. Paho owns the authoritative connection state
// (IsConnectionOpen distinguishes an active connection from reconnect mode);
// no parallel boolean is maintained here.
type Output struct {
	cfg Config
	qos byte

	mu     sync.Mutex
	client mqttClient

	// activeCache is the desired retained active view: one entry per
	// currently ACTIVE hazard (never cancelled/expired events, never
	// /events history). It exists only so a broker reconnect or a fresh
	// broker can be rehydrated without a new provider update; the
	// authoritative state is always SQLite.
	activeMu    sync.Mutex
	activeSeq   uint64
	activeCache map[string]activeCacheEntry

	// pendingDeletes are retained topics that MUST NOT exist: cancelled
	// or expired hazards whose retained DELETE has not yet been confirmed
	// by the broker (transient failures). Memory scales with currently
	// unresolved deletes only — never event history, never persisted. A
	// later rehydrate pass or reconnect retries every entry until the
	// broker confirms the deletion. A key is never authoritative in both
	// sets: reactivation removes its pending delete.
	pendingDeletes map[string]activeDeleteEntry

	// rehydrateMu serializes active-state rehydration passes (at most one
	// runs at a time per output).
	rehydrateMu sync.Mutex

	// trail is the optional per-alert audit recorder: successful and
	// failed publishes of hazard events land in the /notifications
	// delivery history so the MQTT stream is accounted for like any
	// routed action. The worker owns the Handle goroutine; the recorder
	// is set once at construction (plugin.TrailAware) before any Handle
	// call, so no extra synchronization is needed.
	trail *trail.Recorder
}

// SetTrailRecorder implements plugin.TrailAware: the output records its
// publish attempts in the shared per-alert audit trail.
func (o *Output) SetTrailRecorder(rec *trail.Recorder) {
	o.trail = rec
}

// activeCacheEntry is one desired retained active payload plus the cache
// generation it was written with (convergence guard for rehydration).
// wire is the structured form of the same payload: the consolidated
// active-list document is built from it without unmarshaling.
type activeCacheEntry struct {
	key     string
	topic   string
	payload []byte
	wire    wireActiveHazard
	seq     uint64
}

// activeDeleteEntry is one unresolved retained-topic deletion plus the
// generation it was registered with.
type activeDeleteEntry struct {
	key   string
	topic string
	seq   uint64
}

// mqttClient is the minimal paho client surface used by this plugin. It is
// an interface only so tests can substitute a deterministic fake; the only
// production implementation is paho.Client.
type mqttClient interface {
	IsConnectionOpen() bool
	Connect() paho.Token
	Disconnect(quiesce uint)
	Publish(topic string, qos byte, retained bool, payload any) paho.Token
	OptionsReader() paho.ClientOptionsReader
}

// New decodes and validates the plugin-specific configuration. The broker
// connection is established lazily on the first delivery, so an unreachable
// broker is a runtime failure (isolated by the framework), not a startup
// error.
func New(node *yaml.Node) (plugin.OutputPlugin, error) {
	var cfg Config
	if err := plugin.DecodeConfig(node, &cfg); err != nil {
		return nil, err
	}
	broker := strings.TrimSpace(cfg.Broker)
	if broker == "" {
		return nil, fmt.Errorf("broker must not be empty")
	}
	if strings.ContainsAny(broker, " \t\n") {
		return nil, fmt.Errorf("broker must not contain whitespace, got %q", cfg.Broker)
	}
	cfg.Broker = broker
	clientID := strings.TrimSpace(cfg.ClientID)
	if clientID == "" {
		return nil, fmt.Errorf("client_id is required: every WarnFlux instance needs its own MQTT client ID (two instances sharing one ID will kick each other off the broker)")
	}
	if len(clientID) > maxClientIDBytes {
		return nil, fmt.Errorf("client_id is %d bytes, maximum %d", len(clientID), maxClientIDBytes)
	}
	cfg.ClientID = clientID
	// Normalize the prefix and reject values that would corrupt topics.
	prefix, err := normalizeTopicPrefix(cfg.TopicPrefix)
	if err != nil {
		return nil, err
	}
	if len(prefix) > maxTopicPrefixBytes {
		return nil, fmt.Errorf("topic_prefix is %d bytes, maximum %d", len(prefix), maxTopicPrefixBytes)
	}
	cfg.TopicPrefix = prefix
	// QoS 0 is rejected: it would downgrade hazard event delivery to best
	// effort, contradicting WarnFlux's at-least-once journal semantics.
	// An omitted qos defaults to 1.
	qos := byte(1)
	if cfg.QoS != nil {
		if *cfg.QoS == 0 || *cfg.QoS > 2 {
			return nil, fmt.Errorf("qos must be 1 or 2 for at-least-once hazard delivery, got %d", *cfg.QoS)
		}
		qos = *cfg.QoS
	}
	if cfg.Password != "" && cfg.PasswordFile != "" {
		return nil, fmt.Errorf("password and password_file are mutually exclusive")
	}
	if cfg.PasswordFile != "" {
		if info, err := os.Stat(cfg.PasswordFile); err != nil {
			return nil, fmt.Errorf("stat password_file: %w", err)
		} else if info.Size() > maxPasswordFileBytes {
			return nil, fmt.Errorf("password_file is %d bytes, maximum %d", info.Size(), maxPasswordFileBytes)
		}
		data, err := os.ReadFile(cfg.PasswordFile)
		if err != nil {
			return nil, fmt.Errorf("read password_file: %w", err)
		}
		cfg.Password = strings.TrimRight(string(data), "\r\n")
	}
	if cfg.HeartbeatInterval < 0 {
		return nil, fmt.Errorf("heartbeat_interval must not be negative, got %s", cfg.HeartbeatInterval)
	}

	routePahoLogs()
	// Retained Last Will: if this process disappears without disconnecting,
	// the broker publishes a retained "offline" status on <prefix>/status,
	// so consumers can distinguish a dead instance from a stale heartbeat.
	// The will payload is fixed at plugin construction; its generated_at
	// therefore reflects when the MQTT output instance configured its will,
	// not each reconnect. state=offline is authoritative regardless of the
	// timestamp.
	willPayload, err := json.Marshal(offlineWireStatus(time.Now()))
	if err != nil {
		return nil, fmt.Errorf("marshal last will: %w", err)
	}

	out := &Output{cfg: cfg, qos: qos, activeCache: make(map[string]activeCacheEntry), pendingDeletes: make(map[string]activeDeleteEntry)}
	// When the admin re-enables the active category at runtime, the
	// retained view must resync immediately: cancellations that happened
	// while active was masked were tracked locally (cache + pending
	// deletes) and are published now. The resync runs only on a LIVE
	// connection (a reconnect rehydrates anyway, and this keeps the hook
	// free of any network side effects on unconnected instances). The
	// last constructed output wins the single global hook.
	mqttpolicy.SetOnChange(func(old, newMask uint32) {
		if old&uint32(mqttpolicy.CatActive) == 0 && newMask&uint32(mqttpolicy.CatActive) != 0 &&
			out.client != nil && out.client.IsConnectionOpen() {
			out.rehydrateOnConnect()
		}
	})
	// The on-connect hook MUST be installed in the options BEFORE
	// paho.NewClient: paho copies the ClientOptions struct by value
	// (c.options = *o), so mutating the options afterwards never reaches
	// the production client and reconnect rehydration is silently lost.
	out.client = paho.NewClient(newClientOptions(cfg, qos, willPayload, func(paho.Client) {
		out.rehydrateOnConnect()
	}))
	return out, nil
}

// newClientOptions builds the complete paho client options for this
// plugin, including the on-connect hook. The hook is installed here —
// before paho.NewClient copies the options — and every caller of this
// helper is guaranteed to receive it (see the regression test).
func newClientOptions(cfg Config, qos byte, willPayload []byte, onConnect func(paho.Client)) *paho.ClientOptions {
	opts := paho.NewClientOptions().
		AddBroker(cfg.Broker).
		SetClientID(cfg.ClientID).
		SetCleanSession(true).
		SetAutoReconnect(true).
		SetConnectTimeout(connectTimeout).
		SetMaxReconnectInterval(maxReconnectInterval).
		SetConnectionLostHandler(func(_ paho.Client, err error) {
			slog.Warn("mqtt connection lost", "error", err)
		})
	opts.SetWill(cfg.TopicPrefix+"/status", string(willPayload), qos, true)
	opts.SetOnConnectHandler(onConnect)
	if cfg.Username != "" {
		opts.SetUsername(cfg.Username)
		if cfg.Password != "" {
			opts.SetPassword(cfg.Password)
		}
	}
	return opts
}

// Name returns the plugin type name.
func (o *Output) Name() string { return Type }

// StatusInterval reports the heartbeat interval (zero disables it).
func (o *Output) StatusInterval() time.Duration { return o.cfg.HeartbeatInterval }

// Handle publishes the change and records the attempt in the per-alert
// audit trail (when a recorder is attached): the MQTT stream is a
// first-class notification path next to the routed actions.
func (o *Output) Handle(ctx context.Context, change core.EventChange) error {
	err := o.handle(ctx, change)
	o.recordTrail(change, err)
	return err
}

// recordTrail appends one audit step for the MQTT publish path. Unknown
// trail keys (events that never opened a routing trail) are ignored by
// the recorder, and a masked publish (a deliberate policy silence)
// records nothing.
func (o *Output) recordTrail(change core.EventChange, err error) {
	if o.trail == nil {
		return
	}
	key := change.Event.Key()
	if key == "" {
		return
	}
	if err != nil {
		o.trail.Add(key, trail.StepFailed, "mqtt publish failed: "+err.Error(), time.Now())
		return
	}
	var topics []string
	if mqttpolicy.Allowed(mqttpolicy.CatEvents) {
		topics = append(topics, o.cfg.TopicPrefix+"/events")
	}
	if mqttpolicy.Allowed(mqttpolicy.CatActive) {
		topics = append(topics, o.cfg.TopicPrefix+"/active")
	}
	if len(topics) == 0 {
		return // both categories masked: nothing was published on purpose
	}
	o.trail.Add(key, trail.StepDelivered,
		"mqtt publish: "+strings.Join(topics, " + "), time.Now())
}

// handle implements the publishing logic of Handle.
//
// The change is published as JSON to <topic_prefix>/events with
// retain=false and the configured QoS, and then materializes the retained
// active view (<topic_prefix>/active/...). Both MQTT operations must
// succeed before nil is returned: the output worker acknowledges the
// journal change only on nil, so an /active failure keeps the cursor in
// place (a retry may republish /events — accepted at-least-once behavior)
// instead of silently diverging the retained view. The wire schema is
// deliberately explicit (see wireEvent): internal Go structs are never
// marshaled directly.
func (o *Output) handle(ctx context.Context, change core.EventChange) error {
	eventsOn := mqttpolicy.Allowed(mqttpolicy.CatEvents)
	activeOn := mqttpolicy.Allowed(mqttpolicy.CatActive)

	// The local active-view state is tracked ALWAYS — the mask blocks
	// broker traffic only, never the target-state bookkeeping. Skipping
	// it would leave a stale payload in the cache when a hazard is
	// cancelled while active is masked, and the next unmask + reconnect
	// would resurrect the cancelled alert on the broker.
	delSeq, err := o.trackActiveState(change.Event)
	if err != nil {
		return fmt.Errorf("active state: %w", err)
	}

	// Publish policy: when both categories are masked, the change is
	// consumed without any broker work (the admin reduced traffic on
	// purpose). When only one is on, the other is skipped silently.
	if !eventsOn && !activeOn {
		return nil
	}
	if err := o.ensureConnected(ctx); err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	msg := toWireEvent(change)
	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal change: %w", err)
	}

	if eventsOn {
		topic := o.cfg.TopicPrefix + "/events"
		token := o.client.Publish(topic, o.qos, false, payload)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-token.Done():
		}
		if err := token.Error(); err != nil {
			return fmt.Errorf("publish to %s: %w", topic, err)
		}
	}

	// The current event status is the authoritative decision for the
	// active view (not the change type alone): cancelled/expired delete
	// the retained topic, active replaces it, anything else is ignored.
	// After the per-event topic, the consolidated retained active list is
	// republished so subscribers can fetch the whole active set from ONE
	// topic instead of reconstructing it from /active/#.
	if !activeOn {
		return nil
	}
	if err := o.publishActiveState(ctx, change.Event, delSeq); err != nil {
		return fmt.Errorf("active state publish: %w", err)
	}
	if err := o.publishActiveList(ctx); err != nil {
		return fmt.Errorf("active list: %w", err)
	}
	return nil
}

// trackActiveState updates the LOCAL desired active-view state (cache +
// pending-delete queue) without any network I/O: it runs on every change,
// even while the active category is masked, so the bookkeeping can never
// diverge from the journal. It returns the generation of a registered
// pending delete (0 otherwise), which publishActiveState uses for its
// stale-safe cleanup.
func (o *Output) trackActiveState(event core.HazardEvent) (uint64, error) {
	topic := o.activeTopic(event.Source, event.Key())
	switch event.Status {
	case core.StatusActive:
		payload, err := o.activePayload(event)
		if err != nil {
			return 0, err
		}
		o.activeMu.Lock()
		o.activeSeq++
		o.activeCache[event.Key()] = activeCacheEntry{key: event.Key(), topic: topic, payload: payload, wire: wireActiveHazard{
			SchemaVersion: wireSchemaVersion, Type: "active_hazard", EventKey: event.Key(), Event: wireHazardEventOf(event),
		}, seq: o.activeSeq}
		// Reactivation: any older pending delete for this key is stale.
		delete(o.pendingDeletes, event.Key())
		o.activeMu.Unlock()
		return 0, nil
	case core.StatusCancelled, core.StatusExpired:
		// Register the desired ABSENCE before any network publish: if the
		// DELETE never happens (masked, disconnected, publish failure), a
		// later unmask/reconnect rehydrates from pendingDeletes and the
		// deletion is never forgotten.
		o.activeMu.Lock()
		delete(o.activeCache, event.Key())
		o.activeSeq++
		delSeq := o.activeSeq
		o.pendingDeletes[event.Key()] = activeDeleteEntry{key: event.Key(), topic: topic, seq: delSeq}
		o.activeMu.Unlock()
		return delSeq, nil
	default:
		// Unknown lifecycle state: /events already carried the
		// transition; the active view only models the three known states.
		return 0, nil
	}
}

// publishActiveState performs the NETWORK half of one event's
// active-view state: the retained document for an active hazard, the
// retained delete for a cancelled/expired one. The pending delete is
// dropped only when the delete publish succeeded AND the registration
// still carries the same generation.
func (o *Output) publishActiveState(ctx context.Context, event core.HazardEvent, delSeq uint64) error {
	topic := o.activeTopic(event.Source, event.Key())
	switch event.Status {
	case core.StatusActive:
		payload, err := o.activePayload(event)
		if err != nil {
			return err
		}
		return o.publishActive(ctx, topic, payload)
	case core.StatusCancelled, core.StatusExpired:
		// A zero-length retained payload deletes the retained topic, so
		// late subscribers never see this hazard under /active/# again.
		if err := o.publishActive(ctx, topic, []byte{}); err != nil {
			// The pending delete stays registered for later recovery; the
			// error keeps the journal change unacknowledged upstream.
			return err
		}
		if delSeq == 0 {
			return nil
		}
		o.activeMu.Lock()
		if cur, ok := o.pendingDeletes[event.Key()]; ok && cur.seq == delSeq {
			delete(o.pendingDeletes, event.Key())
		}
		o.activeMu.Unlock()
		return nil
	default:
		return nil
	}
}

// SeedActiveState implements plugin.ActiveStateSeeder for startup
// reconstruction: it registers one desired active payload in the in-memory
// cache ONLY — no network I/O, no blocking — so the SQLite-backed startup
// seeding cannot serialize on a slow broker. The actual publication happens
// later in one bounded rehydration pass (see RehydrateActiveState) or on
// the next (re)connect.
func (o *Output) SeedActiveState(event core.HazardEvent) error {
	if event.Status != core.StatusActive {
		return nil
	}
	topic := o.activeTopic(event.Source, event.Key())
	payload, err := o.activePayload(event)
	if err != nil {
		return err
	}
	o.activeMu.Lock()
	o.activeSeq++
	o.activeCache[event.Key()] = activeCacheEntry{key: event.Key(), topic: topic, payload: payload, wire: wireActiveHazard{
		SchemaVersion: wireSchemaVersion, Type: "active_hazard", EventKey: event.Key(), Event: wireHazardEventOf(event),
	}, seq: o.activeSeq}
	// Reactivation: any older pending delete for this key is stale.
	delete(o.pendingDeletes, event.Key())
	o.activeMu.Unlock()
	return nil
}

// RehydrateActiveState implements plugin.ActiveStateRehydrater: it
// triggers one bounded background rehydration pass and returns
// immediately, so the output worker enters normal journal delivery without
// waiting for the network.
func (o *Output) RehydrateActiveState() {
	o.rehydrateOnConnect()
}

// activeTopic maps an event to its retained active topic:
// <topic_prefix>/active/<source>/<sha256(event_key)>.
func (o *Output) activeTopic(source, eventKey string) string {
	return o.cfg.TopicPrefix + "/active/" + source + "/" + activeID(eventKey)
}

// activeID derives the MQTT-safe final topic level from the logical event
// key: 64 lowercase hex characters. Raw event keys may contain anything
// (slashes, MQTT wildcards, Unicode, long strings) and never appear in the
// topic; the full key stays inside the payload.
func activeID(eventKey string) string {
	sum := sha256.Sum256([]byte(eventKey))
	return hex.EncodeToString(sum[:])
}

// activePayload builds the canonical active_hazard wire document. The event
// block reuses the exact same wireHazardEvent mapping as /events — there is
// no second, slightly different hazard JSON definition.
func (o *Output) activePayload(event core.HazardEvent) ([]byte, error) {
	payload, err := json.Marshal(wireActiveHazard{
		SchemaVersion: wireSchemaVersion,
		Type:          "active_hazard",
		EventKey:      event.Key(),
		Event:         wireHazardEventOf(event),
	})
	if err != nil {
		return nil, fmt.Errorf("marshal active state: %w", err)
	}
	return payload, nil
}

// publishActive performs one retained publish with a bounded wait.
func (o *Output) publishActive(ctx context.Context, topic string, payload []byte) error {
	if err := o.ensureConnected(ctx); err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	token := o.client.Publish(topic, o.qos, true, payload)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-token.Done():
	}
	if err := token.Error(); err != nil {
		return fmt.Errorf("publish to %s: %w", topic, err)
	}
	return nil
}

// activeListTopic is the consolidated retained active-events document:
// <topic_prefix>/active-list. One retained message carries the WHOLE
// active set, so subscribers do not have to reconstruct it from the
// per-event /active/# topics. It sits OUTSIDE /active/# so receivers
// never try to parse it as a per-event document.
func (o *Output) activeListTopic() string {
	return o.cfg.TopicPrefix + "/active-list"
}

// wireActiveList is the retained payload on <topic_prefix>/active-list.
type wireActiveList struct {
	SchemaVersion int                  `json:"schema_version"` // STABLE
	Type          string               `json:"type"`           // STABLE: "active_list"
	GeneratedAt   string               `json:"generated_at"`   // STABLE: RFC3339 UTC observation time
	Count         int                  `json:"count"`
	Events        []wireActiveListItem `json:"events"`
}

// wireActiveListItem is one entry of the active list: the stable identity
// plus the SAME wireHazardEvent block used by /events and /active/#.
type wireActiveListItem struct {
	EventKey string          `json:"event_key"` // STABLE: source:source_id
	Event    wireHazardEvent `json:"event"`
}

// activeListPayload builds the consolidated document from the desired
// active cache, sorted by event key for deterministic output.
func (o *Output) activeListPayload(now time.Time) ([]byte, error) {
	o.activeMu.Lock()
	entries := make([]wireActiveListItem, 0, len(o.activeCache))
	for _, e := range o.activeCache {
		entries = append(entries, wireActiveListItem{EventKey: e.wire.EventKey, Event: e.wire.Event})
	}
	o.activeMu.Unlock()
	sort.Slice(entries, func(i, j int) bool { return entries[i].EventKey < entries[j].EventKey })

	payload, err := json.Marshal(wireActiveList{
		SchemaVersion: wireSchemaVersion,
		Type:          "active_list",
		GeneratedAt:   now.UTC().Format(time.RFC3339),
		Count:         len(entries),
		Events:        entries,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal active list: %w", err)
	}
	return payload, nil
}

// publishActiveList republishes the consolidated retained active list
// (a zero-count list is a valid, meaningful state).
func (o *Output) publishActiveList(ctx context.Context) error {
	payload, err := o.activeListPayload(time.Now())
	if err != nil {
		return err
	}
	return o.publishActive(ctx, o.activeListTopic(), payload)
}

// rehydrateOnConnect is the paho OnConnect hook: it rehydrates the
// retained active view in the background so the connection callback never
// blocks paho.
func (o *Output) rehydrateOnConnect() {
	go o.rehydrateActive()
}

// rehydrateActive republishes the whole desired active cache as retained
// topics and retries every pending retained deletion, e.g. after a broker
// restart lost its retained state or after a transient DELETE failure. At
// most one pass set runs at a time; the active-state mutex is never held
// during network waits (snapshots are copied first). After every republish
// the pass re-checks the desired state: a changed generation republishes
// the newer value, and an entry that DISAPPEARED (cancelled/expired during
// the stale publish) is registered as a pending delete and deleted after
// the stale publish — a cancelled hazard can never be resurrected by a
// stale snapshot, and a failed delete is never forgotten.
func (o *Output) rehydrateActive() {
	// Masked: keep the desired state and the pending deletes in memory;
	// the next reconnect after re-enabling rehydrates everything.
	if !mqttpolicy.Allowed(mqttpolicy.CatActive) {
		return
	}
	o.rehydrateMu.Lock()
	defer o.rehydrateMu.Unlock()
	for pass := 0; pass < maxRehydratePasses; pass++ {
		activeSnapshot := o.activeSnapshot()
		deleteSnapshot := o.pendingDeleteSnapshot()
		if len(activeSnapshot) == 0 && len(deleteSnapshot) == 0 {
			// Nothing to rehydrate, but the consolidated list must exist on
			// (re)connect — including the valid zero-count state.
			o.publishActiveListBestEffort()
			return
		}
		dirty := false
		for _, e := range activeSnapshot {
			ctx, cancel := context.WithTimeout(context.Background(), activeRehydrateTimeout)
			err := o.publishActive(ctx, e.topic, e.payload)
			cancel()
			if err != nil {
				slog.Warn("active state rehydration publish failed", "topic", e.topic, "error", err)
			}
			o.activeMu.Lock()
			current, ok := o.activeCache[e.key]
			o.activeMu.Unlock()
			switch {
			case !ok:
				// Desired state became ABSENT while the stale snapshot
				// publish was in flight (cancel/expire): ensure a pending
				// delete exists (unless the event was already reactivated)
				// and delete the retained topic AFTER the stale publish. A
				// failed corrective delete stays registered and is retried
				// on the next pass/reconnect.
				if d, registered := o.registerPendingDeleteIfAbsent(e.key, e.topic); registered {
					o.attemptDelete(d.key, d.topic, d.seq)
				}
				dirty = true
			case current.seq != e.seq:
				dirty = true
			}
		}
		for _, d := range deleteSnapshot {
			o.attemptDelete(d.key, d.topic, d.seq)
			o.activeMu.Lock()
			_, activeNow := o.activeCache[d.key]
			o.activeMu.Unlock()
			if activeNow {
				// Reactivation raced the delete publish: the active value
				// must win — repeat the pass so it is republished.
				dirty = true
			}
		}
		if !dirty {
			// Converged: republish the consolidated list so it matches the
			// final desired state.
			o.publishActiveListBestEffort()
			return
		}
	}
	slog.Warn("active state rehydration did not converge within the iteration bound; a later update or reconnect republishes", "passes", maxRehydratePasses)
}

// publishActiveListBestEffort republishes the consolidated retained list
// with a bounded timeout; failures are logged (a later Handle or reconnect
// retries), never fatal to rehydration.
func (o *Output) publishActiveListBestEffort() {
	if !mqttpolicy.Allowed(mqttpolicy.CatActive) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), activeRehydrateTimeout)
	if err := o.publishActiveList(ctx); err != nil {
		slog.Warn("active list republish failed", "topic", o.activeListTopic(), "error", err)
	}
	cancel()
}

// registerPendingDeleteIfAbsent records that a retained topic must NOT
// exist, UNLESS the current desired state is already ACTIVE (a
// reactivation that raced the check) — the whole decision happens in one
// activeMu critical section so a stale tombstone can never be recreated
// after a reactivation. An existing pending delete is reused (no
// generation churn). It returns the authoritative entry and whether a
// delete may be attempted.
func (o *Output) registerPendingDeleteIfAbsent(key, topic string) (activeDeleteEntry, bool) {
	o.activeMu.Lock()
	defer o.activeMu.Unlock()
	if _, active := o.activeCache[key]; active {
		return activeDeleteEntry{}, false
	}
	if existing, ok := o.pendingDeletes[key]; ok {
		return existing, true
	}
	o.activeSeq++
	d := activeDeleteEntry{key: key, topic: topic, seq: o.activeSeq}
	o.pendingDeletes[key] = d
	return d, true
}

// attemptDelete publishes one retained zero-length delete — but ONLY if the
// delete still represents the newest desired state at publication time: the
// pending registration must exist with the SAME generation and no newer
// ACTIVE entry may exist. A stale delete (invalidated by a reactivation or
// replaced by a newer deletion) is skipped entirely: it must never mutate
// MQTT after being invalidated. On success the registration is dropped
// only if it still carries the same generation; on failure it stays so a
// later reconnect retries it.
func (o *Output) attemptDelete(key, topic string, seq uint64) {
	o.activeMu.Lock()
	current, pending := o.pendingDeletes[key]
	_, active := o.activeCache[key]
	valid := pending && current.seq == seq && !active
	o.activeMu.Unlock()
	if !valid {
		// Stale delete: newer ACTIVE state or a newer deletion exists.
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), activeRehydrateTimeout)
	err := o.publishActive(ctx, topic, []byte{})
	cancel()
	if err != nil {
		slog.Warn("active state delete failed; retried on the next reconnect", "topic", topic, "error", err)
		return
	}
	o.activeMu.Lock()
	if cur, ok := o.pendingDeletes[key]; ok && cur.seq == seq {
		delete(o.pendingDeletes, key)
	}
	o.activeMu.Unlock()
}

// pendingDeleteSnapshot copies the unresolved deletions without holding the
// active-state mutex during any network operation.
func (o *Output) pendingDeleteSnapshot() []activeDeleteEntry {
	o.activeMu.Lock()
	defer o.activeMu.Unlock()
	out := make([]activeDeleteEntry, 0, len(o.pendingDeletes))
	for _, d := range o.pendingDeletes {
		out = append(out, d)
	}
	return out
}

// PendingDeletes implements plugin.PendingDeleteTracker: a snapshot of the
// unresolved retained deletions. The output worker persists it durably
// BEFORE acknowledging the journal change, so a restart can replay deletes
// the journal no longer remembers (e.g. collected while the active
// category was masked) and the stale retained alert cannot survive the
// restart.
func (o *Output) PendingDeletes() []plugin.PendingDelete {
	o.activeMu.Lock()
	defer o.activeMu.Unlock()
	out := make([]plugin.PendingDelete, 0, len(o.pendingDeletes))
	for _, d := range o.pendingDeletes {
		out = append(out, plugin.PendingDelete{Key: d.key, Topic: d.topic})
	}
	return out
}

// RestorePendingDeletes implements plugin.PendingDeleteTracker: it replays
// the durably persisted deletions. The worker calls it at startup BEFORE
// the active seeding, so a key that is active again cleans its stale
// deletion (SeedActiveState / trackActiveState remove the entry), and the
// rehydration pass deletes the retained topic of every still-retired key.
func (o *Output) RestorePendingDeletes(deletes []plugin.PendingDelete) {
	o.activeMu.Lock()
	defer o.activeMu.Unlock()
	for _, d := range deletes {
		o.activeSeq++
		o.pendingDeletes[d.Key] = activeDeleteEntry{key: d.Key, topic: d.Topic, seq: o.activeSeq}
	}
}

// activeSnapshot copies the desired active cache without holding the
// active-state mutex during any network operation.
func (o *Output) activeSnapshot() []activeCacheEntry {
	o.activeMu.Lock()
	defer o.activeMu.Unlock()
	out := make([]activeCacheEntry, 0, len(o.activeCache))
	for _, e := range o.activeCache {
		e.payload = append([]byte(nil), e.payload...)
		out = append(out, e)
	}
	return out
}

// PublishStatus publishes the retained application status topic
// (<topic_prefix>/status). Retention means the latest known status is
// available to new subscribers.
func (o *Output) PublishStatus(ctx context.Context, status plugin.Status) error {
	if !mqttpolicy.Allowed(mqttpolicy.CatStatus) {
		return nil // masked by the publish policy
	}
	if err := o.ensureConnected(ctx); err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	msg := toWireStatus(status, time.Now())
	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal status: %w", err)
	}

	topic := o.cfg.TopicPrefix + "/status"
	token := o.client.Publish(topic, o.qos, true, payload)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-token.Done():
	}
	if err := token.Error(); err != nil {
		return fmt.Errorf("publish to %s: %w", topic, err)
	}
	return nil
}

// informationTopic maps an information message to its retained MQTT topic:
// <topic_prefix>/info/<source>/<producer_id>/<key>/<kind>. The producer
// segment (configured source instance ID) prevents collisions between two
// instances of the same plugin with the same location. All segments are
// validated safe slugs, so the topic can never collide with MQTT
// wildcards or the hazard /events and /status topics.
// errBrokerNotConnected marks an information snapshot that was skipped because
// the broker connection is down: latest-state data is republished by the next
// poll, so this is a skip, not a loss.
var errBrokerNotConnected = errors.New("mqtt: broker not connected")

func (o *Output) informationTopic(message core.InformationMessage) string {
	return o.cfg.TopicPrefix + "/info/" + message.Source + "/" + message.ProducerID + "/" + message.Key + "/" + message.Kind
}

// PublishInformation publishes a non-hazard informational snapshot as a
// RETAINED message on the information topic with the configured QoS. It is
// auxiliary latest-state delivery: failures are returned to the output
// worker, logged, and never touch the hazard journal, cursors or failure
// counters. The payload is the message's complete wire document (already
// normalized by the producer); nothing is wrapped or re-marshaled here.
func (o *Output) PublishInformation(ctx context.Context, message core.InformationMessage) error {
	if !mqttpolicy.Allowed(mqttpolicy.CatInfo) {
		return nil // masked by the publish policy
	}
	if err := message.Validate(); err != nil {
		return fmt.Errorf("invalid information message: %w", err)
	}
	// Information snapshots are latest-state: the producer republishes the same
	// document on its next poll, so waiting for a broker that is not there buys
	// nothing and costs the whole per-call budget. Waiting for the connection
	// also sat exactly on that budget (a 10 s connect against a 10 s callback
	// timeout), which the worker reported as a contract violation and answered
	// by switching the capability off. Skip it instead: the next poll publishes.
	o.mu.Lock()
	open := o.client.IsConnectionOpen()
	o.mu.Unlock()
	if !open {
		return fmt.Errorf("%w: broker connection is down, the next poll republishes", errBrokerNotConnected)
	}
	topic := o.informationTopic(message)
	// Paho accepts string/[]byte/bytes.Buffer payloads only; convert the
	// RawMessage explicitly.
	token := o.client.Publish(topic, o.qos, true, []byte(message.Payload))
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-token.Done():
	}

	if err := token.Error(); err != nil {
		return fmt.Errorf("publish to %s: %w", topic, err)
	}
	return nil
}

// Close publishes a retained offline status (bounded wait) and disconnects
// cleanly. A graceful DISCONNECT also cancels the broker-side last will, so
// the offline state is published exactly once. Failure to publish must not
// hang shutdown.
func (o *Output) Close() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.client.IsConnectionOpen() && mqttpolicy.Allowed(mqttpolicy.CatStatus) {
		topic := o.cfg.TopicPrefix + "/status"
		payload, err := json.Marshal(offlineWireStatus(time.Now()))
		if err != nil {
			slog.Warn("marshal graceful offline status failed", "error", err)
		} else {
			token := o.client.Publish(topic, o.qos, true, payload)
			select {
			case <-token.Done():
				// The publish completed; report transport errors instead
				// of leaving the retained status stale silently.
				if err := token.Error(); err != nil {
					slog.Warn("graceful offline status publish failed", "topic", topic, "error", err)
				}
			case <-time.After(offlinePublishTimeout):
				slog.Warn("graceful offline status publish timed out", "topic", topic)
			}
		}
	}
	o.client.Disconnect(250)
	return nil
}

// ensureConnected waits until an active broker connection exists (or ctx
// expires). Paho's own state is authoritative: with AutoReconnect enabled
// it returns to reconnect mode on loss and re-establishes by itself; a
// Connect() call during reconnect mode completes immediately as a no-op.
// The durable journal provides delivery retry, so MQTT does not need
// offline persistence of its own.
func (o *Output) ensureConnected(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.client.IsConnectionOpen() {
		return nil
	}
	token := o.client.Connect()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-token.Done():
	}
	if err := token.Error(); err != nil {
		return err
	}
	return nil
}

// ---- wire schema ----
//
// The MQTT payloads below are the public contract. Fields marked STABLE are
// guaranteed to remain present with the same meaning in future releases;
// additional fields may be added at any time.

// wireEvent is the event stream payload (<topic_prefix>/events).
type wireEvent struct {
	SchemaVersion int             `json:"schema_version"`      // STABLE
	ChangeID      int64           `json:"change_id"`           // STABLE: journal ID (unique within ONE WarnFlux database)
	ChangeType    string          `json:"change_type"`         // STABLE: new|updated|cancelled|expired
	EventKey      string          `json:"event_key"`           // STABLE: source:source_id — the logical upstream event
	Publisher     string          `json:"publisher,omitempty"` // STABLE: persistent UUID of this WarnFlux instance
	Event         wireHazardEvent `json:"event"`
}

// wireActiveHazard is the retained active-view payload
// (<topic_prefix>/active/<source>/<sha256(event_key)>). It is a small
// wrapper around the SAME wireHazardEvent used by /events: an active-state
// snapshot is not a journal transition, but the hazard field semantics are
// identical.
type wireActiveHazard struct {
	SchemaVersion int             `json:"schema_version"` // STABLE
	Type          string          `json:"type"`           // STABLE: "active_hazard"
	EventKey      string          `json:"event_key"`      // STABLE: source:source_id
	Event         wireHazardEvent `json:"event"`
}

type wireHazardEvent struct {
	Source   string `json:"source"`    // STABLE
	SourceID string `json:"source_id"` // STABLE
	Category string `json:"category"`
	Event    string `json:"event"` // STABLE
	Severity string `json:"severity"`
	// ProviderSeverity is the raw provider-scale value (diagnostics only).
	ProviderSeverity string   `json:"provider_severity,omitempty"`
	Urgency          string   `json:"urgency"`
	Certainty        string   `json:"certainty"`
	Headline         string   `json:"headline"`
	Description      string   `json:"description"`
	Instruction      string   `json:"instruction"`
	EffectiveAt      *string  `json:"effective_at,omitempty"`
	ExpiresAt        *string  `json:"expires_at,omitempty"`
	Latitude         *float64 `json:"latitude,omitempty"`
	Longitude        *float64 `json:"longitude,omitempty"`
	// Path is the optional stretch the event covers (two or more points):
	// a road segment a provider localises with coordinates (GDDKiA DATEX).
	Path       []core.GeoPoint `json:"path,omitempty"`
	Areas      []string        `json:"areas"`
	Status     string          `json:"status"` // STABLE: active|cancelled|expired
	SourceURL  string          `json:"source_url"`
	ReceivedAt string          `json:"received_at"`
	UpdatedAt  string          `json:"updated_at"`
}

// wireStatus is the retained status payload (<topic_prefix>/status).
type wireStatus struct {
	SchemaVersion           int               `json:"schema_version"` // STABLE
	Service                 string            `json:"service"`        // STABLE
	State                   string            `json:"state"`          // STABLE: running
	GeneratedAt             string            `json:"generated_at"`   // STABLE: RFC3339 UTC observation time
	Version                 string            `json:"version"`
	UptimeSeconds           int64             `json:"uptime_seconds"`
	DatabaseHealthy         bool              `json:"database_healthy"`
	PendingChanges          int               `json:"pending_changes"`
	OldestPendingAgeSeconds int64             `json:"oldest_pending_age_seconds"`
	Sources                 []wirePluginState `json:"sources"`
	Outputs                 []wirePluginState `json:"outputs"`
}

type wirePluginState struct {
	ID                  string `json:"id"`
	Type                string `json:"type"`
	State               string `json:"state"`
	ConsecutiveFailures int    `json:"consecutive_failures"`
	RestartCount        int    `json:"restart_count"`
	LastError           string `json:"last_error,omitempty"`
}

func toWireEvent(change core.EventChange) wireEvent {
	return wireEvent{
		SchemaVersion: wireSchemaVersion,
		ChangeID:      change.ID,
		ChangeType:    string(change.Type),
		EventKey:      change.Event.Key(),
		Publisher:     change.Publisher,
		Event:         wireHazardEventOf(change.Event),
	}
}

// wireHazardEventOf is the single hazard wire mapping shared by the /events
// stream and the /active retained view.
func wireHazardEventOf(event core.HazardEvent) wireHazardEvent {
	return wireHazardEvent{
		Source:           event.Source,
		SourceID:         event.SourceID,
		Category:         event.Category,
		Event:            event.Event,
		Severity:         event.Severity,
		ProviderSeverity: event.ProviderSeverity,
		Urgency:          event.Urgency,
		Certainty:        event.Certainty,
		Headline:         event.Headline,
		Description:      event.Description,
		Instruction:      event.Instruction,
		EffectiveAt:      wireTime(event.EffectiveAt),
		ExpiresAt:        wireTime(event.ExpiresAt),
		Latitude:         event.Latitude,
		Longitude:        event.Longitude,
		Path:             event.Path,
		Areas:            event.Areas,
		Status:           string(event.Status),
		SourceURL:        event.SourceURL,
		ReceivedAt:       formatWireTime(event.ReceivedAt),
		UpdatedAt:        formatWireTime(event.UpdatedAt),
	}
}

// currentError reports the error of a component that is STILL failing. The
// tracker keeps the text of the last failure after a recovery (useful in the
// log and the panel detail), but publishing it in the status document made a
// healthy station look broken: a consumer read `state=running` with a
// `last_error` from a timeout hours ago (reported after the daily review).
func currentError(p plugin.PluginStatus) string {
	if p.ConsecutiveFailures == 0 && p.State == plugin.StateRunning {
		return ""
	}
	return p.LastError
}

func toWireStatus(status plugin.Status, now time.Time) wireStatus {
	out := wireStatus{
		SchemaVersion:           wireSchemaVersion,
		Service:                 "warnflux",
		State:                   "running",
		GeneratedAt:             now.UTC().Format(time.RFC3339),
		Version:                 status.Version,
		UptimeSeconds:           int64(status.Uptime.Seconds()),
		DatabaseHealthy:         status.DatabaseHealthy,
		PendingChanges:          status.PendingChanges,
		OldestPendingAgeSeconds: int64(status.OldestPendingAge.Seconds()),
	}
	for _, p := range status.Sources {
		out.Sources = append(out.Sources, wirePluginState{
			ID:                  p.ID,
			Type:                p.Type,
			State:               string(p.State),
			ConsecutiveFailures: p.ConsecutiveFailures,
			RestartCount:        p.RestartCount,
			LastError:           currentError(p),
		})
	}
	for _, p := range status.Outputs {
		out.Outputs = append(out.Outputs, wirePluginState{
			ID:                  p.ID,
			Type:                p.Type,
			State:               string(p.State),
			ConsecutiveFailures: p.ConsecutiveFailures,
			RestartCount:        p.RestartCount,
			LastError:           currentError(p),
		})
	}
	return out
}

func wireTime(t *time.Time) *string {
	if t == nil {
		return nil
	}
	s := t.UTC().Format(time.RFC3339Nano)
	return &s
}

func formatWireTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

// normalizeTopicPrefix trims whitespace and trailing slashes (so
// "warnflux/" does not become "warnflux//events"), defaults an
// empty prefix to "warnflux", and rejects values that would corrupt
// the topics WarnFlux publishes to.
func normalizeTopicPrefix(raw string) (string, error) {
	prefix := strings.TrimRight(strings.TrimSpace(raw), "/")
	if prefix == "" {
		return "warnflux", nil
	}
	if strings.ContainsAny(prefix, "+#") || strings.ContainsRune(prefix, 0) {
		return "", fmt.Errorf("topic_prefix must not contain '+', '#' or NUL characters")
	}
	return prefix, nil
}

// offlineWireStatus builds the wire payload for the offline state. It is
// shared by the retained last will and the graceful shutdown publication,
// so both use exactly the same core wire semantics.
func offlineWireStatus(now time.Time) wireStatus {
	return wireStatus{
		SchemaVersion: wireSchemaVersion,
		Service:       "warnflux",
		State:         "offline",
		GeneratedAt:   now.UTC().Format(time.RFC3339),
	}
}

// routePahoLogs silences paho's verbose protocol debug output and routes
// warnings and errors through slog. This is the single MQTT logging
// adapter in the repository.
func routePahoLogs() {
	paho.DEBUG = discardLogger{}
	paho.WARN = slogAdapter{level: slog.LevelWarn}
	paho.ERROR = slogAdapter{level: slog.LevelError}
	paho.CRITICAL = slogAdapter{level: slog.LevelError}
}

type discardLogger struct{}

func (discardLogger) Println(_ ...any)          {}
func (discardLogger) Printf(_ string, _ ...any) {}

// benignPahoPatterns are routine disconnect/reconnect/store messages that
// paho reports at ERROR/WARN. They are expected during broker reconnects
// and graceful shutdown (paho tears the socket down before its comms
// goroutine notices), so they are logged at debug instead of alarming
// operators with error-level noise on production.
var benignPahoPatterns = []string{
	"Connect comms goroutine - error triggered",
	"internalConnLost",
	"memorystore",
}

type slogAdapter struct{ level slog.Level }

func (a slogAdapter) log(v ...any) {
	msg := fmt.Sprint(v...)
	level := a.level
	for _, p := range benignPahoPatterns {
		if strings.Contains(msg, p) {
			level = slog.LevelDebug
			break
		}
	}
	slog.Log(context.Background(), level, msg)
}

func (a slogAdapter) Println(v ...any) {
	a.log(v...)
}

func (a slogAdapter) Printf(format string, v ...any) {
	a.log(fmt.Sprintf(format, v...))
}

// Register registers the MQTT output plugin type.
func Register(reg *plugin.Registry) error {
	return reg.RegisterOutput(Type, New)
}
