// Package core holds the normalized hazard event model shared by all
// sources, the ingestion pipeline and outputs.
package core

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/szporwolik/WarnFlux/internal/severity"
)

// GeoPoint is one coordinate of an event's path.
type GeoPoint struct {
	Lat float64 `json:"lat"`
	Lon float64 `json:"lon"`
}

// EventStatus is the lifecycle state of an event as persisted by WarnFlux.
//
// "updated" is deliberately not a status: it is a change type reported when
// an active event's content changes.
type EventStatus string

const (
	// StatusActive is the normal state of a live event.
	StatusActive EventStatus = "active"
	// StatusCancelled means a source explicitly withdrew the event.
	StatusCancelled EventStatus = "cancelled"
	// StatusExpired means the event's ExpiresAt time has passed. It is set
	// only by the expiration worker, never by ingestion.
	StatusExpired EventStatus = "expired"
)

// HazardEvent is the normalized representation of a hazard or emergency
// alert produced by a source adapter.
type HazardEvent struct {
	// Source identifies the originating provider, e.g. "meteoalarm".
	Source string
	// SourceID is the provider-specific identifier of the event. Together
	// with Source it forms the stable event identity.
	SourceID string
	// Producer is the configured source INSTANCE that produced the event
	// (the YAML source id, e.g. "burze-main"), never the plugin type —
	// that is Source. The management layer stamps it; source plugins must
	// not set it, and it never crosses the wire (an event received from
	// another station or from an ingest endpoint has no producer).
	//
	// Two instances of one plugin type publish under the same Source slug,
	// so this is the ONLY thing that tells their events apart. A
	// full-snapshot source reconciles (cancels) the disappearances of the
	// events it owns, so without an owner one instance would withdraw the
	// alerts of its sibling (reported P1).
	//
	// It is deliberately NOT part of the event identity (Source+SourceID)
	// nor of the fingerprint: the same provider hazard stays one event
	// with one number, whoever of the instances reported it.
	Producer string

	Category string
	Event    string
	// Severity is the canonical WarnFlux severity (unknown/minor/moderate/
	// severe/extreme). It is the ONLY severity the routing engine sees;
	// adapters map provider scales onto it.
	Severity string
	// ProviderSeverity keeps the raw provider-scale value for diagnostics
	// (e.g. IMGW degree "2"). It never participates in routing or in the
	// event fingerprint.
	ProviderSeverity string
	Urgency          string
	Certainty        string

	Headline    string
	Description string
	Instruction string

	EffectiveAt *time.Time
	ExpiresAt   *time.Time

	Latitude  *float64
	Longitude *float64

	// Path optionally describes a STRETCH rather than a point: a road segment
	// a provider localises with two or more coordinates (DATEX OpenLR gives the
	// first and last reference point). The map draws a line through them; an
	// empty slice keeps the event a single pin, which is what every point-based
	// source produces.
	Path []GeoPoint

	Areas []string

	Status EventStatus

	SourceURL string

	// ReceivedAt / UpdatedAt are CORE-owned ingestion metadata: the store
	// assigns them (first receipt time / persistence transition time).
	// Source plugins must not set them; provider-origin timestamps would
	// need dedicated fields.
	ReceivedAt time.Time
	// UpdatedAt is when the persisted content/lifecycle last changed.
	UpdatedAt time.Time
}

// sourcePattern constrains source names to a safe namespace: lowercase
// alphanumeric plus dot, underscore and hyphen. Because the separator ":"
// can never appear in a source name, two (source, sourceID) pairs cannot
// map to the same logical key.
var sourcePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// maxSourceIDLength bounds provider-specific IDs.
const maxSourceIDLength = 512

// EventKey builds the stable logical identity of an event from its source
// and source-specific ID, e.g. "meteoalarm:2.49.0.1.616.0.DEU...". Callers
// must pass a normalized (lowercase) source name.
func EventKey(source, sourceID string) string {
	return source + ":" + sourceID
}

// Key returns the stable logical identity of the event.
func (e HazardEvent) Key() string {
	return EventKey(e.Source, e.SourceID)
}

// MessageID derives the short, human-usable identifier of one hazard.
// The format is READABLE: "WF-" followed by MMDDHHMMNN — month and day
// of month, hour and minute in 24-hour form, and a per-minute sequence
// assigned in generation order. The sequence is decimal first, so the
// ids operators exchange on the radio are what they always were
// ("01".."99"), and beyond that it continues with letter-leading codes
// ("A0".."ZZ"): one minute carries 1035 distinct ids instead of the 99 a
// saturating counter allowed — the 100th message of
// a minute used to reuse the id of the 99th, which left operators unable
// to name one alarm unambiguously (reported P2). A minute that is spent
// entirely is handled explicitly: assignments continue in the NEXT
// minute's bucket — walking past every bucket that is already full —
// rather than reusing a number, so ids stay unique even then (unreachable
// at real message rates; the id then shows the bucket its number came
// from). Operators cite the id on the radio, in mails, on
// Discord and in the web UI to refer to one specific communication.
//
// The id is stable per event key. A process assigns it once and keeps it
// across renders, channels and repeated sends; when a MessageIDStore is
// wired (SetMessageIDStore) the assignment is also durable, so a restart
// never renumbers an event an operator has already cited. Without a
// store it is only kept in memory and a fresh process mints new ids.
// The result is a fixed 13 characters.
func MessageID(eventKey string) string {
	return MessageIDAt(eventKey, time.Now())
}

// MessageIDAt is the clock-injectable form of MessageID: it pins the
// generation time (tests use it) while sharing the same per-key cache.
func MessageIDAt(eventKey string, now time.Time) string {
	msgIDMu.Lock()
	defer msgIDMu.Unlock()
	if id, ok := msgIDByKey[eventKey]; ok {
		return id
	}
	// A durable assignment (e.g. from an earlier process) wins over
	// minting a fresh id: an id already cited must never change.
	if msgIDStore != nil {
		if id, ok, err := msgIDStore.LoadMessageID(context.Background(), eventKey); err != nil {
			msgIDLog("message id lookup failed", "event_key", eventKey, "error", err)
		} else if ok {
			msgIDByKey[eventKey] = id
			return id
		}
	}
	if len(msgIDByKey) >= msgIDCacheCap {
		// The cache is a bounded hot path; with a store wired it remains
		// the durable source of truth for evicted keys.
		clear(msgIDByKey)
	}
	minute := now.Format("20060102-1504")
	if minute > msgIDMinute {
		// A newer minute (or the first assignment of this process): the
		// counter starts over, resuming the bucket's high-water mark from
		// the store so a restart inside the same minute never reuses a
		// number already cited. The bucket only ever moves FORWARD — a
		// clock that jumps back (or a replayed older timestamp) must not
		// re-enter a bucket whose numbers are spent.
		msgIDMinute = minute
		msgIDSeq = resumeMsgIDSeq(minute)
	}
	// Walk past every SPENT bucket, not just one: after a restart (or a
	// burst big enough to fill several minutes) the next bucket may be
	// full as well, and a single step used to leave the sequence above the
	// capacity — the formatter then returned the last code again and two
	// messages shared an id (reported P2). The walk is a map read per
	// bucket, and a fresh bucket always has room, so it terminates.
	for msgIDSeq >= msgIDSeqCap {
		msgIDMinute = nextMsgIDBucket(msgIDMinute)
		msgIDSeq = resumeMsgIDSeq(msgIDMinute)
	}
	msgIDSeq++
	id := "WF-" + msgIDDigits(msgIDMinute) + msgIDSeqText(msgIDSeq)
	msgIDByKey[eventKey] = id
	if msgIDStore != nil {
		a := MessageIDAssignment{EventKey: eventKey, MsgID: id, Minute: msgIDMinute, Seq: msgIDSeq, CreatedAt: now}
		if err := msgIDStore.SaveMessageID(context.Background(), a); err != nil {
			msgIDLog("message id save failed", "event_key", eventKey, "error", err)
		}
	}
	return id
}

// msgIDSeqCap is how many messages one minute can number: the 99 decimal
// two-digit sequences operators already cite ("01".."99") plus the 936
// two-character codes that start with a letter ("A0".."ZZ").
const msgIDSeqCap = 99 + 26*36

// msgIDAlphabet is the character set of the sequence codes.
const msgIDAlphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"

// msgIDSeqText renders one sequence number in the identifier's two
// characters: "01".."99" keep exactly the decimal form operators cite,
// and the numbers beyond continue with a letter-leading pair, so an id
// carrying letters is never one an operator could confuse with a decimal
// one. The caller holds msgIDMu.
func msgIDSeqText(seq int) string {
	switch {
	case seq < 0:
		seq = 0
	case seq > msgIDSeqCap:
		// Out of range is a bug in the caller (MessageIDAt walks past
		// spent buckets): clamp to the last code, but SAY so — a silent
		// clamp would hand out an identifier that already exists.
		msgIDLog("message id sequence exceeded the capacity", "seq", seq, "capacity", msgIDSeqCap)
		seq = msgIDSeqCap
	}
	if seq <= 99 {
		return fmt.Sprintf("%02d", seq)
	}
	// "A0" is the first letter-leading code: every value below it would
	// render as two digits.
	base := len(msgIDAlphabet)
	v := base*10 + seq - 100
	return string([]byte{msgIDAlphabet[v/base], msgIDAlphabet[v%base]})
}

// msgIDDigits renders "MMDDHHMM" from the "20060102-1504" bucket: an id
// shows the bucket its number was taken from.
func msgIDDigits(bucket string) string {
	if len(bucket) != len("20060102-1504") {
		return bucket
	}
	return bucket[4:8] + bucket[9:13]
}

// nextMsgIDBucket steps one minute forward: the explicitly handled
// overflow of a bucket whose two characters are spent.
func nextMsgIDBucket(bucket string) string {
	t, err := time.Parse("20060102-1504", bucket)
	if err != nil {
		return bucket
	}
	return t.Add(time.Minute).Format("20060102-1504")
}

// resumeMsgIDSeq reads the highest sequence already handed out in one
// bucket from the store (0 without a store, or on a read failure — the
// caller only ever loses the resume, never uniqueness inside a process).
// The caller holds msgIDMu.
func resumeMsgIDSeq(bucket string) int {
	if msgIDStore == nil {
		return 0
	}
	n, err := msgIDStore.HighestSeqInMinute(context.Background(), bucket)
	if err != nil {
		msgIDLog("message id sequence lookup failed", "minute", bucket, "error", err)
		return 0
	}
	return n
}

// MessageIDAssignment is one durable event-key → message-id mapping,
// carrying the minute bucket and sequence number that produced it so a
// restarted process can resume the sequence without reusing a number.
type MessageIDAssignment struct {
	EventKey string
	MsgID    string
	// Minute is the sequence bucket in "20060102-1504" form.
	Minute    string
	Seq       int
	CreatedAt time.Time
}

// MessageIDStore is the durability seam of the short message ids: the
// daemon wires its SQLite store so an id an operator already cited
// survives a restart. Implementations must be safe for concurrent use.
type MessageIDStore interface {
	// LoadMessageID returns the persisted id of eventKey, ok=false when
	// the key was never assigned. It is called while an ingest or
	// compose transaction may be open, so implementations must not
	// issue a database query here (see storage.MessageIDStore for the
	// single-connection deadlock that causes).
	LoadMessageID(ctx context.Context, eventKey string) (id string, ok bool, err error)
	// HighestSeqInMinute returns the largest sequence already handed out
	// in the given minute bucket (0 when none). Same rule as
	// LoadMessageID: no database query on this path.
	HighestSeqInMinute(ctx context.Context, minute string) (int, error)
	// SaveMessageID records one assignment, first writer wins. It may be
	// called with a transaction open and may persist behind the caller.
	SaveMessageID(ctx context.Context, a MessageIDAssignment) error
}

// Message-id generation state: the cache makes ids stable per event key
// within one process; the minute marker plus sequence yield the readable
// MMDDHHMMNN suffix; the optional store makes the assignments durable.
var (
	msgIDMu     sync.Mutex
	msgIDByKey  = make(map[string]string)
	msgIDMinute string
	msgIDSeq    int
	msgIDStore  MessageIDStore
	msgIDLogf   func(msg string, args ...any)
)

// SetMessageIDStore wires durable message-id persistence. store may be
// nil to disable it; logf (may be nil) receives non-fatal lookup/save
// failures, which never block id assignment.
func SetMessageIDStore(store MessageIDStore, logf func(msg string, args ...any)) {
	msgIDMu.Lock()
	defer msgIDMu.Unlock()
	msgIDStore = store
	msgIDLogf = logf
}

// msgIDLog reports a non-fatal persistence failure through the configured
// logger, if any.
func msgIDLog(msg string, args ...any) {
	if msgIDLogf != nil {
		msgIDLogf(msg, args...)
	}
}

// msgIDCacheCap bounds the per-key id cache; beyond it the cache resets.
// A wired store keeps the assignments durable, so evicted keys are re-read
// from it instead of being renumbered.
const msgIDCacheCap = 4096

// ValidateSource checks a canonical source name. Callers should normalize
// (lowercase + trim) before validating.
func ValidateSource(source string) error {
	if strings.TrimSpace(source) == "" {
		return errors.New("event source is required")
	}
	if !sourcePattern.MatchString(source) {
		return fmt.Errorf("event source %q must match [a-z0-9][a-z0-9._-]* (max 64 chars, lowercase)", source)
	}
	return nil
}

// ValidateSourceID checks a provider-specific event ID. Only harmless outer
// whitespace is ever removed; the value itself is never transformed.
func ValidateSourceID(sourceID string) error {
	if strings.TrimSpace(sourceID) == "" {
		return errors.New("event source_id is required")
	}
	if len(sourceID) > maxSourceIDLength {
		return fmt.Errorf("event source_id exceeds %d characters", maxSourceIDLength)
	}
	return nil
}

// Normalize fills in defaults so the event can be persisted: the source
// name is canonicalized, areas are trimmed/deduplicated, zero-value time
// pointers become nil and an empty status becomes active.
func (e *HazardEvent) Normalize() {
	e.Source = strings.ToLower(strings.TrimSpace(e.Source))
	e.SourceID = strings.TrimSpace(e.SourceID)
	e.Producer = strings.ToLower(strings.TrimSpace(e.Producer))
	e.Severity = strings.ToLower(strings.TrimSpace(e.Severity))
	if e.Status == "" {
		e.Status = StatusActive
	}
	if e.EffectiveAt != nil && e.EffectiveAt.IsZero() {
		e.EffectiveAt = nil
	}
	if e.ExpiresAt != nil && e.ExpiresAt.IsZero() {
		e.ExpiresAt = nil
	}
	e.Areas = normalizeAreas(e.Areas)
}

// normalizeAreas trims, drops empty entries and collapses duplicates into a
// fresh slice, so callers never share the original backing array.
// normalizeAreas trims and de-duplicates the affected-area list. The
// allocation is guarded: a collection already over the cap is returned
// untouched, so validation (not normalization) rejects it without first
// forcing a large allocation.
func normalizeAreas(areas []string) []string {
	if len(areas) == 0 {
		return nil
	}
	if len(areas) > maxAreas {
		return areas
	}
	seen := make(map[string]bool, len(areas))
	out := make([]string, 0, len(areas))
	for _, area := range areas {
		area = strings.TrimSpace(area)
		if area == "" || seen[area] {
			continue
		}
		seen[area] = true
		out = append(out, area)
	}
	return out
}

// Clone returns a deep copy of the event: slices and pointer fields are
// copied, so mutating the result can never affect the original.
func (e HazardEvent) Clone() HazardEvent {
	cp := e
	if e.EffectiveAt != nil {
		t := *e.EffectiveAt
		cp.EffectiveAt = &t
	}
	if e.ExpiresAt != nil {
		t := *e.ExpiresAt
		cp.ExpiresAt = &t
	}
	if e.Latitude != nil {
		v := *e.Latitude
		cp.Latitude = &v
	}
	if e.Longitude != nil {
		v := *e.Longitude
		cp.Longitude = &v
	}
	cp.Areas = append([]string(nil), e.Areas...)
	cp.Path = append([]GeoPoint(nil), e.Path...)
	return cp
}

// Validate checks the fields required for persistence. Optional CAP-like
// fields may be empty. Coordinates must be finite, within range, and either
// both or neither present.
// Final-safety-net size caps. Providers are review-gated code, but a single
// pathological adapter must not be able to inflate SQLite, the journal or
// MQTT payloads without bound. These are generous upper bounds (bytes),
// not content-policy limits.
const (
	maxShortFieldLen  = 256   // category, event, severity, urgency, certainty
	maxHeadlineLen    = 2048  // headline
	maxDescriptionLen = 32768 // description
	maxInstructionLen = 8192  // instruction
	maxSourceURLLen   = 2048  // source_url
	maxPathPoints     = 64
	maxAreas          = 512  // affected areas per event
	maxAreaLen        = 2048 // bytes per area label
)

func (e HazardEvent) Validate() error {
	if err := ValidateSource(e.Source); err != nil {
		return err
	}
	if err := ValidateSourceID(e.SourceID); err != nil {
		return err
	}
	// The producer is an instance id, so it lives in the same namespace as
	// a source name. Absent is legitimate: events that do not come from a
	// configured source instance have no owner.
	if e.Producer != "" {
		if err := ValidateSource(e.Producer); err != nil {
			return fmt.Errorf("event producer: %w", err)
		}
	}
	if strings.TrimSpace(e.Event) == "" {
		return errors.New("event type is required")
	}
	for _, f := range []struct {
		name  string
		value string
		max   int
	}{
		{"category", e.Category, maxShortFieldLen},
		{"event type", e.Event, maxShortFieldLen},
		{"severity", e.Severity, maxShortFieldLen},
		{"provider severity", e.ProviderSeverity, maxShortFieldLen},
		{"urgency", e.Urgency, maxShortFieldLen},
		{"certainty", e.Certainty, maxShortFieldLen},
		{"headline", e.Headline, maxHeadlineLen},
		{"description", e.Description, maxDescriptionLen},
		{"instruction", e.Instruction, maxInstructionLen},
		{"source url", e.SourceURL, maxSourceURLLen},
	} {
		if len(f.value) > f.max {
			return fmt.Errorf("event %s is %d bytes, maximum %d", f.name, len(f.value), f.max)
		}
	}
	// The model is closed: routing decisions are made exclusively on the
	// canonical severity scale. Provider vocabularies must be mapped by
	// the source adapter; raw provider text never reaches the engine.
	if !severity.Valid(e.Severity) {
		return fmt.Errorf("event severity %q is not a canonical WarnFlux severity (unknown, minor, moderate, severe or extreme)", e.Severity)
	}
	if len(e.Areas) > maxAreas {
		return fmt.Errorf("event has %d areas, maximum %d", len(e.Areas), maxAreas)
	}
	for i, a := range e.Areas {
		if len(a) > maxAreaLen {
			return fmt.Errorf("event area %d is %d bytes, maximum %d", i, len(a), maxAreaLen)
		}
	}
	switch e.Status {
	// The empty status is accepted: Normalize defaults it to active.
	case "", StatusActive, StatusCancelled:
	default:
		return fmt.Errorf("invalid event status %q", e.Status)
	}
	if (e.Latitude == nil) != (e.Longitude == nil) {
		return errors.New("event latitude and longitude must both be set or both be absent")
	}
	// A path describes a stretch; it is optional, bounded and must be sane: an
	// unbounded or NaN-laden geometry would break every map that draws it.
	if len(e.Path) > maxPathPoints {
		return fmt.Errorf("event path has %d points, maximum %d", len(e.Path), maxPathPoints)
	}
	for i, pt := range e.Path {
		if math.IsNaN(pt.Lat) || math.IsInf(pt.Lat, 0) || pt.Lat < -90 || pt.Lat > 90 {
			return fmt.Errorf("event path point %d has an invalid latitude %v", i, pt.Lat)
		}
		if math.IsNaN(pt.Lon) || math.IsInf(pt.Lon, 0) || pt.Lon < -180 || pt.Lon > 180 {
			return fmt.Errorf("event path point %d has an invalid longitude %v", i, pt.Lon)
		}
	}
	if e.Latitude != nil {
		if math.IsNaN(*e.Latitude) || math.IsInf(*e.Latitude, 0) {
			return fmt.Errorf("event latitude must be finite, got %v", *e.Latitude)
		}
		if *e.Latitude < -90 || *e.Latitude > 90 {
			return fmt.Errorf("event latitude out of range [-90, 90]: %v", *e.Latitude)
		}
	}
	if e.Longitude != nil {
		if math.IsNaN(*e.Longitude) || math.IsInf(*e.Longitude, 0) {
			return fmt.Errorf("event longitude must be finite, got %v", *e.Longitude)
		}
		if *e.Longitude < -180 || *e.Longitude > 180 {
			return fmt.Errorf("event longitude out of range [-180, 180]: %v", *e.Longitude)
		}
	}
	return nil
}
