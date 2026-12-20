// Package action contains the ActionPlugin contract, registry, manager and
// per-instance isolated worker.
//
// ActionPlugins are NOT OutputPlugins:
//   - an OutputPlugin is a durable subscriber to Router core transitions
//     (example: MQTT);
//   - an ActionPlugin is explicitly invoked by future dispatch rules via
//     Manager.Submit (examples: SMS, email, Discord, ntfy, CAT).
//
// ActionPlugins never automatically receive MQTT events. The dispatch
// ingress only normalizes events; the rule engine (later task) selects
// which action runs for which event.
package action

import (
	"context"
	"fmt"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/szporwolik/WarnFlux/internal/dispatch"
)

// AppInfo carries minimal application identity for contact actions: it
// lets an action brand its outbound messages (footer, links) without
// depending on the web layer or on configuration duplication.
type AppInfo struct {
	// Version is the resolved application version (ldflags).
	Version string `json:"version"`
	// Header1 is the primary system header (e.g. "SPOK"); it brands the
	// subject line as [Header1].
	Header1 string `json:"header1"`
	// Domain is the public domain this instance is served under, e.g.
	// "spok.example.com". May include a scheme; actions normalize it.
	Domain string `json:"domain"`
	// BasePath is the URL prefix the instance is served under ("" = the
	// site root, e.g. "/sosna"); deep links carry it after the domain.
	BasePath string `json:"base_path,omitempty"`
	// RepoURL is the public repository link.
	RepoURL string `json:"repo_url"`
	// Timezone is the station's display zone (IANA name, "UTC" when the
	// host cannot be detected): notification bodies render their
	// timestamps in it and NAME it, so a reader never has to guess which
	// clock a mail shows. Storage and logs stay UTC.
	Timezone string `json:"timezone,omitempty"`
}

// PublicURL joins the configured public domain, the base path and a
// root-relative path into the absolute link outbound messages carry (deep
// links, password-reset links). Empty when no domain is configured.
func PublicURL(app AppInfo, path string) string {
	domain := strings.TrimSpace(app.Domain)
	if domain == "" {
		return ""
	}
	scheme := "https://"
	if i := strings.Index(domain, "://"); i >= 0 {
		scheme = domain[:i+3]
		domain = domain[i+3:]
	}
	domain = strings.TrimSuffix(domain, "/")
	if domain == "" {
		return ""
	}
	base := strings.TrimSuffix(strings.TrimSpace(app.BasePath), "/")
	if base != "" && !strings.HasPrefix(base, "/") {
		base = "/" + base
	}
	return scheme + domain + base + path
}

// DisplayZone resolves the station's display zone from the application
// metadata carried by a request: the IANA name when set, UTC otherwise.
// Notification bodies render their timestamps with it and NAME it, so a
// reader never mistakes a UTC time for a local one; storage and the log
// stream stay UTC either way.
func DisplayZone(app AppInfo) (*time.Location, string) {
	name := strings.TrimSpace(app.Timezone)
	if name != "" {
		if loc, err := time.LoadLocation(name); err == nil {
			return loc, loc.String()
		}
	}
	return time.UTC, "UTC"
}

// ActionRequest is the minimal execution request handed to one action.
// It is also the durable delivery payload: the routing engine persists
// it (JSON) inside the delivery job, so a worker can execute it after a
// restart without the in-memory queue.
type ActionRequest struct {
	// ID is a request identifier (e.g. the delivery job identity).
	ID string `json:"id"`
	// CreatedAt is when the request was created.
	CreatedAt time.Time `json:"created_at"`
	// Event is the canonical dispatch event that triggered the action.
	Event dispatch.Event `json:"event"`
	// Bcc carries the matched group's member addresses (e.g. emails). It
	// is populated by the rule engine when the matched group has members
	// with contact data; actions treat it as read-only.
	Bcc []string `json:"bcc"`
	// APRSCallsigns carries the matched group's members' registered APRS
	// callsigns (with -SSID). It is populated by the rule engine and is
	// used by APRS-capable actions to address outbound messages.
	APRSCallsigns []string `json:"aprs_callsigns"`
	// DiscordHandles carries the matched group's members' registered
	// Discord handles (their account contact field). It is populated by
	// the rule engine and used by Discord-capable actions to address
	// outbound messages.
	DiscordHandles []string `json:"discord_handles"`
	// MeshNodeIDs carries the matched group's members' registered
	// Meshtastic node IDs (8 hex). It is populated by the rule engine
	// and used by Meshtastic-capable actions to address direct messages.
	MeshNodeIDs []string `json:"mesh_node_ids"`
	// Phones carries the matched group's members' registered phone
	// numbers (as stored). It is populated by the rule engine and used
	// by SMS-capable actions to address outbound messages.
	Phones []string `json:"phones"`
	// Lang is the system/default notification language for broadcast
	// channels (APRS messages, Meshtastic group-channel posts) and the
	// fallback for recipients without a personal language. Empty means
	// the i18n default (English). Populated by the rule engine.
	Lang string `json:"lang"`
	// BccLangs parallels Bcc: the preferred notification language of
	// each member address ("" = Lang).
	BccLangs []string `json:"bcc_langs,omitempty"`
	// MeshNodeLangs parallels MeshNodeIDs: the preferred notification
	// language of each member's node ("" = Lang).
	MeshNodeLangs []string `json:"mesh_node_langs,omitempty"`
	// PhoneLangs parallels Phones: the preferred notification language
	// of each member's phone ("" = Lang).
	PhoneLangs []string `json:"phone_langs,omitempty"`
	// App identifies the running application (version, domain, repo);
	// populated by the rule engine.
	App AppInfo `json:"app"`
	// DoneRecipients lists the addresses an EARLIER attempt of this job
	// already delivered to. An action that fans out per recipient skips
	// them, so a retry narrowed by the worker covers only what is left
	// (reported P2: a retried SMTP batch started from the beginning of
	// the list and re-sent the mails that had already gone out). The
	// field travels with the durable job payload.
	DoneRecipients []string `json:"done_recipients,omitempty"`
	// UnconfirmedRecipients lists the addresses an EARLIER attempt HANDED
	// TO THE TRANSPORT without getting a confirmation (the modem took the
	// SMS and stayed silent). They travel in the durable payload because
	// the state outlives the attempt that produced it: a retry must not
	// send them again, and the job keeps reporting the weaker stage while
	// the list is not empty (reported P2).
	UnconfirmedRecipients []string `json:"unconfirmed_recipients,omitempty"`

	// JobGroupID and JobDedupKey carry the concrete delivery-job
	// identity the request was claimed for. The worker stamps them on
	// the durable path only and they are never persisted (json:"-"): the
	// async transmission callback uses them to scope its failure marker
	// and re-arm to THIS job, not the whole action+version.
	JobGroupID  int64  `json:"-"`
	JobDedupKey string `json:"-"`
}

// PartialDelivery is the error an action returns when it delivered to
// SOME of its recipients and then failed: the addresses that went out ride
// along with THAT attempt, so the worker can narrow the retry to the work
// still pending (ActionRequest.DoneRecipients). Progress travels with the
// result on purpose — an action that kept it in its own state would have
// to guess which request the next attempt belongs to, and two versions of
// the same alarm share their request identity (reported P1).
type PartialDelivery interface {
	error
	// Delivered lists the addresses THIS attempt delivered to.
	Delivered() []string
}

// PartialUnconfirmed is the optional extension of PartialDelivery for an
// action that can hand a transmission to the transport without a
// confirmation (the modem took the SMS body and never answered): the
// addresses that happened to are reported separately, so the worker keeps
// them in the durable payload and the job never loses the fact that they
// were never confirmed (reported P2).
type PartialUnconfirmed interface {
	// Unconfirmed lists the addresses THIS attempt handed over without
	// confirmation.
	Unconfirmed() []string
}

// DeliveryStage reports how far one execution got down the transport.
type DeliveryStage int

const (
	// StageAccepted means the transport accepted the transmission (the
	// device/relay queued or sent it). It is the default stage of a
	// successful Execute and the strongest one most channels can prove.
	StageAccepted DeliveryStage = iota

	// StageConfirmed means recipient-level confirmation was observed.
	// Only channels whose protocol offers confirmations can report it.
	StageConfirmed

	// StageUnconfirmed means the transport was handed the transmission —
	// the modem took the SMS body — but did not confirm it inside the
	// caller's budget. It is neither a proven delivery nor a failure
	// before transmission: the message may well be on its way, so the
	// worker settles it as "unconfirmed" (terminal: NEVER resent
	// automatically) and the operator verifies it (reported P2).
	StageUnconfirmed
)

// RequestActionID derives the configured action instance id from a
// routed request: the routing engine stamps the request ID as
// "<event key>/<action id>". Non-routed callers (tests, the in-memory
// fallback) may use any ID — an unknown shape yields "".
func RequestActionID(req ActionRequest) string {
	if i := strings.LastIndex(req.ID, "/"); i > 0 {
		return req.ID[i+1:]
	}
	return ""
}

// Plugin is the minimal contract every action implements.
type Plugin interface {
	// Name returns the configured instance ID.
	Name() string
	// Execute runs one action invocation. It MUST respect ctx: a normal
	// plugin returns promptly when ctx is cancelled. A nil return counts
	// as StageAccepted.
	Execute(ctx context.Context, request ActionRequest) error
	// Close releases plugin-owned resources (files, connections). It MUST
	// respect ctx. It is called exactly once, even if Execute never ran.
	Close(ctx context.Context) error
}

// SharedDestination is an OPTIONAL plugin capability: the action delivers to
// ONE place shared by every recipient (a Discord channel post, a webhook)
// instead of to a per-recipient list (mail, SMS, APRS, Meshtastic).
//
// The routing engine collapses several matching groups into ONE delivery for
// such an action, with the union of their recipients. Without it the same
// alert is posted once per group — two groups following the same sources post
// the same message twice on the same channel, which is the reported failure
// (and it cannot be told apart in a channel, because a webhook posts under one
// identity).
type SharedDestination interface {
	// SharedDestination reports whether the action posts to one shared
	// place instead of a per-group recipient list.
	SharedDestination() bool
}

// SharedDestinationReporter is the read side the routing engine uses on an
// ActionSubmitter (the action manager): it reports the capability above per
// configured action. A submitter that does not implement it simply never
// merges deliveries.
type SharedDestinationReporter interface {
	// SharedDestination reports whether the configured action with this
	// ID is a shared destination. Unknown and disabled instances report
	// false: the routing engine must keep today's behaviour when it cannot
	// tell.
	SharedDestination(actionID string) bool
}

// ConfirmingPlugin is an optional extension for actions whose transport
// can prove recipient-level delivery synchronously. The worker prefers
// it over Execute and persists the reported stage.
type ConfirmingPlugin interface {
	// ExecuteStage runs one action invocation and reports how far the
	// transmission got down the transport (StageAccepted by default,
	// StageConfirmed when recipient-level confirmation was observed).
	ExecuteStage(ctx context.Context, request ActionRequest) (DeliveryStage, error)
}

// MarkInternet classifies an action type as internet-backed: the
// offline-mode switch makes its worker hold queued requests (nothing is
// executed, nothing is lost) until the station goes online again.
func (r *Registry) MarkInternet(name string) {
	r.internet[name] = true
}

// Internet reports whether the action type was classified as
// internet-backed.
func (r *Registry) Internet(name string) bool {
	return r.internet[name]
}

// Factory builds one action instance from its raw YAML configuration node.
type Factory func(node *yaml.Node) (Plugin, error)

// Registry maps action type names to factories.
type Registry struct {
	factories map[string]Factory
	internet  map[string]bool
}

// NewRegistry returns an empty action registry.
func NewRegistry() *Registry {
	return &Registry{factories: make(map[string]Factory), internet: make(map[string]bool)}
}

// Register adds a factory for an action type. Duplicate types are rejected.
func (r *Registry) Register(typ string, f Factory) error {
	if typ == "" {
		return fmt.Errorf("action type must not be empty")
	}
	if _, exists := r.factories[typ]; exists {
		return fmt.Errorf("duplicate action type %q registration", typ)
	}
	r.factories[typ] = f
	return nil
}

// Known reports whether the type is registered.
func (r *Registry) Known(typ string) bool {
	_, ok := r.factories[typ]
	return ok
}

// Create builds an action instance via the factory registered for typ.
func (r *Registry) Create(typ string, node *yaml.Node) (Plugin, error) {
	f, ok := r.factories[typ]
	if !ok {
		return nil, fmt.Errorf("action type %q is not registered", typ)
	}
	return f(node)
}
