// Package config loads and validates the WarnFlux YAML configuration.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/szporwolik/WarnFlux/internal/i18n"
	"github.com/szporwolik/WarnFlux/internal/mqttpolicy"
	"github.com/szporwolik/WarnFlux/internal/schedule"
	"net"
)

const (
	// DefaultConfigPath is used when no --config flag is provided.
	DefaultConfigPath = "config.yaml"

	defaultLogLevel = "info"
	defaultTimezone = "Europe/Warsaw"
	// defaultPinUserNodesInterval is how often the radio's favorites are
	// reconciled with the user directory.
	defaultPinUserNodesInterval = 6 * time.Hour
	defaultExpirationInterval   = time.Minute
	defaultChangeRetention      = 24 * time.Hour
	defaultEventRetention       = 30 * 24 * time.Hour
	// Bounds the action-fire dedup ledger; negative disables pruning.
	defaultNotificationRetention = 30 * 24 * time.Hour
	defaultStorageDriver         = "sqlite"
	// An empty default means "not provided"; the application resolves a
	// dev/debug location next to the executable at startup, with a
	// warning, instead of failing.
	defaultStoragePath      = ""
	defaultLogFile          = ""
	defaultLogMaxSizeMB     = 10
	defaultLogMaxBackups    = 5
	defaultRestart          = true
	defaultShutdownTimeout  = 10 * time.Second
	defaultOutputTimeout    = 10 * time.Second
	defaultFailureThreshold = 5

	defaultDispatchQueueSize = 1024

	defaultInboxWriteTimeout = 2 * time.Second
	defaultInboxRetention    = 24 * time.Hour
	defaultStorageMinFreeMB  = 100

	defaultReceiverConnectTimeout = 10 * time.Second
	defaultReceiverKeepAlive      = 30 * time.Second
	defaultWFPrefix               = "warnflux" // WarnFlux MQTT protocol namespace
	defaultSubscriptionQoS        = 1

	defaultWebListen = ":8080"
	defaultWebTitle  = "WarnFlux"

	defaultActionQueueSize       = 128
	defaultActionCallTimeout     = 10 * time.Second
	defaultActionShutdownTimeout = 10 * time.Second

	// Bounds against absurd runtime values.
	maxPluginQueueSize   = 100_000
	maxRuntimeTimeout    = 24 * time.Hour
	maxMQTTClientIDBytes = 256
	maxTopicPrefixBytes  = 256
	maxSubTopicBytes     = 1024
)

// Plugin instance IDs are durable identities (output cursors are keyed by
// output ID), so they use one canonical lowercase slug format. Only outer
// whitespace is trimmed by the loader; uppercase is rejected rather than
// silently lowercased, because IDs are persisted.
var pluginIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// validLogLevels are the accepted values for app.log_level.
var validLogLevels = []string{"debug", "info", "warn", "error"}

// validAPRSCallsign is the accepted APRS callsign shape (1-6 alphanumeric
// characters plus an optional -SSID).
var validAPRSCallsign = regexp.MustCompile(`^[A-Z0-9]{1,6}(-[0-9]{1,2})?$`)

// validGridSquare accepts 2-, 4-, 6- and 8-character Maidenhead locators.
var validGridSquare = regexp.MustCompile(`^[A-Ra-r]{2}[0-9]{2}(?:[A-Xa-x]{2}(?:[0-9]{2})?)?$`)

// Config is the fully defaulted, validated application configuration.
type Config struct {
	App      App
	Storage  Storage
	Sources  []Source
	Outputs  []Output
	Dispatch Dispatch
	// MQTTPublish is the publish mask: which document families WarnFlux
	// publishes to the MQTT broker (startup state; the admin Config page
	// toggles the same mask at runtime). Disabling noisy categories cuts
	// broker traffic and CPU.
	MQTTPublish MQTTPublish
	Web         Web
	Actions     []Action
	IngestHTTP  []IngestHTTP
	APRS        APRSConfig
	// Meshtastic holds the Companion serial link settings (top-level
	// "meshtastic:"). The Heltec node plugs in over USB.
	Meshtastic MeshtasticConfig
	// GSM holds the optional cellular modem integration (top-level
	// "gsm:"): SMS receive/send through a serial AT modem (e.g. a
	// Huawei E173 USB stick).
	GSM GSMConfig
	// Geo extends the bundled TERYT table with installation-specific
	// territorial units (any region of the country).
	Geo Geo
	// AdminDigest is the daily system-status mail: what the station did in
	// the last 24 hours and which services are healthy.
	AdminDigest AdminDigest
	// TimeSync keeps the station clock good without the internet: NTP while
	// the network answers, the GPS receiver when it does not, and the station
	// itself as the LAN's SNTP server while off-grid. It runs in a separate
	// process (`warnflux -time-sync`) because stepping the clock needs
	// CAP_SYS_TIME, which the panel and the radio links must not have.
	TimeSync TimeSync
}

// Defaults of the time_sync section (the discipline process may also be run
// with these values when the operator leaves the section out).
const (
	TimeSyncDefaultInterval      = 6 * time.Hour
	TimeSyncDefaultGPSBaud       = 9600
	TimeSyncDefaultStepThreshold = 250 * time.Millisecond
	TimeSyncDefaultListen        = ":123"
	TimeSyncDefaultStatusFile    = "/data/time-sync.json"
)

// TimeSync configures the clock discipline process.
type TimeSync struct {
	Enabled bool `yaml:"enabled"`
	// NTPServers are asked while the network answers.
	NTPServers []string `yaml:"ntp_servers"`
	// Interval between two discipline passes (hours: the clock drifts
	// slowly, so touching it more often buys nothing).
	Interval time.Duration `yaml:"interval"`
	// GPSDevice is the serial port of the receiver; empty = no GPS.
	GPSDevice string `yaml:"gps_device"`
	GPSBaud   int    `yaml:"gps_baud"`
	// StepThreshold is the smallest offset worth a step.
	StepThreshold time.Duration `yaml:"step_threshold"`
	// Serve runs the SNTP server for the LAN (the station is the only time
	// source while off-grid).
	Serve       bool   `yaml:"serve"`
	ServeListen string `yaml:"serve_listen"`
	// StatusFile is rewritten after every pass for the panel and the log.
	StatusFile string `yaml:"status_file"`
}

// AdminDigest configures the once-a-day status mail to the operator.
type AdminDigest struct {
	Enabled bool
	// At is the station-local clock time the mail goes out ("06:00").
	At string
	// To lists explicit recipients. Empty means every administrator account
	// that carries an e-mail address.
	To []string
}

// GeoArea is one territorial unit added through the configuration.
type GeoArea struct {
	Code    string   `yaml:"code"`
	Type    string   `yaml:"type"`
	Slug    string   `yaml:"slug"`
	Name    string   `yaml:"name"`
	Parents []string `yaml:"parents"`
}

// Geo is the optional top-level geo block.
type Geo struct {
	Areas []GeoArea `yaml:"areas"`
}

// App holds general application settings.
type App struct {
	LogLevel string
	// Timezone is the IANA zone name ("Europe/Warsaw") used for every
	// human-facing timestamp: the panels, the public pages and the
	// notification bodies, which always NAME it. Storage (epoch
	// milliseconds) and the log stream stay UTC. Empty = the host zone
	// (TZ, then /etc/timezone, then /etc/localtime), which the first
	// start pins into this file so the choice survives a host move.
	Timezone           string
	ExpirationInterval time.Duration
	// ChangeRetention is how long acknowledged journal records are kept
	// before cleanup deletes them.
	ChangeRetention time.Duration
	// EventRetention is how long cancelled/expired current-state records
	// are kept in the events table before cleanup deletes them. Active
	// events are never cleaned up.
	EventRetention time.Duration
	// NotificationRetention is how long action-fire ledger rows are kept
	// before they are pruned. It bounds the deduplication window: once a
	// row expires, a replayed event may fire again. Negative disables
	// pruning entirely.
	NotificationRetention time.Duration

	// LogFile is the optional rotating log file. Empty means stdout only.
	LogFile string
	// LogMaxSizeMB is the rotation threshold in megabytes.
	LogMaxSizeMB int
	// LogMaxBackups is how many rotated files are retained. It must be at
	// least 1: the rotation library deletes nothing when the count is 0
	// and no age limit is set, so zero would keep the log history forever
	// (the configuration validation rejects it).
	LogMaxBackups int
}

// MeshtasticConfig holds the Meshtastic Companion serial link settings
// (top-level "meshtastic:").
type MeshtasticConfig struct {
	// Enabled switches the mesh integration on; a disabled mesh leaves
	// the source plugin and the meshtastic action inert.
	Enabled bool
	// Device is the serial device path (e.g. /dev/ttyACM0). A
	// comma-separated list is accepted: the hub tries the paths in
	// order, so a node that re-enumerates between ports after a USB
	// reset is found without a config edit.
	Device string
	// Baud is the serial speed (default 115200).
	Baud int
	// Transport selects the node link: "serial" (USB CDC, the default)
	// or "tcp" (the node's WiFi API on Host).
	Transport string
	// Host is the TCP endpoint for transport "tcp": a host, an IP or a
	// host:port pair (the default port 4403 is appended when missing).
	Host string
	// RouteMessages re-publishes direct messages from directory-known
	// senders as canonical /events documents (the alarm pipeline).
	RouteMessages bool
	// NodeTTL bounds how long an unheard neighbour stays in the node
	// list.
	NodeTTL time.Duration
	// EmcomChannel is the device channel index (1-7) for the periodic
	// presence beacon; 0 disables the beacon. The default PRIMARY
	// channel is never used for broadcasts.
	EmcomChannel int
	// WatchChannel is the device channel index (1-7) whose received
	// traffic gets a dedicated read-only tab in the message history.
	// It never triggers any transmission — it exists so a secondary
	// install can WATCH the production channel without beaconing on
	// it. 0 = no extra tab.
	WatchChannel int
	// EmcomAt is the daily clock time ("06:00", the station's local time)
	// the presence beacon is anchored to. Empty together with a zero
	// EmcomInterval: the default anchor ("06:00").
	EmcomAt string
	// EmcomInterval is the beacon SPACING: when set (1m..720h) the beacon
	// fires every interval from the start instead of once a day; 0 with an
	// empty EmcomAt disables the beacon.
	EmcomInterval time.Duration
	// EmcomHazardsInterval is the spacing of the periodic active-hazard
	// status line on the emcom channel (default 1 hour); 0 disables the
	// line (the presence beacon stays on).
	EmcomHazardsInterval time.Duration
	// ChannelAlerts gates hazard broadcasts on the group channel
	// (startup state; the admin Config page toggles the same switch at
	// runtime). Default ON.
	ChannelAlerts bool
	// DMAlerts gates hazard direct messages to users' registered node
	// IDs. Default ON.
	DMAlerts bool
	// StationAlerts gates APRS station range announcements on the group
	// channel. Useful but noisy — default OFF.
	StationAlerts bool
	// PinUserNodes marks the node IDs registered in the user directory as
	// FAVORITES on the radio. The firmware never evicts a favorite from its
	// node database, so the public key a direct message needs survives an
	// unheard night, a full node table and even a node-db reset — without it
	// the DM fails with "recipient has not announced its public key".
	// Default ON.
	PinUserNodes bool
	// PinUserNodesInterval is how often the pin pass re-runs: it catches a
	// node registered since the last pass. The station keeps the list of its
	// own stars and re-sets those the device no longer reports (a node-db
	// reset, a replacement radio) at every session, so this interval only
	// paces the tidy-up of the directory. Default 6h; 1m..24h.
	PinUserNodesInterval time.Duration
	// TrafficMirror forwards the club channel's traffic to a Discord
	// webhook: every message sent or received there is posted, in both
	// directions, so members without a radio still follow the mesh.
	TrafficMirror TrafficMirrorConfig
	// TrafficMirrors carries the ADDITIONAL mirrors from the
	// "traffic_mirrors" list, one per channel (the primary channel
	// included). Resolved and validated like TrafficMirror, except that a
	// list entry's channel 0 means the PRIMARY channel — a list entry
	// names the channel it watches, it does not inherit the announcement
	// channel the single block defaults to.
	TrafficMirrors []TrafficMirrorConfig
}

// TrafficMirrorConfig is the meshtastic "traffic_mirror" block.
type TrafficMirrorConfig struct {
	// WebhookURL is the Discord webhook endpoint. Empty disables the mirror.
	WebhookURL string
	// Username overrides the webhook's display name.
	Username string
	// Channel is the device channel index to mirror; 0 (the default) means
	// the announcement channel (emcom_channel).
	Channel int
	// IncludeSystem also mirrors what the station itself sends on the
	// channel: alarms, the EMCOM handling, the presence beacon and the hazard
	// status line. Default true.
	IncludeSystem bool
}

// APRSConfig holds the shared APRS hub settings (top-level "aprs:"). The
// hub is the merge point for every APRS backend (aprs-inet now, aprs-radio
// later): one retained station-state document per nearby station, shared
// rx/tx messaging.
type APRSConfig struct {
	// Enabled switches the hub on; APRS plugins require it.
	Enabled bool
	// Callsign is our identity (with optional SSID).
	Callsign string
	// Icon is the 1- or 2-character APRS symbol of our own station.
	Icon string
	// GridSquare is our position as a Maidenhead locator.
	GridSquare string
	// Latitude/Longitude optionally pin our exact position (e.g. the
	// antenna's real coordinates). When set, they override the center of
	// GridSquare for the APRS-IS filter, distance math and the home-map
	// locator. When unset, the hub learns the position from our own
	// position packets (the Direwolf beacon) and falls back to the
	// gridsquare center until one is heard.
	Latitude  *float64
	Longitude *float64
	// RadiusKM is the "nearby" radius around our position.
	RadiusKM float64
	// AreaLatitude/AreaLongitude optionally pin the OPERATIONAL AREA
	// center (the territory we serve) independently of the antenna
	// position. When set, the home-map range circle, the geo-scoped
	// sources (gddkia, gios, adsb) and the compose map picker center on
	// this point; empty = the station position. Must be set together.
	AreaLatitude  *float64
	AreaLongitude *float64
	// AreaRadiusKM is the operational-area radius; 0 = RadiusKM.
	AreaRadiusKM float64
	// StationTTL is how long a station stays in the retained MQTT state
	// after its last packet.
	StationTTL time.Duration
	// BulletinTTL is how long a heard APRS bulletin stays in the
	// retained MQTT state (aprs/bulletins/*); default 24h, max 24h.
	BulletinTTL time.Duration
	// ExcludeInfrastructure drops APRS objects, digipeaters, gateways and
	// similar infrastructure from the station state, so the neighbourhood
	// map shows actual ham stations only.
	ExcludeInfrastructure bool
	// Name is the optional display name of our own APRS station (e.g.
	// the installation display name); it rides along in routed APRS messages.
	Name string
	// RouteMessages is legacy: radio message handling now mirrors the
	// Meshtastic hub — plain messages answer with the installation
	// banner, commands run for allow-listed senders and alarms fire
	// only from explicit commands. Kept for configuration
	// compatibility.
	RouteMessages bool
}

// Source is one configured source plugin instance.
type Source struct {
	ID      string
	Type    string
	Enabled bool
	Runtime SourceRuntime
	// Config is the raw plugin-specific configuration; the plugin decodes
	// it into its own typed struct.
	Config *yaml.Node
}

// SourceRuntime holds common supervision options for a source instance.
// There is intentionally no "startup timeout": no readiness contract
// exists, and a fake one would mislead operators.
type SourceRuntime struct {
	Restart         bool
	ShutdownTimeout time.Duration
}

// Output is one configured output plugin instance.
type Output struct {
	ID      string
	Type    string
	Enabled bool
	Runtime OutputRuntime
	// Config is the raw plugin-specific configuration; the plugin decodes
	// it into its own typed struct.
	Config *yaml.Node
}

// OutputRuntime holds common supervision options for an output instance.
type OutputRuntime struct {
	Timeout          time.Duration
	FailureThreshold int
}

// Storage holds persistence settings. Path may be left empty in the
// configuration: the application then resolves a dev/debug location next
// to the executable (with a warning) instead of failing startup.
type Storage struct {
	Driver string
	Path   string
	// MinFreeMB is the low-disk alarm threshold in megabytes: below it
	// the health page turns red, a metric reports the free space and the
	// dispatch inbox retention shortens. 0 disables the alarm and the
	// aggressive retention policy.
	MinFreeMB int64
}

// IngestHTTP is one configured public HTTP ingest endpoint: an API-key
// protected POST handler that accepts hazard messages (the MQTT /events
// wire format or a simplified builder form) and publishes them to the
// configured MQTT broker, where the regular receiver/routing flow picks
// them up like any other upstream message. Every instance ID doubles as
// the event source slug stamped on builder-mode events.
//
// Broker, Username, Password, PasswordFile and TopicPrefix are OPTIONAL:
// when left empty they are inherited at startup from the primary MQTT
// output (the first enabled outputs[].type=mqtt), so all plugins push to
// one main broker by default. ClientID defaults to warnflux-ingest-<id>.
type IngestHTTP struct {
	ID         string
	Enabled    bool
	APIKey     string
	APIKeyFile string
	// PreviousKey is the outgoing key during rotation: both keys are
	// accepted until the previous one is removed from the configuration.
	PreviousKey     string
	PreviousKeyFile string
	// AllowedCIDRs optionally restricts the endpoint to specific source
	// networks (CIDR or single IP). Empty = open to any address.
	AllowedCIDRs []string
	// RateLimitPerMinute bounds accepted requests per endpoint; 0 falls
	// back to the default, a negative value disables the limit.
	RateLimitPerMinute int
	Broker             string
	ClientID           string
	Username           string
	Password           string
	PasswordFile       string
	TopicPrefix        string
}

// Dispatch holds the canonical dispatch ingress and the MQTT receiver
// subsystem configuration. Receivers are INPUT clients: they consume MQTT
// frames for dispatch. They are deliberately independent from
// outputs[].type=mqtt (the Router publisher).
type Dispatch struct {
	// QueueSize is the bounded canonical dispatch intake queue capacity.
	QueueSize int
	// InboxWriteTimeout bounds one durable inbox write inside Enqueue:
	// a database that stalls longer degrades the event to emergency
	// (RAM-only, auditable) acceptance instead of blocking the receiver.
	InboxWriteTimeout time.Duration
	// InboxRetention bounds how long an unevaluated inbox row may wait
	// before maintenance prunes it (0 disables pruning). Below the
	// storage.min_free_mb alarm threshold the cutoff shortens.
	InboxRetention time.Duration
	// Receivers are the independent MQTT receiver connections.
	Receivers []Receiver
}

// MQTTPublish is the station's publish mask: which document families
// WarnFlux publishes to the MQTT broker. Every publisher consults the
// runtime copy before each publish (the admin Config page toggles it
// live); this section is the startup state. Disabling noisy categories
// cuts broker traffic and CPU.
type MQTTPublish struct {
	Events             bool
	Active             bool
	Info               bool
	Status             bool
	APRSStations       bool
	APRSBulletins      bool
	APRSPackets        bool
	APRSMessages       bool
	MeshtasticStations bool
	MeshtasticMessages bool
	GSMMessages        bool
}

// Mask converts the section into the runtime publish mask.
func (p MQTTPublish) Mask() uint32 {
	var m uint32
	if p.Events {
		m |= uint32(mqttpolicy.CatEvents)
	}
	if p.Active {
		m |= uint32(mqttpolicy.CatActive)
	}
	if p.Info {
		m |= uint32(mqttpolicy.CatInfo)
	}
	if p.Status {
		m |= uint32(mqttpolicy.CatStatus)
	}
	if p.APRSStations {
		m |= uint32(mqttpolicy.CatAPRSStations)
	}
	if p.APRSBulletins {
		m |= uint32(mqttpolicy.CatAPRSBulletins)
	}
	if p.APRSPackets {
		m |= uint32(mqttpolicy.CatAPRSPackets)
	}
	if p.APRSMessages {
		m |= uint32(mqttpolicy.CatAPRSMessages)
	}
	if p.MeshtasticStations {
		m |= uint32(mqttpolicy.CatMeshtasticStations)
	}
	if p.MeshtasticMessages {
		m |= uint32(mqttpolicy.CatMeshtasticMessages)
	}
	if p.GSMMessages {
		m |= uint32(mqttpolicy.CatGSMMessages)
	}
	return m
}

// Receiver is one independent MQTT receiver connection.
type Receiver struct {
	ID           string
	Enabled      bool
	Broker       string
	ClientID     string
	Username     string
	Password     string
	PasswordFile string

	// CleanSession selects the MQTT session mode. false (the default)
	// is a PERSISTENT session: the broker keeps the subscriptions and
	// queues QoS≥1 messages while this receiver is disconnected, so the
	// non-retained /events stream survives receiver outages (recovery
	// without a replay protocol). true restores the old amnesia mode.
	CleanSession bool

	ConnectTimeout time.Duration
	KeepAlive      time.Duration

	// WarnFlux mode subscribes the strict WarnFlux protocol topics.
	WF ReceiverWF
	// Subscriptions are additional generic MQTT topic filters.
	Subscriptions []ReceiverSubscription
}

// ReceiverWF configures the WarnFlux MQTT protocol mode of one
// receiver.
type ReceiverWF struct {
	Enabled     bool
	TopicPrefix string
}

// ReceiverSubscription is one generic MQTT topic filter with standard MQTT
// wildcard semantics.
type ReceiverSubscription struct {
	Topic string
	QoS   int
}

// Web holds the authenticated admin UI configuration.
type Web struct {
	Enabled bool
	Listen  string
	// Title is the application name: browser title and footer.
	Title string
	// Name is the human-readable system name shown next to the logo on
	// the login page and in the sidebar header. Empty falls back to the
	// title.
	Name string
	// Header1 is the primary header line shown next to the logo (sidebar)
	// and as the login title. Empty falls back to the name.
	Header1 string
	// Header2 is an optional subtitle shown under Header1 in the sidebar
	// and on the login page. Empty hides it.
	Header2 string
	// Tagline is an optional one-line motto rendered in the page footer
	// on every page. Empty hides it.
	Tagline string
	// About is an optional longer text shown on the public home page
	// above the active hazard list (system intro, scope of operation).
	// Line breaks are preserved; limited HTML (links) is allowed.
	// Empty hides it.
	About string
	// Disclaimer is an optional short notice rendered prominently above
	// the public hazard list, e.g. that the system is unofficial and does
	// not replace official alert channels. Plain text; line breaks are
	// preserved. Empty hides it.
	Disclaimer string
	// Domain is the public host (and optional port) this instance is
	// served under, e.g. "spok.example.com". Used to generate absolute
	// deep links (/message/<key>) in email and Discord notifications;
	// empty disables links. No scheme required — https is assumed when
	// absent. No path.
	Domain string
	// BasePath is the URL prefix the whole UI is served under ("" = the
	// site root, e.g. "/sosna"). It lets one host share several services
	// behind a reverse proxy: the proxy forwards the prefixed paths
	// unchanged and this instance strips the prefix itself. Every URL the
	// application emits — links, scripts, redirects, cookies and the
	// deep links in notifications — carries the prefix.
	BasePath string
	// OfflineMode is the startup state of the offline switch (an admin
	// toggles the same switch at runtime on the admin Config page). When
	// on, every internet-backed source and action is suspended and the
	// maps use the local tile tree — the station works off-grid on its
	// own resources (SQLite, local MQTT, radio).
	OfflineMode bool
	// TilesDir is the directory of a pre-generated Leaflet raster tile
	// tree ({z}/{x}/{y}.jpg) served under /tiles/ and used by the maps
	// in offline mode. Empty disables local tiles (the maps then stay on
	// the operator-configured tile directory only when online). Intended
	// for a Docker volume so each operator drops in its own tiles.
	TilesDir string
	// ForceLocalTiles forces every map onto the local tile tree even
	// while the station is online (startup state; the admin Config page
	// toggles the same switch at runtime).
	ForceLocalTiles bool
	// TilesURL switches every map to an operator-provided raster basemap:
	// one tile template ({z}/{x}/{y}) used in BOTH themes, replacing the
	// built-in OpenFreeMap/Esri providers. Meant for a single-style tile
	// set covering the station's own area (e.g. the SP9MOA MOA-EMCOM
	// tiles). Empty keeps the built-in basemap.
	TilesURL string
	// TilesMinZoom and TilesMaxZoom clamp the map zoom range to the zoom
	// levels the custom tile set covers (0 = no clamp).
	TilesMinZoom int
	TilesMaxZoom int
	// TilesBounds limits map panning to the area the custom tile set
	// covers: "south,west,north,east" in WGS84 degrees. Empty = no limit.
	TilesBounds string
	// TilesAttribution is the credit line shown under the maps for the
	// custom tiles (HTML allowed: links; operator-authored text, same
	// trust as About). Empty falls back to the tile host name.
	TilesAttribution string
	// SystemLanguage is the default language of broadcast notifications
	// (APRS messages, EMCOM group-channel Meshtastic posts): an i18n
	// language code ("en", "pl"). Empty means the i18n default. The
	// admin can switch it at runtime on the Config page.
	SystemLanguage string
	Auth           WebAuth
}

// WebAuth holds the single admin account for the web UI. Password and
// PasswordFile are mutually exclusive.
type WebAuth struct {
	Username string
	Password string
	// PasswordFile, when set, reads the admin password from a Docker
	// secret / mounted file. Mutually exclusive with password.
	PasswordFile string
	// SecureCookie marks session cookies Secure (for TLS-terminated
	// deployments).
	SecureCookie bool
	// TrustedProxies lists the reverse proxies (IPs or CIDRs) whose
	// X-Forwarded-For header may identify the client (the chain is
	// analyzed from the right, so a client-controlled prefix never
	// wins). Empty means the service is exposed directly and proxy
	// headers are ignored.
	TrustedProxies []string
}

// Action is one configured ActionPlugin instance. ActionPlugins are
// explicitly invoked by future dispatch rules; they never automatically
// receive MQTT events.
type Action struct {
	ID      string
	Type    string
	Enabled bool
	Runtime ActionRuntime
	// Config is the raw action-specific configuration; the action factory
	// decodes it into its own typed struct.
	Config *yaml.Node
}

// ActionRuntime holds common supervision options for an action instance.
type ActionRuntime struct {
	QueueSize       int
	CallTimeout     time.Duration
	ShutdownTimeout time.Duration
	// Retries is the number of extra delivery attempts after the first
	// failure (0 = no retry). The audit trail records every attempt.
	Retries int
}

// fileConfig mirrors the YAML layout.
type fileConfig struct {
	App         fileApp          `yaml:"app"`
	Storage     fileStorage      `yaml:"storage"`
	Sources     []fileSource     `yaml:"sources"`
	Outputs     []fileOutput     `yaml:"outputs"`
	Dispatch    *fileDispatch    `yaml:"dispatch"`
	MQTTPublish *fileMQTTPublish `yaml:"mqtt_publish"`
	Web         *fileWeb         `yaml:"web"`
	Actions     []fileAction     `yaml:"actions"`
	IngestHTTP  []fileIngestHTTP `yaml:"ingest_http"`
	APRS        *fileAPRS        `yaml:"aprs"`
	Meshtastic  *fileMeshtastic  `yaml:"meshtastic"`
	GSM         *fileGSM         `yaml:"gsm"`
	Geo         *fileGeo         `yaml:"geo"`
	AdminDigest *fileAdminDigest `yaml:"admin_digest"`
	TimeSync    *fileTimeSync    `yaml:"time_sync"`
}

// fileAdminDigest mirrors the admin_digest block. Enabled is a pointer so a
// present section means "on" unless it says otherwise.
type fileAdminDigest struct {
	Enabled *bool    `yaml:"enabled"`
	At      string   `yaml:"at"`
	To      []string `yaml:"to"`
}

// fileTimeSync mirrors the time_sync block. Enabled is a pointer so a present
// section means "on" unless it says otherwise.
type fileTimeSync struct {
	Enabled       *bool          `yaml:"enabled"`
	NTPServers    []string       `yaml:"ntp_servers"`
	Interval      *time.Duration `yaml:"interval"`
	GPSDevice     string         `yaml:"gps_device"`
	GPSBaud       int            `yaml:"gps_baud"`
	StepThreshold *time.Duration `yaml:"step_threshold"`
	Serve         *bool          `yaml:"serve"`
	ServeListen   string         `yaml:"serve_listen"`
	StatusFile    string         `yaml:"status_file"`
}

// fileMQTTPublish mirrors the mqtt_publish block. Pointer fields keep
// omitted keys distinguishable from explicit false (the default is
// everything enabled).
type fileMQTTPublish struct {
	Events             *bool `yaml:"events"`
	Active             *bool `yaml:"active"`
	Info               *bool `yaml:"info"`
	Status             *bool `yaml:"status"`
	APRSStations       *bool `yaml:"aprs_stations"`
	APRSBulletins      *bool `yaml:"aprs_bulletins"`
	APRSPackets        *bool `yaml:"aprs_packets"`
	APRSMessages       *bool `yaml:"aprs_messages"`
	MeshtasticStations *bool `yaml:"meshtastic_stations"`
	MeshtasticMessages *bool `yaml:"meshtastic_messages"`
	GSMMessages        *bool `yaml:"gsm_messages"`
}

// fileMeshtastic mirrors the top-level meshtastic block (pointer fields keep
// omitted values distinguishable from explicit zeroes).
type fileMeshtastic struct {
	Enabled bool   `yaml:"enabled"`
	Device  string `yaml:"device"`
	// Transport selects the node link: "serial" (USB CDC, the default)
	// or "tcp" (the node's WiFi API).
	Transport string `yaml:"transport"`
	// Host is the TCP endpoint for transport "tcp" (host, IP or
	// host:port; the default port 4403 is appended when missing).
	Host          string         `yaml:"host"`
	Baud          *int           `yaml:"baud"`
	RouteMessages bool           `yaml:"route_messages"`
	NodeTTL       *time.Duration `yaml:"node_ttl"`
	// EmcomChannel is the device channel index (1-7) for the periodic
	// presence beacon; 0 disables the beacon. The default PRIMARY
	// channel is never used for broadcasts.
	EmcomChannel int `yaml:"emcom_channel"`
	// WatchChannel is the device channel index (1-7) whose received
	// traffic gets a dedicated read-only tab in the message history
	// (no transmission involved). 0 = no extra tab.
	WatchChannel int `yaml:"watch_channel"`
	// EmcomAt anchors the presence beacon to a daily clock time ("06:00",
	// station local time). Omitted: "06:00" (or the EmcomInterval spacing
	// when one is set); "" disables the anchored beacon.
	EmcomAt *string `yaml:"emcom_at"`
	// EmcomInterval is the beacon SPACING (1m..720h) — an alternative to
	// the daily anchor, not a companion: it fires every interval from the
	// start. Omitted with an omitted EmcomAt: the default anchor "06:00".
	EmcomInterval *time.Duration `yaml:"emcom_interval"`
	// EmcomHazardsInterval is the periodic hazard status line spacing
	// (default 1h); 0 disables the line.
	EmcomHazardsInterval *time.Duration `yaml:"emcom_hazards_interval"`
	// PinUserNodes marks the node IDs registered in the user directory as
	// favorites on the radio (the firmware keeps favorites when its node
	// database is pruned or reset) and takes the star back once its owner
	// leaves the directory. Default ON; pin_user_nodes_interval (1m..24h,
	// default 6h) is how often the pass re-runs.
	PinUserNodes         *bool          `yaml:"pin_user_nodes"`
	PinUserNodesInterval *time.Duration `yaml:"pin_user_nodes_interval"`

	// ChannelAlerts / DMAlerts / StationAlerts are the runtime switches
	// on the admin Config page; pointer fields keep omitted values
	// distinguishable from explicit false (channel/dm default ON,
	// station announcements default OFF).
	ChannelAlerts *bool `yaml:"channel_alerts"`
	DMAlerts      *bool `yaml:"dm_alerts"`
	StationAlerts *bool `yaml:"station_alerts"`

	// TrafficMirror mirrors the club channel's traffic to a Discord
	// webhook (both directions).
	TrafficMirror *fileTrafficMirror `yaml:"traffic_mirror"`
	// TrafficMirrors adds more channels to the mirror: one webhook per
	// channel, the primary channel (0) included.
	TrafficMirrors []fileTrafficMirror `yaml:"traffic_mirrors"`
}

// fileTrafficMirror mirrors the meshtastic traffic_mirror block.
type fileTrafficMirror struct {
	WebhookURL string `yaml:"webhook_url"`
	Username   string `yaml:"username"`
	// Channel is the device channel index; omitted = emcom_channel.
	Channel       *int  `yaml:"channel"`
	IncludeSystem *bool `yaml:"include_system"`
}

type fileGeo struct {
	Areas []GeoArea `yaml:"areas"`
}

// GSMConfig holds the optional cellular modem integration (top-level
// "gsm:"): a serial AT modem receives and sends SMS messages.
type GSMConfig struct {
	// Enabled switches the modem session on.
	Enabled bool
	// Device is the serial device path of the modem's AT port
	// (e.g. /dev/ttyUSB0). A comma-separated list is accepted: a Huawei
	// stick's interfaces rotate their roles across a USB reset, so every
	// candidate is opened in turn and the first one that ANSWERS the AT
	// init wins (see gsm.Hub.openModemLocked).
	Device string
}

// fileGSM mirrors the top-level gsm block.
type fileGSM struct {
	Enabled bool   `yaml:"enabled"`
	Device  string `yaml:"device"`
}

type fileAPRS struct {
	Enabled               bool           `yaml:"enabled"`
	Callsign              string         `yaml:"callsign"`
	Name                  string         `yaml:"name"`
	Icon                  string         `yaml:"icon"`
	GridSquare            string         `yaml:"gridsquare"`
	Latitude              *float64       `yaml:"latitude"`
	Longitude             *float64       `yaml:"longitude"`
	RadiusKM              *float64       `yaml:"radius_km"`
	AreaLatitude          *float64       `yaml:"area_latitude"`
	AreaLongitude         *float64       `yaml:"area_longitude"`
	AreaRadiusKM          *float64       `yaml:"area_radius_km"`
	StationTTL            *time.Duration `yaml:"station_ttl"`
	BulletinTTL           *time.Duration `yaml:"bulletin_ttl"`
	ExcludeInfrastructure *bool          `yaml:"exclude_infrastructure"`
	RouteMessages         *bool          `yaml:"route_messages"`
}

type fileIngestHTTP struct {
	ID                 string   `yaml:"id"`
	Enabled            bool     `yaml:"enabled"`
	APIKey             string   `yaml:"api_key"`
	APIKeyFile         string   `yaml:"api_key_file"`
	PreviousKey        string   `yaml:"previous_key"`
	PreviousKeyFile    string   `yaml:"previous_key_file"`
	AllowedCIDRs       []string `yaml:"allowed_cidrs"`
	RateLimitPerMinute *int     `yaml:"rate_limit_per_minute"`
	Broker             string   `yaml:"broker"`
	ClientID           string   `yaml:"client_id"`
	Username           string   `yaml:"username"`
	Password           string   `yaml:"password"`
	PasswordFile       string   `yaml:"password_file"`
	TopicPrefix        string   `yaml:"topic_prefix"`
}

type fileDispatch struct {
	QueueSize         *int           `yaml:"queue_size"`
	InboxWriteTimeout *time.Duration `yaml:"inbox_write_timeout"`
	InboxRetention    *time.Duration `yaml:"inbox_retention"`
	Receivers         []fileReceiver `yaml:"mqtt_receivers"`
}

type fileReceiver struct {
	ID             string                     `yaml:"id"`
	Enabled        bool                       `yaml:"enabled"`
	Broker         string                     `yaml:"broker"`
	ClientID       string                     `yaml:"client_id"`
	Username       string                     `yaml:"username"`
	Password       string                     `yaml:"password"`
	PasswordFile   string                     `yaml:"password_file"`
	CleanSession   *bool                      `yaml:"clean_session"`
	ConnectTimeout *time.Duration             `yaml:"connect_timeout"`
	KeepAlive      *time.Duration             `yaml:"keep_alive"`
	WF             *fileReceiverWF            `yaml:"warnflux"`
	Subscriptions  []fileReceiverSubscription `yaml:"subscriptions"`
}

type fileReceiverWF struct {
	Enabled     *bool  `yaml:"enabled"`
	TopicPrefix string `yaml:"topic_prefix"`
}

type fileReceiverSubscription struct {
	Topic string `yaml:"topic"`
	QoS   *int   `yaml:"qos"`
}

type fileWeb struct {
	Enabled          bool         `yaml:"enabled"`
	Listen           string       `yaml:"listen"`
	Title            string       `yaml:"title"`
	Name             string       `yaml:"name"`
	Header1          string       `yaml:"header1"`
	Header2          string       `yaml:"header2"`
	Tagline          string       `yaml:"tagline"`
	About            string       `yaml:"about"`
	Disclaimer       string       `yaml:"disclaimer"`
	Domain           string       `yaml:"domain"`
	BasePath         string       `yaml:"base_path"`
	OfflineMode      bool         `yaml:"offline_mode"`
	TilesDir         string       `yaml:"tiles_dir"`
	ForceLocalTiles  bool         `yaml:"force_local_tiles"`
	TilesURL         string       `yaml:"tiles_url"`
	TilesMinZoom     int          `yaml:"tiles_min_zoom"`
	TilesMaxZoom     int          `yaml:"tiles_max_zoom"`
	TilesBounds      string       `yaml:"tiles_bounds"`
	TilesAttribution string       `yaml:"tiles_attribution"`
	SystemLanguage   string       `yaml:"system_language"`
	Auth             *fileWebAuth `yaml:"auth"`
}

type fileWebAuth struct {
	Username       string   `yaml:"username"`
	Password       string   `yaml:"password"`
	PasswordFile   string   `yaml:"password_file"`
	SecureCookie   bool     `yaml:"secure_cookie"`
	TrustedProxies []string `yaml:"trusted_proxies"`
}

type fileAction struct {
	ID      string             `yaml:"id"`
	Type    string             `yaml:"type"`
	Enabled bool               `yaml:"enabled"`
	Runtime *fileActionRuntime `yaml:"runtime"`
	Config  *rawPluginConfig   `yaml:"config"`
}

type fileActionRuntime struct {
	QueueSize       *int           `yaml:"queue_size"`
	CallTimeout     *time.Duration `yaml:"call_timeout"`
	ShutdownTimeout *time.Duration `yaml:"shutdown_timeout"`
	Retries         *int           `yaml:"retries"`
}

type fileApp struct {
	LogLevel              string         `yaml:"log_level"`
	Timezone              string         `yaml:"timezone"`
	ExpirationInterval    *time.Duration `yaml:"expiration_interval"`
	ChangeRetention       *time.Duration `yaml:"change_retention"`
	EventRetention        *time.Duration `yaml:"event_retention"`
	NotificationRetention *time.Duration `yaml:"notification_retention"`
	LogFile               string         `yaml:"log_file"`
	LogMaxSizeMB          *int           `yaml:"log_max_size_mb"`
	LogMaxBackups         *int           `yaml:"log_max_backups"`
}

type fileStorage struct {
	Driver    string `yaml:"driver"`
	Path      string `yaml:"path"`
	MinFreeMB *int64 `yaml:"min_free_mb"`
}

type fileSource struct {
	ID      string             `yaml:"id"`
	Type    string             `yaml:"type"`
	Enabled bool               `yaml:"enabled"`
	Runtime *fileSourceRuntime `yaml:"runtime"`
	Config  *rawPluginConfig   `yaml:"config"`
}

type fileSourceRuntime struct {
	Restart         *bool          `yaml:"restart"`
	ShutdownTimeout *time.Duration `yaml:"shutdown_timeout"`
}

type fileOutput struct {
	ID      string             `yaml:"id"`
	Type    string             `yaml:"type"`
	Enabled bool               `yaml:"enabled"`
	Runtime *fileOutputRuntime `yaml:"runtime"`
	Config  *rawPluginConfig   `yaml:"config"`
}

type fileOutputRuntime struct {
	Timeout          *time.Duration `yaml:"timeout"`
	FailureThreshold *int           `yaml:"failure_threshold"`
}

// rawPluginConfig captures the plugin-specific configuration subtree as a
// YAML node without interpreting it. Strict decoding cannot validate
// arbitrary mappings against yaml.Node directly, so this small wrapper
// stores the subtree via UnmarshalYAML.
type rawPluginConfig struct {
	node yaml.Node
}

// UnmarshalYAML captures the raw configuration subtree.
func (r *rawPluginConfig) UnmarshalYAML(value *yaml.Node) error {
	r.node = *value
	return nil
}

// pluginConfigNode returns the raw node, or nil when no config was given.
func pluginConfigNode(raw *rawPluginConfig) *yaml.Node {
	if raw == nil {
		return nil
	}
	return &raw.node
}

// maxConfigFileBytes bounds the configuration file read at startup.
// The file is local-trust input (an administrator controls it), but
// os.ReadFile would otherwise accept arbitrary sizes; 1 MiB is far beyond
// any realistic WarnFlux configuration.
const maxConfigFileBytes = 1 << 20

// Load reads the YAML file at path, applies defaults and validates it.
// Additional trailing YAML documents are rejected: a configuration file
// must contain exactly one document.
func Load(path string) (*Config, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("read config file %q: %w", path, err)
	}
	if info.Size() > maxConfigFileBytes {
		return nil, fmt.Errorf("read config file %q: size %d bytes exceeds the maximum of %d bytes", path, info.Size(), maxConfigFileBytes)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config file %q: %w", path, err)
	}

	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true) // reject misspelled or unknown keys

	var file fileConfig
	if err := dec.Decode(&file); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("parse config file %q: %w", path, err)
	}

	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, fmt.Errorf("parse config file %q: multiple YAML documents are not allowed", path)
		}
		return nil, fmt.Errorf("parse config file %q: %w", path, err)
	}

	cfg := file.toConfig()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config file %q: %w", path, err)
	}
	return &cfg, nil
}

// Default returns the configuration the station uses when a key is
// absent: the same values Load fills in for a file that names nothing.
// Panels quote them as field placeholders, so an operator sees what an
// empty field means.
func Default() Config {
	var f fileConfig
	return f.toConfig()
}

// toConfig converts the decoded file representation into a Config with
// defaults applied for missing values.
func (f fileConfig) toConfig() Config {
	cfg := Config{
		App: App{
			LogLevel:              defaultLogLevel,
			Timezone:              defaultTimezone,
			ExpirationInterval:    defaultExpirationInterval,
			ChangeRetention:       defaultChangeRetention,
			EventRetention:        defaultEventRetention,
			NotificationRetention: defaultNotificationRetention,
			LogFile:               defaultLogFile,
			LogMaxSizeMB:          defaultLogMaxSizeMB,
			LogMaxBackups:         defaultLogMaxBackups,
		},
		Storage: Storage{
			Driver:    defaultStorageDriver,
			Path:      defaultStoragePath,
			MinFreeMB: defaultStorageMinFreeMB,
		},
	}

	if level := strings.TrimSpace(f.App.LogLevel); level != "" {
		cfg.App.LogLevel = strings.ToLower(level)
	}
	if tz := strings.TrimSpace(f.App.Timezone); tz != "" {
		cfg.App.Timezone = tz
	}
	if f.App.ExpirationInterval != nil {
		cfg.App.ExpirationInterval = *f.App.ExpirationInterval
	}
	if f.App.ChangeRetention != nil {
		cfg.App.ChangeRetention = *f.App.ChangeRetention
	}
	if f.App.EventRetention != nil {
		cfg.App.EventRetention = *f.App.EventRetention
	}
	// 0 means "use the default"; negative means "never prune".
	if f.App.NotificationRetention != nil && *f.App.NotificationRetention != 0 {
		cfg.App.NotificationRetention = *f.App.NotificationRetention
	}
	if file := strings.TrimSpace(f.App.LogFile); file != "" {
		cfg.App.LogFile = file
	}
	if f.App.LogMaxSizeMB != nil {
		cfg.App.LogMaxSizeMB = *f.App.LogMaxSizeMB
	}
	if f.App.LogMaxBackups != nil {
		cfg.App.LogMaxBackups = *f.App.LogMaxBackups
	}
	if driver := strings.TrimSpace(f.Storage.Driver); driver != "" {
		cfg.Storage.Driver = strings.ToLower(driver)
	}
	if path := strings.TrimSpace(f.Storage.Path); path != "" {
		cfg.Storage.Path = path
	}
	if f.Storage.MinFreeMB != nil {
		cfg.Storage.MinFreeMB = *f.Storage.MinFreeMB
	}

	cfg.Sources = make([]Source, 0, len(f.Sources))
	for _, s := range f.Sources {
		inst := Source{
			ID:      strings.TrimSpace(s.ID),
			Type:    strings.TrimSpace(s.Type),
			Enabled: s.Enabled,
			Config:  pluginConfigNode(s.Config),
			Runtime: SourceRuntime{
				Restart:         defaultRestart,
				ShutdownTimeout: defaultShutdownTimeout,
			},
		}
		if s.Runtime != nil {
			if s.Runtime.Restart != nil {
				inst.Runtime.Restart = *s.Runtime.Restart
			}
			if s.Runtime.ShutdownTimeout != nil {
				inst.Runtime.ShutdownTimeout = *s.Runtime.ShutdownTimeout
			}
		}
		cfg.Sources = append(cfg.Sources, inst)
	}

	cfg.Outputs = make([]Output, 0, len(f.Outputs))
	for _, o := range f.Outputs {
		inst := Output{
			ID:      strings.TrimSpace(o.ID),
			Type:    strings.TrimSpace(o.Type),
			Enabled: o.Enabled,
			Config:  pluginConfigNode(o.Config),
			Runtime: OutputRuntime{
				Timeout:          defaultOutputTimeout,
				FailureThreshold: defaultFailureThreshold,
			},
		}
		if o.Runtime != nil {
			if o.Runtime.Timeout != nil {
				inst.Runtime.Timeout = *o.Runtime.Timeout
			}
			if o.Runtime.FailureThreshold != nil {
				inst.Runtime.FailureThreshold = *o.Runtime.FailureThreshold
			}
		}
		cfg.Outputs = append(cfg.Outputs, inst)
	}

	cfg.Dispatch = Dispatch{
		QueueSize:         defaultDispatchQueueSize,
		InboxWriteTimeout: defaultInboxWriteTimeout,
		InboxRetention:    defaultInboxRetention,
	}
	// mqtt_publish defaults to the quiet mask: the canonical hazard
	// stream plus every retained current-state document. The noisy
	// per-packet/per-message mirrors (APRS packets and messages,
	// Meshtastic messages) are opt-in — the local dispatch pipeline
	// consumes those internally and the web history reads the store.
	cfg.MQTTPublish = MQTTPublish{
		Events:             true,
		Active:             true,
		Info:               true,
		Status:             true,
		APRSStations:       true,
		APRSBulletins:      true,
		APRSPackets:        false,
		APRSMessages:       false,
		MeshtasticStations: true,
		MeshtasticMessages: false,
		GSMMessages:        false,
	}
	if f.MQTTPublish != nil {
		if v := f.MQTTPublish.Events; v != nil {
			cfg.MQTTPublish.Events = *v
		}
		if v := f.MQTTPublish.Active; v != nil {
			cfg.MQTTPublish.Active = *v
		}
		if v := f.MQTTPublish.Info; v != nil {
			cfg.MQTTPublish.Info = *v
		}
		if v := f.MQTTPublish.Status; v != nil {
			cfg.MQTTPublish.Status = *v
		}
		if v := f.MQTTPublish.APRSStations; v != nil {
			cfg.MQTTPublish.APRSStations = *v
		}
		if v := f.MQTTPublish.APRSBulletins; v != nil {
			cfg.MQTTPublish.APRSBulletins = *v
		}
		if v := f.MQTTPublish.APRSPackets; v != nil {
			cfg.MQTTPublish.APRSPackets = *v
		}
		if v := f.MQTTPublish.APRSMessages; v != nil {
			cfg.MQTTPublish.APRSMessages = *v
		}
		if v := f.MQTTPublish.MeshtasticStations; v != nil {
			cfg.MQTTPublish.MeshtasticStations = *v
		}
		if v := f.MQTTPublish.MeshtasticMessages; v != nil {
			cfg.MQTTPublish.MeshtasticMessages = *v
		}
		if v := f.MQTTPublish.GSMMessages; v != nil {
			cfg.MQTTPublish.GSMMessages = *v
		}
	}
	if f.Dispatch != nil {
		if f.Dispatch.QueueSize != nil {
			cfg.Dispatch.QueueSize = *f.Dispatch.QueueSize
		}
		if f.Dispatch.InboxWriteTimeout != nil {
			cfg.Dispatch.InboxWriteTimeout = *f.Dispatch.InboxWriteTimeout
		}
		if f.Dispatch.InboxRetention != nil {
			cfg.Dispatch.InboxRetention = *f.Dispatch.InboxRetention
		}
		for _, r := range f.Dispatch.Receivers {
			inst := Receiver{
				ID:             strings.TrimSpace(r.ID),
				Enabled:        r.Enabled,
				Broker:         strings.TrimSpace(r.Broker),
				ClientID:       strings.TrimSpace(r.ClientID),
				Username:       strings.TrimSpace(r.Username),
				Password:       r.Password,
				PasswordFile:   strings.TrimSpace(r.PasswordFile),
				CleanSession:   false, // persistent by default: /events recovery
				ConnectTimeout: defaultReceiverConnectTimeout,
				KeepAlive:      defaultReceiverKeepAlive,
			}
			if r.CleanSession != nil {
				inst.CleanSession = *r.CleanSession
			}
			if r.ConnectTimeout != nil {
				inst.ConnectTimeout = *r.ConnectTimeout
			}
			if r.KeepAlive != nil {
				inst.KeepAlive = *r.KeepAlive
			}
			if r.WF != nil {
				inst.WF = ReceiverWF{
					Enabled:     r.WF.Enabled == nil || *r.WF.Enabled,
					TopicPrefix: defaultWFPrefix,
				}
				if p := strings.TrimSpace(r.WF.TopicPrefix); p != "" {
					inst.WF.TopicPrefix = p
				}
			}
			for _, s := range r.Subscriptions {
				inst.Subscriptions = append(inst.Subscriptions, ReceiverSubscription{
					Topic: s.Topic,
					QoS:   defaultSubscriptionQoS,
				})
				if s.QoS != nil {
					inst.Subscriptions[len(inst.Subscriptions)-1].QoS = *s.QoS
				}
			}
			cfg.Dispatch.Receivers = append(cfg.Dispatch.Receivers, inst)
		}
	}

	cfg.Web = Web{
		Enabled: f.Web != nil && f.Web.Enabled,
		Listen:  defaultWebListen,
		Title:   defaultWebTitle,
		Name:    defaultWebTitle,
		Header1: defaultWebTitle,
	}
	if f.Web != nil {
		if l := strings.TrimSpace(f.Web.Listen); l != "" {
			cfg.Web.Listen = l
		}
		if t := strings.TrimSpace(f.Web.Title); t != "" {
			cfg.Web.Title = t
		}
		if n := strings.TrimSpace(f.Web.Name); n != "" {
			cfg.Web.Name = n
		} else {
			cfg.Web.Name = cfg.Web.Title
		}
		if h := strings.TrimSpace(f.Web.Header1); h != "" {
			cfg.Web.Header1 = h
		} else {
			cfg.Web.Header1 = cfg.Web.Name
		}
		cfg.Web.Header2 = strings.TrimSpace(f.Web.Header2)
		cfg.Web.Tagline = strings.TrimSpace(f.Web.Tagline)
		cfg.Web.About = strings.TrimSpace(f.Web.About)
		cfg.Web.Disclaimer = strings.TrimSpace(f.Web.Disclaimer)
		cfg.Web.Domain = strings.TrimSuffix(strings.TrimSpace(f.Web.Domain), "/")
		cfg.Web.BasePath = normalizeBasePath(f.Web.BasePath)
		cfg.Web.OfflineMode = f.Web.OfflineMode
		cfg.Web.TilesDir = strings.TrimSpace(f.Web.TilesDir)
		cfg.Web.ForceLocalTiles = f.Web.ForceLocalTiles
		cfg.Web.TilesURL = strings.TrimSpace(f.Web.TilesURL)
		cfg.Web.TilesMinZoom = f.Web.TilesMinZoom
		cfg.Web.TilesMaxZoom = f.Web.TilesMaxZoom
		cfg.Web.TilesBounds = strings.TrimSpace(f.Web.TilesBounds)
		cfg.Web.TilesAttribution = strings.TrimSpace(f.Web.TilesAttribution)
		cfg.Web.SystemLanguage = strings.ToLower(strings.TrimSpace(f.Web.SystemLanguage))
		if f.Web.Auth != nil {
			cfg.Web.Auth = WebAuth{
				Username:       f.Web.Auth.Username,
				Password:       f.Web.Auth.Password,
				PasswordFile:   strings.TrimSpace(f.Web.Auth.PasswordFile),
				SecureCookie:   f.Web.Auth.SecureCookie,
				TrustedProxies: append([]string(nil), f.Web.Auth.TrustedProxies...),
			}
		}
	}

	cfg.Actions = make([]Action, 0, len(f.Actions))
	for _, a := range f.Actions {
		inst := Action{
			ID:      strings.TrimSpace(a.ID),
			Type:    strings.TrimSpace(a.Type),
			Enabled: a.Enabled,
			Config:  pluginConfigNode(a.Config),
			Runtime: ActionRuntime{
				QueueSize:       defaultActionQueueSize,
				CallTimeout:     defaultActionCallTimeout,
				ShutdownTimeout: defaultActionShutdownTimeout,
			},
		}
		if a.Runtime != nil {
			if a.Runtime.QueueSize != nil {
				inst.Runtime.QueueSize = *a.Runtime.QueueSize
			}
			if a.Runtime.CallTimeout != nil {
				inst.Runtime.CallTimeout = *a.Runtime.CallTimeout
			}
			if a.Runtime.ShutdownTimeout != nil {
				inst.Runtime.ShutdownTimeout = *a.Runtime.ShutdownTimeout
			}
			if a.Runtime.Retries != nil && *a.Runtime.Retries >= 0 {
				inst.Runtime.Retries = *a.Runtime.Retries
			}
		}
		cfg.Actions = append(cfg.Actions, inst)
	}

	cfg.IngestHTTP = make([]IngestHTTP, 0, len(f.IngestHTTP))
	for _, ing := range f.IngestHTTP {
		inst := IngestHTTP{
			ID:                 strings.TrimSpace(ing.ID),
			Enabled:            ing.Enabled,
			APIKey:             strings.TrimSpace(ing.APIKey),
			APIKeyFile:         strings.TrimSpace(ing.APIKeyFile),
			PreviousKey:        strings.TrimSpace(ing.PreviousKey),
			PreviousKeyFile:    strings.TrimSpace(ing.PreviousKeyFile),
			AllowedCIDRs:       append([]string(nil), ing.AllowedCIDRs...),
			RateLimitPerMinute: 0,
			Broker:             strings.TrimSpace(ing.Broker),
			ClientID:           strings.TrimSpace(ing.ClientID),
			Username:           strings.TrimSpace(ing.Username),
			Password:           ing.Password,
			PasswordFile:       strings.TrimSpace(ing.PasswordFile),
			TopicPrefix:        strings.TrimSpace(ing.TopicPrefix),
		}
		if ing.RateLimitPerMinute != nil {
			inst.RateLimitPerMinute = *ing.RateLimitPerMinute
		}
		if inst.ClientID == "" {
			inst.ClientID = "warnflux-ingest-" + inst.ID
		}
		cfg.IngestHTTP = append(cfg.IngestHTTP, inst)
	}

	cfg.APRS = APRSConfig{RadiusKM: 60, StationTTL: 30 * time.Minute, BulletinTTL: 24 * time.Hour, ExcludeInfrastructure: true}
	if f.APRS != nil {
		cfg.APRS.Enabled = f.APRS.Enabled
		cfg.APRS.Callsign = strings.ToUpper(strings.TrimSpace(f.APRS.Callsign))
		cfg.APRS.Icon = strings.TrimSpace(f.APRS.Icon)
		cfg.APRS.GridSquare = strings.ToUpper(strings.TrimSpace(f.APRS.GridSquare))
		cfg.APRS.Latitude = f.APRS.Latitude
		cfg.APRS.Longitude = f.APRS.Longitude
		cfg.APRS.AreaLatitude = f.APRS.AreaLatitude
		cfg.APRS.AreaLongitude = f.APRS.AreaLongitude
		if f.APRS.RadiusKM != nil {
			cfg.APRS.RadiusKM = *f.APRS.RadiusKM
		}
		if f.APRS.AreaRadiusKM != nil {
			cfg.APRS.AreaRadiusKM = *f.APRS.AreaRadiusKM
		}
		if f.APRS.StationTTL != nil {
			cfg.APRS.StationTTL = *f.APRS.StationTTL
		}
		if f.APRS.BulletinTTL != nil {
			cfg.APRS.BulletinTTL = *f.APRS.BulletinTTL
		}
		if f.APRS.ExcludeInfrastructure != nil {
			cfg.APRS.ExcludeInfrastructure = *f.APRS.ExcludeInfrastructure
		}
		cfg.APRS.Name = strings.TrimSpace(f.APRS.Name)
		if f.APRS.RouteMessages != nil {
			cfg.APRS.RouteMessages = *f.APRS.RouteMessages
		}
	}
	cfg.Meshtastic = MeshtasticConfig{
		Baud: 115200, NodeTTL: 30 * time.Minute, EmcomHazardsInterval: 1 * time.Hour,
		ChannelAlerts: true, DMAlerts: true, StationAlerts: false,
		PinUserNodes: true, PinUserNodesInterval: defaultPinUserNodesInterval,
		// 0 = mirror whichever channel the announcement beacon uses; the
		// station's own sends (alarms, EMCOM, beacon) are mirrored too.
		TrafficMirror: TrafficMirrorConfig{Channel: 0, IncludeSystem: true},
	}
	if f.Meshtastic != nil {
		cfg.Meshtastic.Enabled = f.Meshtastic.Enabled
		cfg.Meshtastic.Device = strings.TrimSpace(f.Meshtastic.Device)
		cfg.Meshtastic.Transport = strings.ToLower(strings.TrimSpace(f.Meshtastic.Transport))
		cfg.Meshtastic.Host = strings.TrimSpace(f.Meshtastic.Host)
		cfg.Meshtastic.RouteMessages = f.Meshtastic.RouteMessages
		cfg.Meshtastic.EmcomChannel = f.Meshtastic.EmcomChannel
		cfg.Meshtastic.WatchChannel = f.Meshtastic.WatchChannel
		if f.Meshtastic.Baud != nil {
			cfg.Meshtastic.Baud = *f.Meshtastic.Baud
		}
		if f.Meshtastic.NodeTTL != nil {
			cfg.Meshtastic.NodeTTL = *f.Meshtastic.NodeTTL
		}
		if f.Meshtastic.EmcomInterval != nil {
			cfg.Meshtastic.EmcomInterval = *f.Meshtastic.EmcomInterval
		}
		if atSet := f.Meshtastic.EmcomAt != nil; atSet {
			cfg.Meshtastic.EmcomAt = strings.TrimSpace(*f.Meshtastic.EmcomAt)
		} else if f.Meshtastic.EmcomInterval == nil {
			// Neither a time nor a spacing: the daily default anchor.
			cfg.Meshtastic.EmcomAt = BeaconAtDefault
		}
		if f.Meshtastic.EmcomHazardsInterval != nil {
			cfg.Meshtastic.EmcomHazardsInterval = *f.Meshtastic.EmcomHazardsInterval
		}
		if v := f.Meshtastic.ChannelAlerts; v != nil {
			cfg.Meshtastic.ChannelAlerts = *v
		}
		if v := f.Meshtastic.DMAlerts; v != nil {
			cfg.Meshtastic.DMAlerts = *v
		}
		if v := f.Meshtastic.StationAlerts; v != nil {
			cfg.Meshtastic.StationAlerts = *v
		}
		if v := f.Meshtastic.PinUserNodes; v != nil {
			cfg.Meshtastic.PinUserNodes = *v
		}
		if v := f.Meshtastic.PinUserNodesInterval; v != nil {
			cfg.Meshtastic.PinUserNodesInterval = *v
		}
		if tm := f.Meshtastic.TrafficMirror; tm != nil {
			cfg.Meshtastic.TrafficMirror.WebhookURL = strings.TrimSpace(tm.WebhookURL)
			cfg.Meshtastic.TrafficMirror.Username = strings.TrimSpace(tm.Username)
			if tm.Channel != nil {
				cfg.Meshtastic.TrafficMirror.Channel = *tm.Channel
			}
			if tm.IncludeSystem != nil {
				cfg.Meshtastic.TrafficMirror.IncludeSystem = *tm.IncludeSystem
			}
		}
		// "channel: 0" means the announcement channel. Resolve it HERE, where
		// both halves of the configuration are known, so no consumer can build
		// a mirror on the public primary channel by accident.
		if cfg.Meshtastic.TrafficMirror.Channel == 0 {
			cfg.Meshtastic.TrafficMirror.Channel = cfg.Meshtastic.EmcomChannel
		}
		// Additional mirrors: each entry names its own channel, so 0 here
		// is the primary channel (and NOT the announcement channel).
		for _, tm := range f.Meshtastic.TrafficMirrors {
			extra := TrafficMirrorConfig{
				WebhookURL:    strings.TrimSpace(tm.WebhookURL),
				Username:      strings.TrimSpace(tm.Username),
				IncludeSystem: true,
			}
			if tm.Channel != nil {
				extra.Channel = *tm.Channel
			}
			if tm.IncludeSystem != nil {
				extra.IncludeSystem = *tm.IncludeSystem
			}
			if extra.WebhookURL == "" {
				continue
			}
			cfg.Meshtastic.TrafficMirrors = append(cfg.Meshtastic.TrafficMirrors, extra)
		}
	}
	if f.Geo != nil {
		cfg.Geo.Areas = append(cfg.Geo.Areas, f.Geo.Areas...)
	}
	cfg.GSM = GSMConfig{}
	if f.GSM != nil {
		cfg.GSM.Enabled = f.GSM.Enabled
		cfg.GSM.Device = strings.TrimSpace(f.GSM.Device)
	}
	cfg.TimeSync = TimeSync{
		Interval:      TimeSyncDefaultInterval,
		GPSBaud:       TimeSyncDefaultGPSBaud,
		StepThreshold: TimeSyncDefaultStepThreshold,
		Serve:         true,
		ServeListen:   TimeSyncDefaultListen,
		StatusFile:    TimeSyncDefaultStatusFile,
	}
	if f.TimeSync != nil {
		cfg.TimeSync.Enabled = f.TimeSync.Enabled == nil || *f.TimeSync.Enabled
		for _, srv := range f.TimeSync.NTPServers {
			if v := strings.TrimSpace(srv); v != "" {
				cfg.TimeSync.NTPServers = append(cfg.TimeSync.NTPServers, v)
			}
		}
		if f.TimeSync.Interval != nil && *f.TimeSync.Interval > 0 {
			cfg.TimeSync.Interval = *f.TimeSync.Interval
		}
		if v := strings.TrimSpace(f.TimeSync.GPSDevice); v != "" {
			cfg.TimeSync.GPSDevice = v
		}
		if f.TimeSync.GPSBaud > 0 {
			cfg.TimeSync.GPSBaud = f.TimeSync.GPSBaud
		}
		if f.TimeSync.StepThreshold != nil && *f.TimeSync.StepThreshold > 0 {
			cfg.TimeSync.StepThreshold = *f.TimeSync.StepThreshold
		}
		if f.TimeSync.Serve != nil {
			cfg.TimeSync.Serve = *f.TimeSync.Serve
		}
		if v := strings.TrimSpace(f.TimeSync.ServeListen); v != "" {
			cfg.TimeSync.ServeListen = v
		}
		if v := strings.TrimSpace(f.TimeSync.StatusFile); v != "" {
			cfg.TimeSync.StatusFile = v
		}
	}

	cfg.AdminDigest = AdminDigest{At: schedule.AtDefault}
	if f.AdminDigest != nil {
		cfg.AdminDigest.Enabled = f.AdminDigest.Enabled == nil || *f.AdminDigest.Enabled
		if at := strings.TrimSpace(f.AdminDigest.At); at != "" {
			cfg.AdminDigest.At = at
		}
		for _, to := range f.AdminDigest.To {
			if t := strings.TrimSpace(to); t != "" {
				cfg.AdminDigest.To = append(cfg.AdminDigest.To, t)
			}
		}
	}
	return cfg
}

// Validate checks that the configuration is usable.
func (c Config) Validate() error {
	if !slices.Contains(validLogLevels, c.App.LogLevel) {
		return fmt.Errorf("app.log_level must be one of %s, got %q",
			strings.Join(validLogLevels, ", "), c.App.LogLevel)
	}
	if c.App.Timezone != "" {
		if _, err := time.LoadLocation(c.App.Timezone); err != nil {
			return fmt.Errorf("app.timezone: %w", err)
		}
	}
	if c.TimeSync.Enabled {
		if c.TimeSync.Interval < time.Minute {
			return fmt.Errorf("time_sync.interval must be at least 1m, got %s", c.TimeSync.Interval)
		}
		if c.TimeSync.GPSDevice == "" && len(c.TimeSync.NTPServers) == 0 {
			return fmt.Errorf("time_sync: configure ntp_servers, gps_device or both")
		}
		for _, srv := range c.TimeSync.NTPServers {
			if _, _, err := net.SplitHostPort(normalizeNTPServer(srv)); err != nil {
				return fmt.Errorf("time_sync.ntp_servers: %q: %w", srv, err)
			}
		}
		if c.TimeSync.Serve {
			if _, err := net.ResolveUDPAddr("udp", c.TimeSync.ServeListen); err != nil {
				return fmt.Errorf("time_sync.serve_listen: %w", err)
			}
		}
		if c.TimeSync.GPSBaud < 1200 || c.TimeSync.GPSBaud > 921600 {
			return fmt.Errorf("time_sync.gps_baud must be between 1200 and 921600, got %d", c.TimeSync.GPSBaud)
		}
	}
	if c.AdminDigest.Enabled {
		if !schedule.Valid(c.AdminDigest.At) {
			return fmt.Errorf("admin_digest.at must be a clock time like %q, got %q", schedule.AtDefault, c.AdminDigest.At)
		}
		for _, to := range c.AdminDigest.To {
			if !strings.Contains(to, "@") {
				return fmt.Errorf("admin_digest.to: %q is not an e-mail address", to)
			}
		}
	}
	if c.App.ExpirationInterval <= 0 {
		return fmt.Errorf("app.expiration_interval must be greater than 0, got %s", c.App.ExpirationInterval)
	}
	if c.App.ChangeRetention <= 0 {
		return fmt.Errorf("app.change_retention must be greater than 0, got %s", c.App.ChangeRetention)
	}
	if c.App.EventRetention <= 0 {
		return fmt.Errorf("app.event_retention must be greater than 0, got %s", c.App.EventRetention)
	}
	if c.App.LogMaxSizeMB <= 0 {
		return fmt.Errorf("app.log_max_size_mb must be greater than 0, got %d", c.App.LogMaxSizeMB)
	}
	// Zero would mean "keep every rotated file forever": the rotation
	// library deletes nothing when the backup count is 0 and no age limit
	// is configured, so the log history would grow without bound.
	if c.App.LogMaxBackups <= 0 {
		return fmt.Errorf("app.log_max_backups must be greater than 0, got %d (zero would keep every rotated log forever)", c.App.LogMaxBackups)
	}
	if c.Storage.Driver != "sqlite" {
		return fmt.Errorf("storage.driver must be %q, got %q", "sqlite", c.Storage.Driver)
	}
	// An empty storage.path is valid here: the application resolves it at
	// startup (dev/debug fallback next to the binary, with a warning).

	// Plugin instances: every instance needs a unique ID and a type; the ID
	// namespace is shared between sources and outputs.
	seen := make(map[string]bool, len(c.Sources)+len(c.Outputs))
	for i, s := range c.Sources {
		if !pluginIDPattern.MatchString(s.ID) {
			return fmt.Errorf("sources[%d].id %q must match %s (lowercase slug; plugin IDs are durable identities)", i, s.ID, pluginIDPattern)
		}
		if s.Type == "" {
			return fmt.Errorf("source %q: type must not be empty", s.ID)
		}
		if seen[s.ID] {
			return fmt.Errorf("duplicate plugin id %q", s.ID)
		}
		seen[s.ID] = true
		if s.Runtime.ShutdownTimeout <= 0 {
			return fmt.Errorf("source %q: runtime.shutdown_timeout must be greater than 0", s.ID)
		}
	}
	for i, o := range c.Outputs {
		if !pluginIDPattern.MatchString(o.ID) {
			return fmt.Errorf("outputs[%d].id %q must match %s (lowercase slug; the output id is its durable consumer identity)", i, o.ID, pluginIDPattern)
		}
		if o.Type == "" {
			return fmt.Errorf("output %q: type must not be empty", o.ID)
		}
		if seen[o.ID] {
			return fmt.Errorf("duplicate plugin id %q", o.ID)
		}
		seen[o.ID] = true
		if o.Runtime.Timeout <= 0 {
			return fmt.Errorf("output %q: runtime.timeout must be greater than 0", o.ID)
		}
		if o.Runtime.FailureThreshold <= 0 {
			return fmt.Errorf("output %q: runtime.failure_threshold must be greater than 0", o.ID)
		}
	}
	if c.Dispatch.QueueSize < 1 || c.Dispatch.QueueSize > maxPluginQueueSize {
		return fmt.Errorf("dispatch.queue_size must be between 1 and %d, got %d", maxPluginQueueSize, c.Dispatch.QueueSize)
	}
	if c.Dispatch.InboxWriteTimeout < 10*time.Millisecond || c.Dispatch.InboxWriteTimeout > time.Minute {
		return fmt.Errorf("dispatch.inbox_write_timeout must be between 10ms and 1m, got %s", c.Dispatch.InboxWriteTimeout)
	}
	if c.Dispatch.InboxRetention < 0 || (c.Dispatch.InboxRetention > 0 && c.Dispatch.InboxRetention < time.Minute) || c.Dispatch.InboxRetention > 30*24*time.Hour {
		return fmt.Errorf("dispatch.inbox_retention must be 0 (disabled) or between 1m and 720h, got %s", c.Dispatch.InboxRetention)
	}
	if c.Storage.MinFreeMB < 0 || c.Storage.MinFreeMB > 10_000_000 {
		return fmt.Errorf("storage.min_free_mb must be between 0 and 10000000, got %d", c.Storage.MinFreeMB)
	}
	receiverSeen := make(map[string]bool, len(c.Dispatch.Receivers))
	for i, r := range c.Dispatch.Receivers {
		field := fmt.Sprintf("dispatch.mqtt_receivers[%d]", i)
		if !pluginIDPattern.MatchString(r.ID) {
			return fmt.Errorf("%s.id %q must match %s (lowercase slug)", field, r.ID, pluginIDPattern)
		}
		if receiverSeen[r.ID] {
			return fmt.Errorf("dispatch.mqtt_receivers: duplicate receiver id %q", r.ID)
		}
		receiverSeen[r.ID] = true
		if r.ConnectTimeout <= 0 || r.ConnectTimeout > maxRuntimeTimeout {
			return fmt.Errorf("%s.connect_timeout must be >0 and at most %s, got %s", field, maxRuntimeTimeout, r.ConnectTimeout)
		}
		if r.KeepAlive <= 0 || r.KeepAlive > maxRuntimeTimeout {
			return fmt.Errorf("%s.keep_alive must be >0 and at most %s, got %s", field, maxRuntimeTimeout, r.KeepAlive)
		}
		if r.Password != "" && r.PasswordFile != "" {
			return fmt.Errorf("%s: password and password_file are mutually exclusive", field)
		}
		if r.WF.Enabled {
			p := r.WF.TopicPrefix
			if strings.TrimSpace(p) == "" || strings.ContainsAny(p, "+#") {
				return fmt.Errorf("%s.warnflux.topic_prefix must be a non-empty MQTT topic segment without '+' or '#'", field)
			}
			if p != strings.Trim(p, "/") {
				return fmt.Errorf("%s.warnflux.topic_prefix must not start or end with '/'", field)
			}
			if len(p) > maxTopicPrefixBytes {
				return fmt.Errorf("%s.warnflux.topic_prefix is %d bytes, maximum %d", field, len(p), maxTopicPrefixBytes)
			}
		}
		for j, s := range r.Subscriptions {
			sub := fmt.Sprintf("%s.subscriptions[%d]", field, j)
			if err := validateTopicFilter(s.Topic); err != nil {
				return fmt.Errorf("%s.topic: %w", sub, err)
			}
			if s.QoS < 0 || s.QoS > 2 {
				return fmt.Errorf("%s.qos must be 0, 1 or 2, got %d", sub, s.QoS)
			}
		}
		if !r.Enabled {
			continue
		}
		if r.Broker == "" {
			return fmt.Errorf("%s.broker is required for an enabled receiver", field)
		}
		if strings.ContainsAny(r.Broker, " \t\n") {
			return fmt.Errorf("%s.broker must not contain whitespace, got %q", field, r.Broker)
		}
		if r.ClientID == "" {
			return fmt.Errorf("%s.client_id is required: the receiver client ID must differ from the MQTT output client_id when both connect to the same broker", field)
		}
		if len(r.ClientID) > maxMQTTClientIDBytes {
			return fmt.Errorf("%s.client_id is %d bytes, maximum %d", field, len(r.ClientID), maxMQTTClientIDBytes)
		}
		if !r.WF.Enabled && len(r.Subscriptions) == 0 {
			return fmt.Errorf("%s: enabled receiver needs warnflux mode or at least one subscription", field)
		}
	}
	if c.Web.Enabled {
		if c.Web.Listen == "" {
			return fmt.Errorf("web.listen must not be empty when the web UI is enabled")
		}
		if strings.TrimSpace(c.Web.Auth.Username) == "" {
			return fmt.Errorf("web.auth.username is required when the web UI is enabled")
		}
		if c.Web.Auth.Password == "" && c.Web.Auth.PasswordFile == "" {
			return fmt.Errorf("web.auth.password or web.auth.password_file is required when the web UI is enabled")
		}
		if c.Web.Auth.Password != "" && c.Web.Auth.PasswordFile != "" {
			return fmt.Errorf("web.auth.password and web.auth.password_file are mutually exclusive")
		}
		if len(c.Web.Disclaimer) > 500 {
			return fmt.Errorf("web.disclaimer is %d characters, maximum 500", len(c.Web.Disclaimer))
		}
		if c.Web.SystemLanguage != "" && !i18n.Supported(c.Web.SystemLanguage) {
			return fmt.Errorf("web.system_language must be one of %s (or empty), got %q",
				strings.Join(i18n.Codes(), ", "), c.Web.SystemLanguage)
		}
	}
	if !validBasePath(c.Web.BasePath) {
		return fmt.Errorf("web.base_path must be a plain URL path prefix like %q, got %q",
			"/sosna", c.Web.BasePath)
	}
	if c.Web.TilesURL != "" {
		// The template is handed to Leaflet verbatim: a template without
		// the placeholders would request the same tile for every cell.
		for _, ph := range []string{"{z}", "{x}", "{y}"} {
			if !strings.Contains(c.Web.TilesURL, ph) {
				return fmt.Errorf("web.tiles_url must be a tile template with {z}, {x} and {y}, got %q", c.Web.TilesURL)
			}
		}
	}
	if c.Web.TilesMinZoom < 0 || c.Web.TilesMinZoom > 24 ||
		c.Web.TilesMaxZoom < 0 || c.Web.TilesMaxZoom > 24 ||
		(c.Web.TilesMaxZoom > 0 && c.Web.TilesMaxZoom < c.Web.TilesMinZoom) {
		return fmt.Errorf("web.tiles_min_zoom/web.tiles_max_zoom [%d, %d] is not a valid zoom range (0..24, min <= max)",
			c.Web.TilesMinZoom, c.Web.TilesMaxZoom)
	}
	if err := validateTilesBounds(c.Web.TilesBounds); err != nil {
		return fmt.Errorf("web.tiles_bounds: %w", err)
	}
	for i, a := range c.Actions {
		if !pluginIDPattern.MatchString(a.ID) {
			return fmt.Errorf("actions[%d].id %q must match %s (lowercase slug; plugin IDs are durable identities)", i, a.ID, pluginIDPattern)
		}
		if a.Type == "" {
			return fmt.Errorf("action %q: type must not be empty", a.ID)
		}
		if seen[a.ID] {
			return fmt.Errorf("duplicate plugin id %q (one ID namespace across sources, outputs and actions)", a.ID)
		}
		seen[a.ID] = true
		if a.Runtime.QueueSize < 1 || a.Runtime.QueueSize > maxPluginQueueSize {
			return fmt.Errorf("action %q: runtime.queue_size must be between 1 and %d, got %d", a.ID, maxPluginQueueSize, a.Runtime.QueueSize)
		}
		if a.Runtime.CallTimeout <= 0 || a.Runtime.CallTimeout > maxRuntimeTimeout {
			return fmt.Errorf("action %q: runtime.call_timeout must be >0 and at most %s, got %s", a.ID, maxRuntimeTimeout, a.Runtime.CallTimeout)
		}
		if a.Runtime.ShutdownTimeout <= 0 || a.Runtime.ShutdownTimeout > maxRuntimeTimeout {
			return fmt.Errorf("action %q: runtime.shutdown_timeout must be >0 and at most %s, got %s", a.ID, maxRuntimeTimeout, a.Runtime.ShutdownTimeout)
		}
	}
	ingestSeen := make(map[string]bool, len(c.IngestHTTP))
	for i, ing := range c.IngestHTTP {
		field := fmt.Sprintf("ingest_http[%d]", i)
		if !pluginIDPattern.MatchString(ing.ID) {
			return fmt.Errorf("%s.id %q must match %s (lowercase slug; the id is also the builder-mode event source)", field, ing.ID, pluginIDPattern)
		}
		if ingestSeen[ing.ID] {
			return fmt.Errorf("ingest_http: duplicate instance id %q", ing.ID)
		}
		ingestSeen[ing.ID] = true
		if seen[ing.ID] {
			return fmt.Errorf("duplicate plugin id %q (ingest_http ids share one namespace with sources, outputs and actions)", ing.ID)
		}
		if ing.APIKey != "" && ing.APIKeyFile != "" {
			return fmt.Errorf("%s: api_key and api_key_file are mutually exclusive", field)
		}
		if ing.Password != "" && ing.PasswordFile != "" {
			return fmt.Errorf("%s: password and password_file are mutually exclusive", field)
		}
		if p := ing.TopicPrefix; p != "" {
			if strings.ContainsAny(p, "+#") {
				return fmt.Errorf("%s.topic_prefix must be a non-empty MQTT topic segment without '+' or '#'", field)
			}
			if p != strings.Trim(p, "/") {
				return fmt.Errorf("%s.topic_prefix must not start or end with '/'", field)
			}
			if len(p) > maxTopicPrefixBytes {
				return fmt.Errorf("%s.topic_prefix is %d bytes, maximum %d", field, len(p), maxTopicPrefixBytes)
			}
		}
		if !ing.Enabled {
			continue
		}
		if ing.APIKey == "" && ing.APIKeyFile == "" {
			return fmt.Errorf("%s.api_key or %s.api_key_file is required for an enabled endpoint", field, field)
		}
		if ing.APIKey != "" && len(ing.APIKey) < 16 {
			return fmt.Errorf("%s.api_key must be at least 16 characters", field)
		}
		// Broker settings may be empty: they are inherited at startup from
		// the primary MQTT output (validated there).
		if ing.Broker != "" && strings.ContainsAny(ing.Broker, " \t\n") {
			return fmt.Errorf("%s.broker must not contain whitespace, got %q", field, ing.Broker)
		}
		if len(ing.ClientID) > maxMQTTClientIDBytes {
			return fmt.Errorf("%s.client_id is %d bytes, maximum %d", field, len(ing.ClientID), maxMQTTClientIDBytes)
		}
	}
	if c.APRS.Enabled {
		if !validAPRSCallsign.MatchString(c.APRS.Callsign) {
			return fmt.Errorf("aprs.callsign %q must match %s", c.APRS.Callsign, validAPRSCallsign)
		}
		if !validGridSquare.MatchString(c.APRS.GridSquare) {
			return fmt.Errorf("aprs.gridsquare %q must be a 2, 4, 6 or 8 character Maidenhead locator", c.APRS.GridSquare)
		}
		if c.APRS.RadiusKM < 1 || c.APRS.RadiusKM > 1000 {
			return fmt.Errorf("aprs.radius_km must be between 1 and 1000, got %v", c.APRS.RadiusKM)
		}
		if c.APRS.StationTTL < time.Minute || c.APRS.StationTTL > 24*time.Hour {
			return fmt.Errorf("aprs.station_ttl must be between 1m and 24h, got %s", c.APRS.StationTTL)
		}
		if c.APRS.BulletinTTL < time.Minute || c.APRS.BulletinTTL > 24*time.Hour {
			return fmt.Errorf("aprs.bulletin_ttl must be between 1m and 24h, got %s", c.APRS.BulletinTTL)
		}
		if len(c.APRS.Icon) > 2 {
			return fmt.Errorf("aprs.icon %q must be one or two characters (<code> or <table><code>)", c.APRS.Icon)
		}
		if (c.APRS.Latitude == nil) != (c.APRS.Longitude == nil) {
			return fmt.Errorf("aprs.latitude and aprs.longitude must be set together")
		}
		if c.APRS.Latitude != nil {
			if *c.APRS.Latitude < -90 || *c.APRS.Latitude > 90 {
				return fmt.Errorf("aprs.latitude must be between -90 and 90, got %v", *c.APRS.Latitude)
			}
			if *c.APRS.Longitude < -180 || *c.APRS.Longitude > 180 {
				return fmt.Errorf("aprs.longitude must be between -180 and 180, got %v", *c.APRS.Longitude)
			}
		}
	}
	if c.Meshtastic.EmcomChannel < 0 || c.Meshtastic.EmcomChannel > 7 {
		return fmt.Errorf("meshtastic.emcom_channel must be 0-7, got %d", c.Meshtastic.EmcomChannel)
	}
	if c.Meshtastic.WatchChannel < 0 || c.Meshtastic.WatchChannel > 7 {
		return fmt.Errorf("meshtastic.watch_channel must be 0-7, got %d", c.Meshtastic.WatchChannel)
	}
	switch c.Meshtastic.Transport {
	case "", "serial", "tcp":
	default:
		return fmt.Errorf("meshtastic.transport must be \"serial\" or \"tcp\", got %q", c.Meshtastic.Transport)
	}
	if c.Meshtastic.Transport == "tcp" && c.Meshtastic.Host == "" {
		return fmt.Errorf("meshtastic.host is required when meshtastic.transport is \"tcp\"")
	}
	if c.Meshtastic.EmcomAt != "" {
		if _, err := time.Parse(ClockLayout, c.Meshtastic.EmcomAt); err != nil {
			return fmt.Errorf("meshtastic.emcom_at must be a clock time like %q, got %q", BeaconAtDefault, c.Meshtastic.EmcomAt)
		}
		if c.Meshtastic.EmcomInterval != 0 {
			return fmt.Errorf("meshtastic: set emcom_at (daily beacon) or emcom_interval (spacing), not both")
		}
	}
	if c.Meshtastic.EmcomInterval != 0 &&
		(c.Meshtastic.EmcomInterval < time.Minute || c.Meshtastic.EmcomInterval > 30*24*time.Hour) {
		return fmt.Errorf("meshtastic.emcom_interval must be between 1m and 720h, got %s", c.Meshtastic.EmcomInterval)
	}
	if v := c.Meshtastic.EmcomHazardsInterval; v != 0 &&
		(v < time.Minute || v > 30*24*time.Hour) {
		return fmt.Errorf("meshtastic.emcom_hazards_interval must be between 1m and 720h (0 disables), got %s", v)
	}
	if v := c.Meshtastic.PinUserNodesInterval; v != 0 &&
		(v < time.Minute || v > 24*time.Hour) {
		return fmt.Errorf("meshtastic.pin_user_nodes_interval must be between 1m and 24h, got %s", v)
	}
	if tm := c.Meshtastic.TrafficMirror; tm.WebhookURL != "" {
		u, err := url.Parse(tm.WebhookURL)
		if err != nil || u.Scheme != "https" && u.Scheme != "http" || u.Host == "" {
			return fmt.Errorf("meshtastic.traffic_mirror.webhook_url must be an http(s) URL, got %q", tm.WebhookURL)
		}
		if tm.Channel < 0 || tm.Channel > 7 {
			return fmt.Errorf("meshtastic.traffic_mirror.channel must be 0-7 (0 = the announcement channel), got %d", tm.Channel)
		}
	}
	for i, tm := range c.Meshtastic.TrafficMirrors {
		u, err := url.Parse(tm.WebhookURL)
		if err != nil || u.Scheme != "https" && u.Scheme != "http" || u.Host == "" {
			return fmt.Errorf("meshtastic.traffic_mirrors[%d].webhook_url must be an http(s) URL, got %q", i, tm.WebhookURL)
		}
		if tm.Channel < 0 || tm.Channel > 7 {
			return fmt.Errorf("meshtastic.traffic_mirrors[%d].channel must be 0-7 (0 = the primary channel), got %d", i, tm.Channel)
		}
	}
	if c.GSM.Enabled && c.GSM.Device == "" {
		return fmt.Errorf("gsm.device is required when gsm.enabled is true")
	}
	return nil
}

// BeaconAtDefault is the daily clock time the presence beacon uses when
// the configuration names neither a time nor a spacing, and ClockLayout is
// how such a time is written.
const (
	BeaconAtDefault = "06:00"
	ClockLayout     = "15:04"
)

// validateTopicFilter checks a generic MQTT subscription filter: non-empty,
// bounded, no control characters, '#' only as the last segment.
func validateTopicFilter(topic string) error {
	if topic == "" {
		return fmt.Errorf("must not be empty")
	}
	if len(topic) > maxSubTopicBytes {
		return fmt.Errorf("is %d bytes, maximum %d", len(topic), maxSubTopicBytes)
	}
	for _, r := range topic {
		if r < 0x20 {
			return fmt.Errorf("must not contain control characters")
		}
	}
	segs := strings.Split(topic, "/")
	for i, seg := range segs {
		if strings.Contains(seg, "#") && seg != "#" {
			return fmt.Errorf("'#' wildcard must occupy an entire level")
		}
		if seg == "#" && i != len(segs)-1 {
			return fmt.Errorf("'#' must be the last level")
		}
	}
	return nil
}

// SlogLevel returns the configured log level as a slog.Level.
func (a App) SlogLevel() slog.Level {
	switch a.LogLevel {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// normalizeNTPServer gives a bare host the default NTP port, so validation and
// the client agree on what "pool.ntp.org" means.
func normalizeNTPServer(server string) string {
	if _, _, err := net.SplitHostPort(server); err == nil {
		return server
	}
	return net.JoinHostPort(server, "123")
}

// normalizeBasePath reduces a configured URL prefix to its canonical form
// ("sosna/" -> "/sosna"); an empty prefix or a bare "/" means the site root.
func normalizeBasePath(raw string) string {
	p := strings.TrimSpace(raw)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	for len(p) > 1 && strings.HasSuffix(p, "/") {
		p = strings.TrimSuffix(p, "/")
	}
	if p == "/" {
		return ""
	}
	return p
}

// validBasePath reports whether a normalized prefix can be spliced into every
// generated URL: plain path segments, no query, fragment, wildcard or
// traversal.
func validBasePath(p string) bool {
	if p == "" {
		return true
	}
	for _, seg := range strings.Split(strings.TrimPrefix(p, "/"), "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
		for _, r := range seg {
			switch {
			case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9',
				r == '-', r == '_', r == '.', r == '~':
			default:
				return false
			}
		}
	}
	return true
}

// validateTilesBounds checks the optional web.tiles_bounds box in the
// "south,west,north,east" WGS84 form the map scripts parse.
func validateTilesBounds(raw string) error {
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	if len(parts) != 4 {
		return fmt.Errorf(`must be "south,west,north,east" in degrees, got %q`, raw)
	}
	var v [4]float64
	for i, p := range parts {
		f, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil {
			return fmt.Errorf("not a number: %q", strings.TrimSpace(p))
		}
		v[i] = f
	}
	if v[0] < -90 || v[2] > 90 || v[0] >= v[2] {
		return fmt.Errorf("latitude range [%g, %g] invalid (want south < north within -90..90)", v[0], v[2])
	}
	if v[1] < -180 || v[3] > 180 || v[1] >= v[3] {
		return fmt.Errorf("longitude range [%g, %g] invalid (want west < east within -180..180)", v[1], v[3])
	}
	return nil
}
