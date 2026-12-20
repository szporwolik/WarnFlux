// Command warnflux is the WarnFlux entry point.
//
// It loads a YAML configuration, runs the plugin manager (sources, durable
// ingestion and outputs) and shuts down cleanly on SIGINT/SIGTERM.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"gopkg.in/natefinch/lumberjack.v2"

	"github.com/szporwolik/WarnFlux/internal/action"
	"github.com/szporwolik/WarnFlux/internal/actions"
	discordaction "github.com/szporwolik/WarnFlux/internal/actions/discord"
	smtp "github.com/szporwolik/WarnFlux/internal/actions/smtp"
	"github.com/szporwolik/WarnFlux/internal/appinfo"
	"github.com/szporwolik/WarnFlux/internal/aprs"
	"github.com/szporwolik/WarnFlux/internal/aprspresence"
	"github.com/szporwolik/WarnFlux/internal/config"
	"github.com/szporwolik/WarnFlux/internal/core"
	"github.com/szporwolik/WarnFlux/internal/digest"
	"github.com/szporwolik/WarnFlux/internal/dispatch"
	"github.com/szporwolik/WarnFlux/internal/dispatch/state"
	"github.com/szporwolik/WarnFlux/internal/geo"
	"github.com/szporwolik/WarnFlux/internal/gsm"
	"github.com/szporwolik/WarnFlux/internal/health"
	"github.com/szporwolik/WarnFlux/internal/healthprobe"
	"github.com/szporwolik/WarnFlux/internal/ingest"
	"github.com/szporwolik/WarnFlux/internal/ingesthttp"
	"github.com/szporwolik/WarnFlux/internal/meshtastic"
	"github.com/szporwolik/WarnFlux/internal/metrics"
	"github.com/szporwolik/WarnFlux/internal/mqttpolicy"
	"github.com/szporwolik/WarnFlux/internal/mqttreceiver"
	"github.com/szporwolik/WarnFlux/internal/plugin"
	"github.com/szporwolik/WarnFlux/internal/plugins"
	mqttout "github.com/szporwolik/WarnFlux/internal/plugins/outputs/mqtt"
	"github.com/szporwolik/WarnFlux/internal/preflight"
	"github.com/szporwolik/WarnFlux/internal/radiocli"
	"github.com/szporwolik/WarnFlux/internal/routing"
	"github.com/szporwolik/WarnFlux/internal/severity"
	"github.com/szporwolik/WarnFlux/internal/storage"
	"github.com/szporwolik/WarnFlux/internal/storage/sqlite"
	"github.com/szporwolik/WarnFlux/internal/timesync"
	"github.com/szporwolik/WarnFlux/internal/trail"
	"github.com/szporwolik/WarnFlux/internal/weatherreport"
	"github.com/szporwolik/WarnFlux/internal/web"
)

// resolveStoragePath fills in a database location when the configuration
// did not provide one: the database lands next to the executable, which
// keeps dev/debug runs self-contained (e.g. build/warnflux.db after a
// VS Code build task). An explicitly configured path is returned as-is.
func resolveStoragePath(path string, logger *slog.Logger) string {
	if strings.TrimSpace(path) != "" {
		return path
	}
	if exe, err := os.Executable(); err == nil {
		resolved := filepath.Join(filepath.Dir(exe), "warnflux.db")
		logger.Warn("storage.path not configured; creating the database next to the binary (dev/debug)",
			"storage_path", resolved)
		return resolved
	}
	logger.Warn("storage.path not configured and the executable directory is unavailable; using ./warnflux.db")
	return "warnflux.db"
}

// aprsManagerSink adapts the MQTT receiver manager to the APRS hub's
// publishing surface: hub topics go out under the first connected
// WarnFlux receiver's topic prefix. Canonical /events payloads are also
// dispatched locally first, so radio-message alarms never depend on the
// broker round-trip.
type aprsManagerSink struct {
	mgmt    *mqttreceiver.Manager
	ingress *dispatch.Ingress
	logger  *slog.Logger
}

func (s *aprsManagerSink) PublishRaw(suffix string, retained bool, payload []byte) error {
	if suffix == "events" {
		dispatchLocalEvent(s.ingress, s.logger, payload)
	}
	return s.mgmt.PublishRaw(suffix, retained, payload)
}

// dispatchLocalEvent enqueues one canonical /events payload into the
// LOCAL ingress before the broker publish: local routing (the durable
// inbox row) never depends on the broker round-trip. The loopback copy
// arriving through the receiver deduplicates at the delivery ledger.
// The explicit acceptance is returned so callers can confirm durable
// acceptance, report the emergency fallback and rejections separately.
func dispatchLocalEvent(ingress *dispatch.Ingress, logger *slog.Logger, payload []byte) dispatch.Acceptance {
	we, err := mqttreceiver.ParseEventPayload(payload)
	if err != nil {
		return dispatch.Rejected // hub-built payloads always parse; defensive only
	}
	ev := mqttreceiver.EventFromWire(we, "local", time.Now())
	switch acc := ingress.Enqueue(ev); acc {
	case dispatch.Rejected:
		logger.Warn("local dispatch rejected a radio event", "event_key", ev.Hazard.Key)
		return acc
	case dispatch.AcceptedEmergency:
		logger.Warn("radio event accepted WITHOUT durable storage (emergency mode; lost on restart)", "event_key", ev.Hazard.Key)
		return acc
	default:
		return acc
	}
}

// dispatchLocalChange enqueues one journal change as a canonical
// transition directly into the LOCAL ingress: SQLite and the radio
// suffice to serve the communication, the broker loopback is only the
// asynchronous sync copy for other instances (identical publisher +
// change ID, so the delivery ledger deduplicates the pair). inboxID is
// the durable inbox row the store committed in the same transaction as
// the journal change: the enqueue reuses it, so a crash between the
// commit and this dispatch leaves the row behind and inbox recovery
// re-delivers the alert after a restart.
func dispatchLocalChange(ingress *dispatch.Ingress, logger *slog.Logger, change core.EventChange, inboxID int64) {
	if change.ID == 0 {
		return // synthetic change without a journal record
	}
	ev := mqttreceiver.EventFromChange(change, "local", time.Now())
	ev.InboxID = inboxID
	switch ingress.Enqueue(ev) {
	case dispatch.Rejected:
		logger.Warn("local dispatch rejected a journal change", "change_id", change.ID, "event_key", ev.Hazard.Key)
	case dispatch.AcceptedEmergency:
		logger.Warn("journal change accepted WITHOUT durable storage (emergency mode; lost on restart)", "change_id", change.ID, "event_key", ev.Hazard.Key)
	}
}

// radioAlertTTL bounds a radio-raised /alert hazard (4 hours by
// default).
const radioAlertTTL = 4 * time.Hour

// processStart anchors the uptime the /ping command reports: it is taken
// before configuration, so the answer covers the whole process, however
// long the startup took.
var processStart = time.Now()

// pingForRadio renders the public /ping answer: the running version and
// the process uptime, compact enough for the APRS frame ("<1m" while the
// station is still starting).
func pingForRadio(version string) string {
	up := time.Since(processStart)
	out := "Pong from WarnFlux"
	if version != "" {
		out += " " + version
	}
	if up > 0 {
		out += fmt.Sprintf(", uptime %s", formatUptime(up))
	}
	return out
}

// formatUptime renders an uptime as the shortest round figure that still
// tells the operator what they asked for: "3d4h12m", "4h12m", "12m"
// (anything under a minute reports "<1m").
func formatUptime(d time.Duration) string {
	if d < time.Minute {
		return "<1m"
	}
	d = d.Round(time.Minute)
	days := d / (24 * time.Hour)
	hours := (d % (24 * time.Hour)) / time.Hour
	mins := (d % time.Hour) / time.Minute
	switch {
	case days > 0:
		return fmt.Sprintf("%dd%dh%dm", days, hours, mins)
	case hours > 0:
		return fmt.Sprintf("%dh%dm", hours, mins)
	default:
		return fmt.Sprintf("%dm", mins)
	}
}

// hazardsFromMirror projects the dispatch mirror's active hazards,
// most severe first (Hazards sorts them). minSeverity keeps only that
// level and above ("" = the full list).
func hazardsFromMirror(mirror *state.State, minSeverity string) []meshtastic.ActiveHazard {
	hazards := mirror.Hazards()
	filter := minSeverity != ""
	minRank := 0
	if filter {
		minRank, _ = severity.Rank(minSeverity)
	}
	out := make([]meshtastic.ActiveHazard, 0, len(hazards))
	for _, h := range hazards {
		if filter {
			if r, _ := severity.Rank(h.Severity); r < minRank {
				continue
			}
		}
		out = append(out, meshtastic.ActiveHazard{
			Headline:    h.Headline,
			Description: h.Description,
			EffectiveAt: h.EffectiveAt,
			ExpiresAt:   h.ExpiresAt,
		})
	}
	return out
}

// hazardSummaryFromMirror counts the active hazards for the periodic
// channel status line: severe and above (the ones that rang the devices)
// against everything below the alert bar.
func hazardSummaryFromMirror(mirror *state.State) meshtastic.HazardSummary {
	min, _ := severity.Rank(severity.Severe)
	var sum meshtastic.HazardSummary
	for _, h := range mirror.Hazards() {
		if r, _ := severity.Rank(h.Severity); r >= min {
			sum.Severe++
		} else {
			sum.Other++
		}
	}
	return sum
}

// discordSummaryFromMirror adapts the mirror counters to the Discord
// notice — the same numbers the Meshtastic status line reports.
func discordSummaryFromMirror(mirror *state.State) discordaction.HazardSummary {
	sum := hazardSummaryFromMirror(mirror)
	return discordaction.HazardSummary{Severe: sum.Severe, Other: sum.Other}
}

// publicSite turns the configured public domain into the link the mesh
// status line points at: a bare host (the usual configuration) gets the
// scheme, an explicit URL is kept as it is.
// mirrorConfigs projects the additional traffic mirrors onto the hub's shape.
func mirrorConfigs(cfg *config.Config) []meshtastic.MirrorConfig {
	out := make([]meshtastic.MirrorConfig, 0, len(cfg.Meshtastic.TrafficMirrors))
	for _, m := range cfg.Meshtastic.TrafficMirrors {
		out = append(out, meshtastic.MirrorConfig{
			WebhookURL:    m.WebhookURL,
			Username:      m.Username,
			Channel:       m.Channel,
			IncludeSystem: m.IncludeSystem,
		})
	}
	return out
}

// publicSite renders the configured public address of the instance: the
// domain plus the base path the UI is served under (web.base_path, "" = the
// site root). Every outbound text that points a reader at the station — the
// radio status line, the Discord notices — carries this form, so a reader
// lands on the page the configuration really serves.
func publicSite(domain, basePath string) string {
	d := strings.TrimSuffix(strings.TrimSpace(domain), "/")
	if d == "" {
		return ""
	}
	if !strings.Contains(d, "://") {
		d = "https://" + d
	}
	base := strings.TrimSuffix(strings.TrimSpace(basePath), "/")
	if base != "" && !strings.HasPrefix(base, "/") {
		base = "/" + base
	}
	return d + base
}

// publicAddress renders the configured public address without the scheme:
// the form the radio banner shows ("lab.sp9moa.pl/sosna").
func publicAddress(domain, basePath string) string {
	d := strings.TrimSuffix(strings.TrimSpace(domain), "/")
	if i := strings.Index(d, "://"); i >= 0 {
		d = d[i+3:]
	}
	return strings.TrimSuffix(d+strings.TrimSuffix(strings.TrimSpace(basePath), "/"), "/")
}

// hazardsForRadio renders the active-hazard list for the public /hazard
// radio command: a header plus one Zulu-windowed line per hazard — the
// same lines the hourly emcom-channel digest broadcasts, so the command
// and the digest never disagree.
func hazardsForRadio(hazards []meshtastic.ActiveHazard) string {
	if len(hazards) == 0 {
		return "No active messages"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Active messages: %d", len(hazards))
	for _, hz := range hazards {
		b.WriteByte('\n')
		b.WriteString(meshtastic.HazardDigestLine(hz))
	}
	return b.String()
}

// weatherForRadio snapshots every current weather source — APRS weather
// stations plus the retained internet-provider state — into the shared
// weatherreport aggregation for the public /weather command. APRS
// stations echo back into the info state through the broker; those
// echoes are skipped so a station never counts twice.
func weatherForRadio(hub *aprs.Hub, mirror *state.State, now time.Time) weatherreport.Report {
	var readings []weatherreport.Reading
	var forecasts []weatherreport.Forecast
	aprsSeen := make(map[string]bool)
	if hub != nil {
		// The LOCAL hub cache is the primary APRS source: it is updated
		// before the infrastructure filter and before any broker
		// publication, so /weather stays honest off-grid (RF reception
		// with a dead broker). The mirror copy below only adds the
		// internet providers.
		for _, w := range hub.WeatherSnapshot(now) {
			aprsSeen[strings.ToLower(w.Callsign)] = true
			r := weatherreport.Reading{At: w.Time, Source: w.Callsign}
			if w.TemperatureC != nil {
				r.TempC = *w.TemperatureC
				r.HasTemp = true
			}
			if w.HumidityPct != nil {
				r.HumPct = *w.HumidityPct
				r.HasHum = true
			}
			readings = append(readings, r)
		}
	}
	if mirror != nil {
		for _, e := range mirror.Weather() {
			ww := e.Weather
			if ww == nil {
				continue
			}
			name := ww.LocationName
			if name == "" {
				name = ww.LocationID
			}
			if aprsSeen[strings.ToLower(name)] {
				continue // APRS echo off the broker
			}
			r := weatherreport.Reading{At: ww.GeneratedAt, Source: ww.ProviderName}
			if ww.TemperatureC != nil {
				r.TempC = *ww.TemperatureC
				r.HasTemp = true
			}
			if ww.HumidityPct != nil {
				r.HumPct = *ww.HumidityPct
				r.HasHum = true
			}
			readings = append(readings, r)
			if len(ww.Daily) > 0 {
				d := ww.Daily[0]
				f := weatherreport.Forecast{At: ww.GeneratedAt, Source: ww.ProviderName}
				if d.TemperatureMaxC != nil {
					f.TempMaxC = *d.TemperatureMaxC
					f.HasMax = true
				}
				if d.TemperatureMinC != nil {
					f.TempMinC = *d.TemperatureMinC
					f.HasMin = true
				}
				forecasts = append(forecasts, f)
			}
		}
	}
	return weatherreport.Summarize(now, readings, forecasts)
}

// seedMeshtasticStations restores the heard-node list from the retained
// meshtastic/stations/# documents on the broker, so stations survive
// restarts the same way the APRS retained station state does. It retries
// with bounded backoff until a receiver connects or the context ends;
// the hub merges fresh documents without publishing and tombstones
// expired ones.
func seedMeshtasticStations(ctx context.Context, meshtasticHub *meshtastic.Hub, receivers *mqttreceiver.Manager, cfg *config.Config, logger *slog.Logger) {
	prefix := "warnflux"
	for _, r := range cfg.Dispatch.Receivers {
		if r.Enabled && r.WF.Enabled && r.WF.TopicPrefix != "" {
			prefix = r.WF.TopicPrefix
			break
		}
	}
	backoff := time.Second
	for {
		if err := ctx.Err(); err != nil {
			return
		}
		entries, err := receivers.Browse(ctx, "", prefix+"/meshtastic/stations/#",
			mqttreceiver.BrowseDefaultWindow, mqttreceiver.BrowseMaxEntries)
		if err == nil {
			seeded := 0
			for _, e := range entries {
				var doc struct {
					ID       string   `json:"id"`
					Name     string   `json:"name"`
					Short    string   `json:"short"`
					Sends    []string `json:"sends"`
					Lat      float64  `json:"lat"`
					Lon      float64  `json:"lon"`
					LastSeen string   `json:"last_seen"`
				}
				if json.Unmarshal([]byte(e.Payload), &doc) != nil || doc.ID == "" {
					continue
				}
				seen, err := time.Parse(time.RFC3339, doc.LastSeen)
				if err != nil {
					seen = time.Time{}
				}
				meshtasticHub.SeedNode(doc.ID, doc.Name, doc.Short, doc.Lat, doc.Lon, seen, doc.Sends)
				seeded++
			}
			logger.Info("meshtastic: restored heard stations", "count", seeded)
			return
		}
		logger.Debug("meshtastic: station restore retrying", "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}

// version and commit are injected at build time via -ldflags:
//
//	-X main.version=vX.Y.Z -X main.commit=<sha>
//
// Development builds report "dev" / "unknown". The canonical version
// source of truth is the VERSION file at the repository root: release
// builds inject it via ldflags, and resolveVersion lets dev builds pick it
// up from next to the binary or from the working directory (cqops-style).
var (
	version = "dev"
	commit  = "unknown"
)

// resolveVersion upgrades a "dev" build to the version from a VERSION file
// when one is present next to the executable or in the working directory.
// Injected (non-dev) versions are returned unchanged; the file is trimmed
// so editors that add a trailing newline cannot corrupt it.
func resolveVersion(v string) string {
	if v != "dev" {
		return v
	}
	var candidates []string
	if exe, err := os.Executable(); err == nil {
		candidates = append(candidates, filepath.Join(filepath.Dir(exe), "VERSION"))
	}
	candidates = append(candidates, "VERSION")
	for _, path := range candidates {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		if trimmed := strings.TrimSpace(string(data)); trimmed != "" {
			return trimmed
		}
	}
	return v
}

// Shutdown bounds for the dispatch/action/web subsystems.
const (
	httpShutdownWait  = 5 * time.Second
	dispatchDrainWait = 5 * time.Second
	actionShutdownMax = 30 * time.Second
	// outboxRetention bounds the durable HTTP-ingest broker-sync backlog:
	// rows the broker could not confirm for this long are pruned, so a
	// prolonged outage cannot grow the database without bound.
	outboxRetention = 24 * time.Hour
	// commandRegistryRetention bounds the durable radio-command
	// registry: anchors older than this are pruned, so a command
	// retransmitted later starts its lifecycle fresh (a legitimate new
	// command, not a replay) and the table cannot grow without bound.
	commandRegistryRetention = 24 * time.Hour
)

// validateConfiguration mirrors run()'s static construction phase for
// -check-config: every strict YAML decoder and cross-validation runs
// (plugins, actions, MQTT receivers, ingest endpoints, web server), but
// nothing is started, no database is opened and no connection is made.
// adminDigestMailTimeout bounds one status-mail send: a slow SMTP server must
// not hold the digest goroutine forever.
const adminDigestMailTimeout = 2 * time.Minute

// startAdminDigest arms the daily system-status mail when the configuration
// enables it. The mail rides the first enabled smtp action's configuration,
// exactly like the password-reset flow; without one the feature stays off and
// says why.
func startAdminDigest(ctx context.Context, cfg *config.Config, store *sqlite.Store,
	manager *plugin.Manager, version, commit, zoneName string, webSrv *web.Server, logger *slog.Logger) {
	if !cfg.AdminDigest.Enabled {
		return
	}
	var sc smtp.Config
	ready := false
	for _, a := range cfg.Actions {
		if !a.Enabled || a.Type != smtp.Type || a.Config == nil {
			continue
		}
		if err := a.Config.Decode(&sc); err != nil {
			logger.Warn("admin digest: smtp action is undecodable, daily status mail disabled",
				"action", a.ID, "error", err)
			return
		}
		ready = true
		break
	}
	if !ready {
		logger.Warn("admin digest: no enabled smtp action, daily status mail disabled")
		return
	}

	app := action.AppInfo{
		Version:  version,
		Header1:  cfg.Web.Header1,
		Domain:   cfg.Web.Domain,
		BasePath: cfg.Web.BasePath,
		RepoURL:  appinfo.RepoURL,
		Timezone: zoneName,
	}
	// The digest names the zone next to its timestamps the way the routed
	// mails do, so it resolves the same display zone.
	displayLoc, _ := action.DisplayZone(app)
	lang := func() string {
		if webSrv != nil {
			return webSrv.SystemLanguage()
		}
		return ""
	}
	src := digest.Sources{
		Store:    store,
		Statuses: manager.Statuses,
		// The daily verdict is the SAME assessment the dashboard card shows
		// (plugins, receivers, actions, hardware, database, dispatch queue) —
		// a station whose receiver is down but whose source plugins run must
		// never be mailed as "OK".
		Health: func() health.Inputs {
			if webSrv == nil {
				return health.Inputs{Missing: []string{"health"}}
			}
			return webSrv.HealthInputs()
		},
		Station:   cfg.Web.Header1,
		Version:   version,
		Commit:    commit,
		StartedAt: processStart,
		Lang:      lang,
		Zone:      app.Timezone,
		Loc:       displayLoc,
		Mailer: func(ctx context.Context, to []string, subject, body string) error {
			sendCtx, cancel := context.WithTimeout(ctx, adminDigestMailTimeout)
			defer cancel()
			return smtp.DirectNoticeTitled(sendCtx, sc, to, subject, "digest.mail_label", body, app, lang())
		},
	}
	if len(cfg.AdminDigest.To) > 0 {
		to := append([]string(nil), cfg.AdminDigest.To...)
		src.Recipients = func(context.Context) ([]string, error) { return to, nil }
	}
	go digest.Run(ctx, src, cfg.AdminDigest.At)
	logger.Info("admin digest scheduled",
		"at", cfg.AdminDigest.At, "explicit_recipients", len(cfg.AdminDigest.To))
}

func validateConfiguration(cfg *config.Config, logger *slog.Logger, resolvedVersion string, met *metrics.Registry) error {
	registry := plugin.NewRegistry()
	hub, err := aprs.NewHub(aprs.HubConfig{
		Enabled:               cfg.APRS.Enabled,
		Callsign:              cfg.APRS.Callsign,
		Name:                  cfg.APRS.Name,
		Icon:                  cfg.APRS.Icon,
		GridSquare:            cfg.APRS.GridSquare,
		Latitude:              cfg.APRS.Latitude,
		Longitude:             cfg.APRS.Longitude,
		RadiusKM:              cfg.APRS.RadiusKM,
		AreaLatitude:          cfg.APRS.AreaLatitude,
		AreaLongitude:         cfg.APRS.AreaLongitude,
		AreaRadiusKM:          cfg.APRS.AreaRadiusKM,
		StationTTL:            cfg.APRS.StationTTL,
		BulletinTTL:           cfg.APRS.BulletinTTL,
		ExcludeInfrastructure: cfg.APRS.ExcludeInfrastructure,
		RouteMessages:         cfg.APRS.RouteMessages,
		Version:               resolvedVersion,
	}, logger)
	if err != nil {
		return fmt.Errorf("configure aprs hub: %w", err)
	}
	meshtasticHub, err := meshtastic.NewHub(meshtastic.Config{
		Enabled:       cfg.Meshtastic.Enabled,
		Device:        cfg.Meshtastic.Device,
		Transport:     cfg.Meshtastic.Transport,
		Host:          cfg.Meshtastic.Host,
		Baud:          cfg.Meshtastic.Baud,
		RouteMessages: cfg.Meshtastic.RouteMessages,
		NodeTTL:       cfg.Meshtastic.NodeTTL,
		// The announcement channel resolves the mirror's default channel, so
		// this construction has to carry it as well.
		EmcomChannel: cfg.Meshtastic.EmcomChannel,
		TrafficMirror: meshtastic.MirrorConfig{
			WebhookURL:    cfg.Meshtastic.TrafficMirror.WebhookURL,
			Username:      cfg.Meshtastic.TrafficMirror.Username,
			Channel:       cfg.Meshtastic.TrafficMirror.Channel,
			IncludeSystem: cfg.Meshtastic.TrafficMirror.IncludeSystem,
		},
		TrafficMirrors: mirrorConfigs(cfg),
	}, logger)
	if err != nil {
		return fmt.Errorf("configure meshtastic hub: %w", err)
	}
	// The GSM hub is a plain serial session (no plugin plumbing); the
	// web admin page only needs the config shape to validate.
	gsmHub := gsm.NewHub(gsm.Config{Enabled: cfg.GSM.Enabled, Device: cfg.GSM.Device}, nil, logger)
	if err := plugins.RegisterBuiltins(registry, hub, meshtasticHub); err != nil {
		return fmt.Errorf("register built-in plugins: %w", err)
	}
	manager, err := plugin.NewManager(registry, cfg.Sources, cfg.Outputs,
		nil, nil, nil, plugin.ManagerOptions{
			ExpirationInterval: cfg.App.ExpirationInterval,
			ChangeRetention:    cfg.App.ChangeRetention,
			EventRetention:     cfg.App.EventRetention,
			Version:            resolvedVersion,
		}, logger)
	if err != nil {
		return fmt.Errorf("configure plugins: %w", err)
	}

	ingress := dispatch.NewIngress(cfg.Dispatch.QueueSize)
	mirror := state.New()
	traffic := mqttreceiver.NewTrafficBuffer(mqttreceiver.DefaultTrafficEntries)
	trails := trail.NewRecorder(trail.DefaultMaxTrails)

	actionRegistry := action.NewRegistry()
	if err := actions.RegisterAll(actionRegistry, hub, meshtasticHub, gsmHub); err != nil {
		return fmt.Errorf("register built-in actions: %w", err)
	}
	actionsMgr, err := action.NewManager(cfg.Actions, actionRegistry, logger, trails, met)
	if err != nil {
		return fmt.Errorf("configure actions: %w", err)
	}

	receivers, err := mqttreceiver.NewManager(cfg.Dispatch.Receivers, mirror, ingress, logger, traffic)
	if err != nil {
		return fmt.Errorf("configure mqtt receivers: %w", err)
	}

	var mainBroker config.IngestHTTP
	for _, o := range cfg.Outputs {
		if o.Enabled && o.Type == "mqtt" && o.Config != nil {
			var mc mqttout.Config
			if err := o.Config.Decode(&mc); err == nil {
				mainBroker = config.IngestHTTP{
					Broker:       mc.Broker,
					ClientID:     mc.ClientID,
					Username:     mc.Username,
					Password:     mc.Password,
					PasswordFile: mc.PasswordFile,
					TopicPrefix:  mc.TopicPrefix,
				}
			}
			break
		}
	}
	for _, ing := range cfg.IngestHTTP {
		if !ing.Enabled {
			continue
		}
		ing = ingesthttp.Resolve(ing, mainBroker)
		if ing.Broker == "" {
			return fmt.Errorf("configure ingest_http %q: no broker configured and no enabled mqtt output to inherit one from", ing.ID)
		}
		if _, err := ingesthttp.New(ing, logger); err != nil {
			return fmt.Errorf("configure ingest_http %q: %w", ing.ID, err)
		}
	}

	if cfg.Web.Enabled {
		if _, err := web.New(cfg.Web, mirror, receivers, receivers, manager, actionsMgr, hub,
			meshtasticHub, gsmHub, ingress, logger, resolvedVersion, commit, nil, nil, nil, nil, nil, nil, nil, traffic, trails, met); err != nil {
			return fmt.Errorf("configure web: %w", err)
		}
	}
	return nil
}

// resetMailTimeout bounds one self-service password-reset email: the
// panel waits for it, so it must not be unbounded, and it must not
// depend on the browser still being there.
const resetMailTimeout = 30 * time.Second

// defaultProbeURL is where -healthcheck looks unless the operator points it
// elsewhere. The environment variable exists so a Compose file can move the
// probe without changing the command line.
func defaultProbeURL() string {
	if url := os.Getenv("WARNFLUX_HEALTHCHECK_URL"); url != "" {
		return url
	}
	return healthprobe.DefaultURL
}

func main() {
	fs := flag.NewFlagSet("warnflux", flag.ExitOnError)
	configPath := fs.String("config", config.DefaultConfigPath, "path to YAML configuration file")
	showVersion := fs.Bool("version", false, "print version and exit")
	checkConfig := fs.Bool("check-config", false, "validate the configuration (strict decode of every plugin/action/receiver) and exit without opening the database or connecting anywhere")
	timeSync := fs.Bool("time-sync", false, "run only the clock discipline process (NTP/GPS + SNTP server) and exit on shutdown — the station itself needs no privileges")
	runProbe := fs.Bool("healthcheck", false, "probe the running station's liveness endpoint and exit: 0 when it answers, 1 otherwise (the container healthcheck)")
	probeURL := fs.String("healthcheck-url", defaultProbeURL(), "URL asked by -healthcheck")
	fs.Parse(os.Args[1:])

	if *showVersion {
		fmt.Printf("warnflux %s (%s)\n", resolveVersion(version), commit)
		return
	}

	if *runProbe {
		if err := healthprobe.Probe(context.Background(), *probeURL); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	if *timeSync {
		if err := runTimeSync(*configPath); err != nil {
			slog.Error("WarnFlux time sync failed", "error", err)
			os.Exit(1)
		}
		return
	}

	if err := run(*configPath, *checkConfig); err != nil {
		slog.Error("WarnFlux failed", "error", err)
		os.Exit(1)
	}
}

func run(configPath string, checkConfig bool) error {
	// Resolve the reported version once (dev builds may pick it up from
	// the repository VERSION file; release builds have it injected).
	resolvedVersion := resolveVersion(version)

	// In-memory log ring buffer: everything the process logs also lands
	// here and is served by the web UI's /logs viewer.
	logs := web.NewLogBuffer(web.DefaultLogLines)

	// Prometheus metrics registry: counters and gauges exposed on
	// /metrics (unauthenticated; counts only).
	met := metrics.New()

	// Phase 1 — static initialization. No background goroutines exist yet,
	// so a failure here leaves nothing running behind.
	cfg, err := config.Load(configPath)
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}

	// Publish mask: which document families this station publishes to the
	// MQTT broker. The admin Config page toggles the same mask at runtime;
	// mqtt_publish in the config is the startup state.
	mqttpolicy.Set(cfg.MQTTPublish.Mask())

	// Meshtastic announcement switches: startup state from the config;
	// the admin Config page toggles the same switches at runtime and
	// writes them back to the YAML file.
	meshtastic.SetChannelAlerts(cfg.Meshtastic.ChannelAlerts)
	meshtastic.SetDMAlerts(cfg.Meshtastic.DMAlerts)
	meshtastic.SetStationAlerts(cfg.Meshtastic.StationAlerts)

	logger, logCloser, err := newLogger(cfg.App, logs)
	if err != nil {
		return fmt.Errorf("configure logging: %w", err)
	}
	defer logCloser.Close()
	slog.SetDefault(logger)

	logger.Info("WarnFlux starting", "version", resolvedVersion, "commit", commit)

	// Installation-specific geography: the bundled TERYT table covers the
	// reference region only; geo.areas extends it with any units of this
	// installation's region, so the same binary serves the whole country.
	if len(cfg.Geo.Areas) > 0 {
		areas := make([]geo.Area, 0, len(cfg.Geo.Areas))
		for _, a := range cfg.Geo.Areas {
			areas = append(areas, geo.Area{
				Code: a.Code, Type: a.Type, Slug: a.Slug, Name: a.Name, Parents: a.Parents,
			})
		}
		if err := geo.Register(areas); err != nil {
			return fmt.Errorf("register geo.areas: %w", err)
		}
		logger.Info("geo areas registered", "count", len(areas))
	}

	// -check-config: construct every plugin, action, receiver and the web
	// server the same way a real run does (so every strict YAML decoder
	// and cross-validation runs), then exit. Nothing is started, the
	// database is never opened and no connection is ever made.
	if checkConfig {
		if err := validateConfiguration(cfg, logger, resolvedVersion, met); err != nil {
			return err
		}
		logger.Info("configuration valid", "path", configPath)
		return nil
	}

	// Dev/debug convenience: when the configuration does not provide a
	// database path, warn and place the database next to the binary
	// instead of failing startup. Production/Docker setups set
	// storage.path explicitly.
	cfg.Storage.Path = resolveStoragePath(cfg.Storage.Path, logger)

	// The station zone is resolved BEFORE anything renders or schedules a
	// time: the configured IANA name, else the host's zone (detected), else
	// UTC. It also becomes the PROCESS's local zone, because the daily
	// anchors (beacon "06:00", notice lines) are documented as station local
	// time while a container carries no zone of its own. The resolved name is
	// reported so an operator never has to guess which clock the panel shows.
	zoneLoc, zoneName := config.PinLocalZone(cfg.App.Timezone)
	zoneSource := "app.timezone"
	if strings.TrimSpace(cfg.App.Timezone) == "" {
		zoneSource = "detected on this host"
	}

	logger.Info("configuration loaded", "path", configPath,
		"log_level", cfg.App.LogLevel, "log_file", cfg.App.LogFile,
		"storage_driver", cfg.Storage.Driver, "storage_path", cfg.Storage.Path)
	logger.Info("display time zone", "zone", zoneName, "source", zoneSource)

	// The panel writes its changes back into this file, and a read-only
	// mount makes them vanish on the next restart. Say so once at startup:
	// an operator should not discover a lost edit as a surprise.
	if err := config.CheckWritable(configPath); err != nil {
		logger.Warn("configuration file is not writable: panel changes will not survive a restart",
			"path", configPath, "error", err)
	}

	// The database is created and migrated on first startup. Close it only
	// after all workers have stopped.
	// Message-id assignments are read from inside store transactions
	// (see internal/storage/sqlite/msgid.go), so the store persists new
	// ones behind the caller and reports failures here.
	store, migration, err := sqlite.Open(cfg.Storage.Path, sqlite.WithMessageIDLog(logger.Warn))
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer store.Close()

	if migration.From == 0 {
		logger.Info("database initialized", "schema_version", migration.To)
		// First run: the zone this installation displays becomes an
		// explicit choice on disk instead of a property of whichever host
		// it happened to start on. An existing key is never rewritten.
		if strings.TrimSpace(cfg.App.Timezone) == "" {
			if written, err := config.PinTimezoneIfAbsent(configPath, zoneName); err != nil {
				logger.Warn("could not pin the display time zone in the configuration file",
					"path", configPath, "zone", zoneName, "error", err)
			} else if written {
				logger.Info("display time zone pinned in the configuration file",
					"path", configPath, "zone", zoneName)
			}
		}
	} else if migration.To > migration.From {
		logger.Info("database migrated", "from", migration.From, "to", migration.To)
	}

	// Wire durable message ids: an id an operator already cited must not
	// change when the process restarts.
	core.SetMessageIDStore(store, logger.Warn)

	ingester := ingest.NewIngester(store, logger, met)

	// Build the plugin manager from the YAML plugin configuration. Unknown
	// types, duplicate IDs and malformed plugin configs fail here, before
	// any worker starts.
	registry := plugin.NewRegistry()

	// The APRS hub merges every APRS backend (aprs-inet now, aprs-radio
	// later) into one station state; plugins and actions receive it at
	// registration time.
	hub, err := aprs.NewHub(aprs.HubConfig{
		Enabled:               cfg.APRS.Enabled,
		Callsign:              cfg.APRS.Callsign,
		Name:                  cfg.APRS.Name,
		Icon:                  cfg.APRS.Icon,
		GridSquare:            cfg.APRS.GridSquare,
		Latitude:              cfg.APRS.Latitude,
		Longitude:             cfg.APRS.Longitude,
		RadiusKM:              cfg.APRS.RadiusKM,
		AreaLatitude:          cfg.APRS.AreaLatitude,
		AreaLongitude:         cfg.APRS.AreaLongitude,
		AreaRadiusKM:          cfg.APRS.AreaRadiusKM,
		StationTTL:            cfg.APRS.StationTTL,
		BulletinTTL:           cfg.APRS.BulletinTTL,
		ExcludeInfrastructure: cfg.APRS.ExcludeInfrastructure,
		RouteMessages:         cfg.APRS.RouteMessages,
		Version:               resolvedVersion, MessageRecorder: store}, logger)
	if err != nil {
		return fmt.Errorf("configure aprs hub: %w", err)
	}
	// The installation banner answers unknown slash commands on the radio
	// CLI and rides the periodic emcom presence beacon.
	identity := fmt.Sprintf("WarnFlux v%s - %s - %s",
		resolvedVersion, cfg.Web.Header1, publicAddress(cfg.Web.Domain, cfg.Web.BasePath))

	// The Meshtastic hub owns the Companion serial session to the Heltec
	// node; the source plugin, the meshtastic action and the admin page
	// share it. History is persisted like APRS messages.
	meshtasticHub, err := meshtastic.NewHub(meshtastic.Config{
		Enabled:              cfg.Meshtastic.Enabled,
		Device:               cfg.Meshtastic.Device,
		Transport:            cfg.Meshtastic.Transport,
		Host:                 cfg.Meshtastic.Host,
		Baud:                 cfg.Meshtastic.Baud,
		RouteMessages:        cfg.Meshtastic.RouteMessages,
		NodeTTL:              cfg.Meshtastic.NodeTTL,
		EmcomChannel:         cfg.Meshtastic.EmcomChannel,
		WatchChannel:         cfg.Meshtastic.WatchChannel,
		EmcomAt:              cfg.Meshtastic.EmcomAt,
		EmcomInterval:        cfg.Meshtastic.EmcomInterval,
		EmcomHazardsInterval: cfg.Meshtastic.EmcomHazardsInterval,
		EmcomIdentity:        identity,
		EmcomSite:            publicSite(cfg.Web.Domain, cfg.Web.BasePath),
		PinUserNodes:         cfg.Meshtastic.PinUserNodes,
		PinInterval:          cfg.Meshtastic.PinUserNodesInterval,
		TrafficMirror: meshtastic.MirrorConfig{
			WebhookURL:    cfg.Meshtastic.TrafficMirror.WebhookURL,
			Username:      cfg.Meshtastic.TrafficMirror.Username,
			Channel:       cfg.Meshtastic.TrafficMirror.Channel,
			IncludeSystem: cfg.Meshtastic.TrafficMirror.IncludeSystem,
		},
		TrafficMirrors: mirrorConfigs(cfg),
	}, logger)
	if err != nil {
		return fmt.Errorf("configure meshtastic hub: %w", err)
	}
	meshtasticHub.SetRecorder(store)
	// The GSM hub owns the serial AT session to the cellular modem;
	// history lands in the same SQLite store as APRS/Meshtastic. SMS
	// commands and replies use the same shared interpreter and event
	// pipeline as the other channels (wired further below).
	gsmHub := gsm.NewHub(gsm.Config{
		Enabled: cfg.GSM.Enabled,
		Device:  cfg.GSM.Device,
	}, store, logger)
	// Hardware preflight: a device the configuration promises but the host
	// does not have must never stop the station — it is logged once and
	// listed on the panel's health card, and the probe keeps running so a
	// device plugged in later clears its own finding.
	preflightMon := preflight.New(logger)
	if cfg.GSM.Enabled {
		// gsm.device may be a list (the modem's interfaces rotate), so the probe
		// is satisfied by ANY of the paths existing — the same rule the hub uses.
		preflightMon.Add("gsm.modem", preflight.SeverityBad, preflight.DevicePaths(cfg.GSM.Device))
	}
	if cfg.Meshtastic.Enabled && !strings.EqualFold(cfg.Meshtastic.Transport, "tcp") {
		preflightMon.Add("meshtastic.device", preflight.SeverityBad, preflight.DevicePaths(cfg.Meshtastic.Device))
	}
	// The heard-node directory persists in SQLite so restarts and quiet
	// periods do not empty the node list.
	meshtasticHub.SetNodeStore(store)
	// The nodes registered in the user directory are pinned as FAVORITES on
	// the radio: the firmware never evicts a favorite from its node database,
	// so the public key a direct message is encrypted with survives a full
	// node table and a node-db reset. A node whose key was evicted can only
	// be messaged after it announces itself again (see the plugin README).
	// The ledger of the stars this station set lets the pass take one back
	// when its owner leaves the directory, without touching a star the
	// operator tapped on the device.
	meshtasticHub.SetFavoriteStore(store)
	meshtasticHub.SetUserNodes(func() ([]uint32, error) {
		owners, err := store.MeshtasticOwners()
		if err != nil {
			// The hub keeps the last known pins: a directory it cannot
			// read must never look like an empty one.
			return nil, err
		}
		out := make([]uint32, 0, len(owners))
		for id := range owners {
			n, err := strconv.ParseUint(strings.TrimPrefix(strings.TrimSpace(id), "!"), 16, 32)
			if err != nil || n == 0 {
				continue
			}
			out = append(out, uint32(n))
		}
		return out, nil
	})
	// Meshtastic direct-message routing trusts registered operators: the
	// sender's node id (8 hex) must belong to a user's registered mesh
	// node list. Without the gate no mesh message becomes a hazard event.
	meshtasticHub.SetSenderGate(func(id string) string {
		owners, err := store.MeshtasticOwners()
		if err != nil {
			logger.Warn("meshtastic: sender allow-list load failed", "error", err)
			return ""
		}
		return owners[id]
	})
	// APRS message routing only trusts registered operators: the sender's
	// base callsign (SSID-insensitive) must appear on a user's APRS
	// callsign list. Without the gate no message becomes a hazard event.
	hub.SetSenderGate(func(base string) bool {
		calls, err := store.AllAPRSCallsigns()
		if err != nil {
			logger.Warn("aprs: sender allow-list load failed", "error", err)
			return false
		}
		for _, c := range calls {
			if c == base {
				return true
			}
		}
		return false
	})
	// The owner resolver feeds per-user command authorization (e.g. the
	// /emcom network gate): base callsign -> directory username.
	hub.SetSenderOwner(func(base string) string {
		owners, err := store.APRSCallsignOwners()
		if err != nil {
			logger.Warn("aprs: sender owner lookup failed", "error", err)
			return ""
		}
		for callsign, username := range owners {
			ownerBase := callsign
			if i := strings.IndexByte(ownerBase, '-'); i >= 0 {
				ownerBase = ownerBase[:i]
			}
			if ownerBase == base {
				return username
			}
		}
		return ""
	})

	// GSM SMS routing trusts registered operators exactly like the radio
	// channels: the sender's phone number must belong to a user's
	// registered phone field. Without the gate no SMS can run
	// restricted commands or raise alarms.
	gsmHub.SetSenderGate(func(phone string) string {
		owners, err := store.PhoneOwners()
		if err != nil {
			logger.Warn("gsm: sender allow-list load failed", "error", err)
			return ""
		}
		return owners[gsm.CanonicalNumberKey(phone)]
	})

	// The shared radio CLI: /help lists the commands, /alert raises the
	// debug alarm; APRS messages, Meshtastic direct messages and SMS
	// all answer through the same interpreter. Unknown slash messages
	// answer with the installation banner.
	radioCLI := radiocli.New(identity)
	hub.SetCLI(radioCLI)
	meshtasticHub.SetCLI(radioCLI)
	gsmHub.SetCLI(radioCLI)

	if err := plugins.RegisterBuiltins(registry, hub, meshtasticHub); err != nil {
		return fmt.Errorf("register built-in plugins: %w", err)
	}
	// Per-alert notification audit trail: the routing engine, the action
	// workers and TrailAware outputs (the MQTT event stream) record why
	// each alert was or was not delivered; the web UI serves it on
	// /notifications. Created before the manager so outputs receive it.
	trails := trail.NewRecorder(trail.DefaultMaxTrails)
	manager, err := plugin.NewManager(registry, cfg.Sources, cfg.Outputs,
		ingester.Ingest, ingester.Expire, store, plugin.ManagerOptions{
			ExpirationInterval: cfg.App.ExpirationInterval,
			ChangeRetention:    cfg.App.ChangeRetention,
			EventRetention:     cfg.App.EventRetention,
			Version:            resolvedVersion,
			TrailRecorder:      trails,
		}, logger)
	if err != nil {
		return fmt.Errorf("configure plugins: %w", err)
	}

	// Cursor lifecycle: create a cursor for every enabled output before any
	// worker starts (new outputs replay the retained journal from 0) and
	// drop cursors of outputs that are no longer configured, so cleanup and
	// pending stats always operate on the authoritative set of outputs.
	var enabledOutputs []storage.OutputRef
	for _, o := range cfg.Outputs {
		if o.Enabled {
			enabledOutputs = append(enabledOutputs, storage.OutputRef{ID: o.ID, Type: o.Type})
		}
	}
	if err := store.SyncOutputs(context.Background(), enabledOutputs); err != nil {
		return fmt.Errorf("sync output cursors: %w", err)
	}

	// Dispatch subsystem: one canonical bounded ingress plus the mirrored
	// retained MQTT state (per receiver, never persisted). The ingress
	// gets the durable inbox: acceptance is persisted before routing, so
	// a full queue or a crash no longer loses accepted events.
	ingress := dispatch.NewIngress(cfg.Dispatch.QueueSize)
	ingress.SetInboxWriteTimeout(cfg.Dispatch.InboxWriteTimeout)
	ingress.SetInbox(store)
	mirror := state.New()
	// The active hazards from the dispatch state mirror, most severe
	// first (Snapshot sorts them), one Zulu-windowed line per hazard.
	// The hourly emcom-channel digest speaks severe-and-above only —
	// pushing every minor road-works entry onto the mesh would drown
	// the channel in noise. The /hazard command keeps the full list
	// (an operator explicitly asked for it).
	hazardSource := func() []meshtastic.ActiveHazard {
		return hazardsFromMirror(mirror, "")
	}
	// The periodic status line posts COUNTERS: severe-and-above hazards
	// already went out as their own alerts (a list here would duplicate
	// them on the air), so it reports how many are above the alert bar
	// and how many sit below it, plus where the details live.
	meshtasticHub.SetHazardSummarySource(func() meshtastic.HazardSummary {
		return hazardSummaryFromMirror(mirror)
	})
	// /hazard: a public command — every active hazard, one Zulu-windowed
	// line each (the same form the hourly digest broadcasts). The
	// channels split the reply into one message per line.
	radioCLI.Register("hazard", "active messages", func(string, radiocli.Sender) radiocli.Result {
		return radiocli.Result{Handled: true, Reply: hazardsForRadio(hazardSource())}
	})
	// /ping: a public command — proof the station is alive, answered to
	// anybody on any channel: version plus uptime, short enough for the
	// APRS frame.
	radioCLI.Register("ping", "station alive", func(string, radiocli.Sender) radiocli.Result {
		return radiocli.Result{Handled: true, Reply: pingForRadio(resolvedVersion)}
	})
	// /weather: a public command — the region average of every current
	// weather reading (APRS stations + internet providers, gross errors
	// rejected) plus the averaged forecast when one is held. Built for
	// EMCOM: it scales from many sources down to a single station.
	radioCLI.Register("weather", "weather", func(string, radiocli.Sender) radiocli.Result {
		return radiocli.Result{Handled: true, Reply: weatherForRadio(hub, mirror, time.Now()).Text()}
	})
	// /alert: authorized operators raise a severe hazard straight from
	// the radio — "severe alert with the information", default 4-hour
	// expiry, distributed through the standard routing matrix.
	radioCLI.RegisterRestricted("alert", "alert", func(args string, _ radiocli.Sender) radiocli.Result {
		headline := strings.TrimSpace(args)
		if headline == "" {
			return radiocli.Result{Handled: true, Reply: "Missing parameter: /alert <text>"}
		}
		return radiocli.Result{
			Handled: true,
			Alert:   &radiocli.AlertSpec{Headline: headline, TTL: radioAlertTTL},
			Reply:   "OK: alert raised",
		}
	})
	// /emcom: operators who belong to a group assigned to the network
	// (or the admin) move it to a readiness level straight from the
	// radio — the same state, audit trail and routing as the panel.
	// Bound to the web server's EMCOM service after web.New below (one
	// source of truth).
	var emcomRadio func(args string, sender radiocli.Sender) radiocli.Result
	radioCLI.RegisterRestricted("emcom", "EMCOM network level: /emcom <id> <0-3>", func(args string, sender radiocli.Sender) radiocli.Result {
		if emcomRadio == nil {
			return radiocli.Result{Handled: true, Reply: "EMCOM unavailable"}
		}
		return emcomRadio(args, sender)
	})

	// LOCAL-FIRST source pipeline: every journal change (ingest or
	// expiration) is dispatched into the local ingress directly — SQLite
	// + radio suffice, no broker round-trip. The store committed the
	// change's inbox row in the same transaction as the journal record,
	// so the live enqueue reuses it (never writes a second row) and a
	// crash between the commit and the dispatch is healed by inbox
	// recovery. The MQTT output keeps syncing the same change to the
	// broker for other instances.
	ingester.SetDispatchSink(func(change core.EventChange, inboxID int64) {
		dispatchLocalChange(ingress, logger, change, inboxID)
	})

	// Inbound MQTT traffic ring buffer: every frame the receivers ingest
	// lands here and is served by the web UI's /traffic viewer.
	traffic := mqttreceiver.NewTrafficBuffer(mqttreceiver.DefaultTrafficEntries)

	// ActionPlugins: explicit routing only. Unknown types fail here, before
	// any worker starts (even for disabled entries).
	actionRegistry := action.NewRegistry()
	if err := actions.RegisterAll(actionRegistry, hub, meshtasticHub, gsmHub); err != nil {
		return fmt.Errorf("register built-in actions: %w", err)
	}
	actionsMgr, err := action.NewManager(cfg.Actions, actionRegistry, logger, trails, met)
	if err != nil {
		return fmt.Errorf("configure actions: %w", err)
	}
	// Durable delivery: the action workers claim jobs from SQLite
	// (payload, recipients, attempts, next-attempt deadline) and record
	// the result after each execution, so a restart never loses a
	// queued notification.
	actionsMgr.SetDeliveryStore(store)
	// Staleness oracle consulted directly before transmission, for
	// every job including stand-down notices (see action.NewLifecycleGate
	// for the version rule).
	actionsMgr.SetDeliveryGate(action.NewLifecycleGate(store, logger))
	// Recovery sweep for the async-failure ledger: a crash between the
	// failure-marker write and the job re-arm (pre-atomic versions, or
	// any future split) would leave an accepted job with a durable
	// marker — re-arm it now, so the retry runs within the attempt
	// budget. The atomic recorder path (RecordMeshFailureAndRequeue)
	// can no longer create that state, this is the safety net.
	if n, err := store.RequeueMarkedDeliveries(context.Background(), time.Now()); err != nil {
		logger.Warn("actions: marked-delivery recovery failed", "error", err)
	} else if n > 0 {
		logger.Info("actions: marked deliveries re-armed after restart", "jobs", n)
	}

	// MQTT receivers: independent input clients (never the publisher).
	// Construction failures are fatal; connection failures are not.
	receivers, err := mqttreceiver.NewManager(cfg.Dispatch.Receivers, mirror, ingress, logger, traffic)
	if err != nil {
		return fmt.Errorf("configure mqtt receivers: %w", err)
	}

	// The APRS hub publishes its station/packet/message feeds through the
	// first connected WarnFlux receiver (same broker, same topic prefix);
	// routed message events also dispatch locally first.
	hub.SetSink(&aprsManagerSink{mgmt: receivers, ingress: ingress, logger: logger})

	// /alert confirms what the LOCAL pipeline accepted:
	// durable (inbox row), emergency (RAM-only fallback) or rejection.
	// The broker publish is only the asynchronous sync copy — its
	// failure never downgrades a durably accepted local event, and a
	// locally rejected event never syncs.
	eventAcceptor := func(payload []byte) dispatch.Acceptance {
		acc := dispatchLocalEvent(ingress, logger, payload)
		if acc == dispatch.Rejected {
			return acc
		}
		if err := receivers.PublishRaw("events", false, payload); err != nil && logger != nil {
			logger.Warn("command event broker sync failed (local acceptance unaffected)", "error", err)
		}
		return acc
	}
	hub.SetEventAcceptor(eventAcceptor)

	// Restart-proof command registry: the durable anchor row (written
	// transactionally with the inbox acceptance) holds the lifecycle
	// times AND the recorded result of a previously accepted command.
	// The events table is the provider-ingest registry — radio command
	// acceptance never writes it — so it is consulted first for legacy
	// anchors and the command registry follows. A stored result proves
	// the job executed before: the hub replays it instead of executing
	// the command again, and the original TTL is recovered.
	eventTimes := func(ctx context.Context, key string) (time.Time, time.Time, string, bool) {
		if eff, exp, ok, err := store.EventTimes(ctx, key); err == nil && ok {
			return eff, exp, "", true
		} else if err != nil && logger != nil {
			logger.Debug("radio event times lookup failed", "key", key, "error", err)
		}
		eff, exp, result, ok, err := store.CommandTimes(ctx, key)
		if err != nil && logger != nil {
			logger.Debug("radio command registry lookup failed", "key", key, "error", err)
		}
		return eff, exp, result, ok
	}
	hub.SetEventTimesResolver(eventTimes)
	meshtasticHub.SetEventTimesResolver(eventTimes)
	gsmHub.SetEventTimesResolver(eventTimes)
	gsmHub.SetEventAcceptor(eventAcceptor)

	// GSM rx/tx SMS messages feed the broker as non-retained documents
	// on gsm/messages, mirroring the APRS and Meshtastic message feeds.
	gsmHub.SetMessageSink(func(ctx context.Context, topic string, retained bool, payload []byte) error {
		return receivers.PublishRaw(topic, retained, payload)
	})

	// Heard Meshtastic nodes feed the broker as retained station documents
	// under meshtastic/stations/<key12>; expired nodes are tombstoned.
	meshtasticHub.SetStationSink(func(ctx context.Context, topic string, retained bool, payload []byte) error {
		return receivers.PublishRaw(topic, retained, payload)
	})

	// Meshtastic rx/tx messages feed the broker as non-retained documents
	// on meshtastic/messages, mirroring the APRS message feed.
	meshtasticHub.SetMessageSink(func(ctx context.Context, topic string, retained bool, payload []byte) error {
		return receivers.PublishRaw(topic, retained, payload)
	})

	// Meshtastic direct messages from registered operators feed the alarm
	// pipeline: canonical /events documents on the events stream. They
	// dispatch locally FIRST (durable inbox, no broker dependency); the
	// broker publish is the asynchronous sync copy for other instances.
	meshtasticHub.SetEventSink(func(ctx context.Context, topic string, retained bool, payload []byte) error {
		dispatchLocalEvent(ingress, logger, payload)
		return receivers.PublishRaw(topic, retained, payload)
	})

	// /alert confirmations track the local acceptance exactly
	// like APRS.
	meshtasticHub.SetEventAcceptor(eventAcceptor)

	// APRS weather stations feed the canonical weather pipeline: every
	// decoded weather report becomes a retained info/<prefix> topic and a
	// dashboard card, exactly like the openmeteo source's snapshots.
	hub.SetWeatherSink(func(ctx context.Context, rep aprs.WeatherReport) error {
		msg, err := rep.ToInformation()
		if err != nil {
			return err
		}
		return manager.EmitInformation(ctx, "aprs", msg)
	})

	// Public HTTP ingest endpoints: API-key-protected publishers. Each
	// enabled instance accepts hazard messages and publishes them to the
	// main broker (inherited from the first enabled mqtt output unless
	// the instance overrides it), where the receiver/routing flow picks
	// them up. A failed initial broker connect is non-fatal: the endpoint
	// answers 503 until paho's background reconnects succeed.
	var mainBroker config.IngestHTTP
	for _, o := range cfg.Outputs {
		if o.Enabled && o.Type == "mqtt" && o.Config != nil {
			var mc mqttout.Config
			if err := o.Config.Decode(&mc); err == nil {
				mainBroker = config.IngestHTTP{
					Broker:       mc.Broker,
					ClientID:     mc.ClientID,
					Username:     mc.Username,
					Password:     mc.Password,
					PasswordFile: mc.PasswordFile,
					TopicPrefix:  mc.TopicPrefix,
				}
			}
			break
		}
	}

	var ingestInstances []*ingesthttp.Instance
	ingestHandlers := make(map[string]http.Handler)
	for _, ing := range cfg.IngestHTTP {
		if !ing.Enabled {
			// A deliberately disabled input answers with an explicit
			// error instead of a misleading 404.
			ingestHandlers[ing.ID] = ingesthttp.Disabled(logger)
			continue
		}
		ing = ingesthttp.Resolve(ing, mainBroker)
		if ing.Broker == "" {
			return fmt.Errorf("configure ingest_http %q: no broker configured and no enabled mqtt output to inherit one from", ing.ID)
		}
		if ing.ClientID == mainBroker.ClientID {
			logger.Warn("ingest_http: client_id equals the mqtt output client_id; the two connections will kick each other off the broker",
				"instance", ing.ID)
		}
		inst, err := ingesthttp.New(ing, logger)
		if err != nil {
			return fmt.Errorf("configure ingest_http %q: %w", ing.ID, err)
		}
		// LOCAL-FIRST: the endpoint dispatches into the durable inbox
		// before any broker I/O, so the MQTT publish mask can never
		// lose an accepted message. The durable outbox records the
		// broker publication before the 202, so a disconnected broker
		// neither rejects the request nor loses its cross-instance
		// sync.
		inst.SetIngress(ingress)
		inst.SetOutbox(store)
		// Atomic acceptance (P1): the inbox row, the lifecycle record
		// and the outbox row commit in ONE transaction before the event
		// is handed to the routing worker — a rejected commit accepts
		// nothing, and a crash can never leave an accepted local
		// notification without its MQTT sync.
		inst.SetAcceptor(store)
		// Builder-mode identity: stamp the persistent instance UUID and
		// a monotonic version onto every builder event so the routing
		// engine records them in the lifecycle ledger and the delivery
		// gate blocks jobs a later cancellation supersedes. A missing
		// ID (read failure) degrades to the legacy publisher-less form.
		if pid, err := store.InstanceID(context.Background()); err != nil {
			logger.Warn("ingest_http: publisher id unavailable; builder events run without lifecycle versioning",
				"instance", ing.ID, "error", err)
		} else {
			inst.SetPublisherID(pid)
		}
		if err := inst.Start(); err != nil {
			logger.Warn("ingest_http: initial broker connect failed (requests are accepted locally and synced once the broker returns)",
				"instance", ing.ID, "error", err)
		}
		ingestInstances = append(ingestInstances, inst)
		ingestHandlers[ing.ID] = inst
	}
	defer func() {
		for _, inst := range ingestInstances {
			inst.Close()
		}
	}()

	// Authenticated web UI. The listening socket is created before the
	// application declares readiness (bind failure is startup-critical).
	var webSrv *web.Server
	if cfg.Web.Enabled {
		// The admin user is the web auth account: it exists in the users
		// table as the read-only first row, and its stored password is
		// synced to the YAML/secret value so the directory always matches
		// the config.
		adminPassword := cfg.Web.Auth.Password
		if cfg.Web.Auth.PasswordFile != "" {
			data, err := os.ReadFile(cfg.Web.Auth.PasswordFile)
			if err != nil {
				return fmt.Errorf("web: read auth.password_file: %w", err)
			}
			adminPassword = strings.TrimRight(string(data), "\r\n")
		}
		if err := store.EnsureAdminUser(cfg.Web.Auth.Username, adminPassword); err != nil {
			logger.Warn("web: ensure admin user failed", "error", err)
		}
		webSrv, err = web.New(cfg.Web, mirror, receivers, receivers, manager, actionsMgr, hub, meshtasticHub, gsmHub, ingress, logger, resolvedVersion, commit, store, store, store, store, store, ingestHandlers, logs, traffic, trails, met)
		if err != nil {
			return fmt.Errorf("configure web: %w", err)
		}
		// Panel switches are written back to the YAML file so they
		// survive restarts.
		webSrv.SetConfigFile(configPath)
		// The Help manual lists exactly the commands the interpreter
		// answers (one source of truth, nothing to keep in sync).
		webSrv.SetRadioCLI(radioCLI)
		// Messages the radio could not take wait in the panel's queue and leave
		// as soon as the device is back (the flusher runs until shutdown).
		webSrv.SetMeshOutbox(store)
		// The health card answers "why is SMS dead?" without the log.
		webSrv.SetHardwareProbe(preflightMon)
		// The same card says where the station's time comes from: the
		// discipline process publishes every pass, the panel only reads it.
		if cfg.TimeSync.Enabled {
			statusPath, maxAge := cfg.TimeSync.StatusFile, 2*cfg.TimeSync.Interval
			webSrv.SetClockHealth(func() *health.Clock {
				clk := &health.Clock{Enabled: true, MaxAge: maxAge}
				st, err := timesync.LoadStatus(statusPath)
				if err != nil {
					clk.LastError = "status file: " + err.Error()
					return clk
				}
				clk.Source, clk.OffsetMS = st.Source, st.OffsetMS
				clk.Stepped, clk.At, clk.LastError = st.Stepped, st.At, st.LastError
				return clk
			})
		}
		// Human-facing timestamps ride the RESOLVED display zone (the
		// configured name, else the detected host zone, else UTC): a
		// container without app.timezone would otherwise render UTC
		// without saying so.
		webSrv.SetTimezone(zoneLoc)
		// Radio channels (APRS, Meshtastic, SMS) share the panel's EMCOM
		// transition logic through the /emcom command. The sender's
		// directory username drives the per-network authorization.
		emcomRadio = func(args string, sender radiocli.Sender) radiocli.Result {
			return webSrv.RadioEmcom(args, sender.Name)
		}
		// Low-disk alarm: the health page and /metrics report the free
		// space against storage.min_free_mb (0 disables the alarm).
		webSrv.SetStorageAlarm(cfg.Storage.MinFreeMB * 1024 * 1024)
		// Broker resync: after every receiver (re)connect the panel's
		// local-first state (communications, EMCOM networks) is
		// republished, so broker outages never lose it permanently.
		receivers.SetResync(func() {
			go webSrv.SyncBrokerState()
		})
		// Password-reset emails ride the first enabled smtp action's
		// configuration; without one the self-service flow degrades to
		// "contact an administrator".
		for _, a := range cfg.Actions {
			if !a.Enabled || a.Type != smtp.Type || a.Config == nil {
				continue
			}
			var sc smtp.Config
			if err := a.Config.Decode(&sc); err == nil {
				webSrv.SetPasswordResetMailer(func(to, subject, text string) error {
					// The send must not outlive the request that asked
					// for it: a server that stops answering would
					// otherwise hold the handler for good. The context
					// is deliberately not the request's own — the mail
					// still goes out when the browser is gone.
					ctx, cancel := context.WithTimeout(context.Background(), resetMailTimeout)
					defer cancel()
					return smtp.Direct(ctx, sc, []string{to}, subject, text)
				})
			}
			break
		}
		if err := webSrv.Bind(); err != nil {
			return err
		}
	}

	// Phase 2 — runtime. From here on, provider failures are isolated by
	// the plugin framework instead of terminating the process.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// One heartbeat row a minute: the dashboard's seven-day strip is built from
	// these, so "was the station working last Tuesday?" has an answer without a
	// journal dive. Started before the servers so the first minute is recorded.
	go webSrv.RunHeartbeat(context.Background())
	go webSrv.RunMeshOutbox(context.Background())
	defer stop()

	// Mobile APRS stations crossing the operational range announce on
	// the meshtastic group channel (the emcom channel — only when one
	// is configured). The watcher starts with a silent baseline and
	// announces transitions afterwards, debounced against edge
	// flapping. The Config-page "APRS station announcements" switch
	// mutes the transmission without stopping the watcher.
	if hub != nil && meshtasticHub.Enabled() && cfg.Meshtastic.EmcomChannel > 0 {
		presence := aprspresence.New(aprspresence.Options{
			Channel: cfg.Meshtastic.EmcomChannel,
			Send: func(ctx context.Context, text string) error {
				if !meshtastic.StationAlerts() {
					return nil
				}
				return meshtasticHub.SendChannelText(ctx, cfg.Meshtastic.EmcomChannel, text, "system")
			},
			Stations: hub.Stations,
			Lat:      hub.AreaLat(),
			Lon:      hub.AreaLon(),
			RadiusKM: hub.AreaRadius(),
			Logger:   logger,
		})
		go presence.Run(ctx)
	}

	// Daily admin status mail: one branded message a day describing what the
	// station did in the last 24 hours and which services are healthy. It
	// rides the first enabled smtp action's configuration, exactly like the
	// password-reset mail, and is armed for its anchor time on every run.
	startAdminDigest(ctx, cfg, store, manager, resolvedVersion, commit, zoneName, webSrv, logger)

	// Durable HTTP-ingest broker sync: each endpoint's outbox worker
	// publishes the accepted payloads whenever its broker connection is
	// up (mask applied at publish time), so the endpoints accept locally
	// regardless of the broker state.
	for _, inst := range ingestInstances {
		go inst.RunOutbox(ctx)
	}

	// Startup order: action workers → receivers → Router core → HTTP.
	// The offline-mode switch rides on top: the startup state comes from
	// web.offline_mode and the admin Config page toggles it at runtime.
	// Applying it BEFORE Start means internet sources never even start
	// while the station is offline.
	if cfg.Web.OfflineMode {
		manager.SetOffline(true)
		actionsMgr.SetOffline(true)
	}
	if webSrv != nil {
		webSrv.SetOfflineHandler(func(on bool) {
			manager.SetOffline(on)
			actionsMgr.SetOffline(on)
		})
	}
	actionsMgr.Start(ctx)
	receivers.StartAll()
	// Restore heard Meshtastic nodes from the retained broker documents, so
	// the station list survives restarts the same way the APRS retained
	// station state does. Bounded retries until a receiver connects.
	go seedMeshtasticStations(ctx, meshtasticHub, receivers, cfg, logger)
	if hub.Enabled() {
		hub.Start(ctx)
	}
	if gsmHub.Enabled() {
		gsmHub.Start(ctx)
	}
	go preflightMon.Run(ctx)

	// Discord direct-message commands: an operator writes the same slash
	// commands the radio channels take in a PRIVATE message to the bot
	// and the station answers there. Wired exactly like the radio
	// channels — the shared CLI, the sender gate resolving the author's
	// Discord id to a directory user (restricted commands run for those
	// senders only) and the same /events acceptor for /alert. The
	// listener needs the privileged Message Content intent; without it it
	// logs what to enable in the Developer Portal and waits.
	var discordNotices []discordaction.Notifier
	for _, st := range actionsMgr.Statuses() {
		if st.Type != discordaction.Type || !st.Enabled {
			continue
		}
		p, ok := actionsMgr.Plugin(st.ID)
		if !ok {
			continue
		}
		// The periodic notices ride the webhook channel alone (they are
		// never sent to a person), so they need no bot token at all.
		if notifier, ok := discordaction.NotifierOf(p); ok {
			notifier.ConfigureNotices(discordaction.NoticesConfig{
				Identity: identity,
				Site:     publicSite(cfg.Web.Domain, cfg.Web.BasePath),
				Uptime:   func() string { return formatUptime(time.Since(processStart)) },
				Summary:  func() discordaction.HazardSummary { return discordSummaryFromMirror(mirror) },
			})
			discordNotices = append(discordNotices, notifier)
			go notifier.RunNotices(ctx)
		}
		dms, ok := discordaction.DMCommanderOf(p)
		if !ok {
			continue
		}
		dms.ConfigureDMs(radioCLI, func(userID string) string {
			owners, err := store.DiscordOwners()
			if err != nil {
				logger.Warn("discord: sender allow-list load failed", "error", err)
				return ""
			}
			return owners[userID]
		}, eventAcceptor, eventTimes)
		go dms.RunDMs(ctx)
	}

	// Config page, cadence and polling sections: the panel moves the
	// periodic lines of both channels at runtime and edits the ranges the
	// plugins accept — the registry is the single source of those bounds.
	if webSrv != nil {
		webSrv.SetPollBounds(registry.SourcePollBounds)
		webSrv.SetNoticesCadence(func(hazards, uptime time.Duration, uptimeAt string) {
			for _, n := range discordNotices {
				n.SetCadence(hazards, uptime, uptimeAt)
			}
		})
	}

	// Group routing rule engine: the consumer of the dispatch ingress. It
	// evaluates every hazard transition against the group rules (severity
	// threshold + assigned actions/outputs) with periodic rule reloads.
	routingCtx, cancelRouting := context.WithCancel(ctx)
	defer cancelRouting()
	ruleEngine := routing.New(store, actionsMgr, logger, action.AppInfo{
		Version:  resolvedVersion,
		Header1:  cfg.Web.Header1,
		Domain:   cfg.Web.Domain,
		BasePath: cfg.Web.BasePath,
		RepoURL:  appinfo.RepoURL,
		Timezone: zoneName,
	}, trails, met)
	// Broadcast channels (APRS, EMCOM group posts) follow the system
	// notification language; the admin Config page switches it live.
	if webSrv != nil {
		ruleEngine.SetSystemLang(func() string { return webSrv.SystemLanguage() })
	}
	ruleEngine.SetInbox(store)
	var routingWG sync.WaitGroup
	routingWG.Add(1)
	go func() {
		defer routingWG.Done()
		ruleEngine.Run(routingCtx, ingress.Events())
	}()

	// A source switched off (or removed from the configuration) never
	// publishes again, so its active events are withdrawn once here —
	// otherwise they stay "live" on the panel and the public page until their
	// own expiry, which for road works is months away.
	withdrawDisabledSources(ctx, store, store, cfg.Sources, logger)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		manager.Run(ctx)
	}()

	// Durable action-fire ledger maintenance: the validity policy ends
	// queued jobs that provably cannot be sent any more (event expired, or
	// superseded by a newer version of the same event) so they stop being
	// pending even when no worker runs, and COMPLETED delivery history older
	// than the configured retention is pruned — at startup and then hourly.
	// Pending jobs that may still be sent (saved, running, a live retry)
	// never age out. A negative retention disables only the pruning.
	//
	// The window and the low-disk threshold are live: the Config page
	// tunes them and the loops read the current setting on every pass, so
	// a change needs no restart (the loops always run, a disabled cleanup
	// is simply a zero window).
	notificationRetention := &atomic.Int64{}
	notificationRetention.Store(int64(cfg.App.NotificationRetention))
	inboxRetention := &atomic.Int64{}
	inboxRetention.Store(int64(cfg.Dispatch.InboxRetention))
	storageMinFreeMB := &atomic.Int64{}
	storageMinFreeMB.Store(cfg.Storage.MinFreeMB)
	{
		wg.Add(1)
		go func() {
			defer wg.Done()
			prune := func() {
				now := time.Now()
				// Validity policy, independent of the workers: a queued job
				// whose event provably cannot be delivered any more (its
				// authoritative expiry passed, or a newer version of the same
				// event superseded it) is ended here and audited. Without
				// this the decision lived only in the worker, which does not
				// run in offline mode or for an action removed from the
				// configuration — such a job stayed pending forever and the
				// ordinary retention had to leave it alone.
				if n, err := store.ExpireStaleDeliveries(ctx, now); err != nil {
					logger.Warn("routing: queued delivery expiry failed", "error", err)
				} else if n > 0 {
					logger.Info("routing: queued deliveries ended (event expired)", "jobs", n)
					if err := store.RecordAudit("system", "delivery-expiry",
						fmt.Sprintf("%d queued notification jobs ended (event expired, validity policy)", n), now); err != nil {
						logger.Warn("routing: delivery expiry audit failed", "error", err)
					}
				}
				if n, err := store.TerminateSupersededDeliveries(ctx); err != nil {
					logger.Warn("routing: superseded delivery cleanup failed", "error", err)
				} else if n > 0 {
					logger.Info("routing: queued deliveries ended (superseded)", "jobs", n)
					if err := store.RecordAudit("system", "delivery-superseded",
						fmt.Sprintf("%d queued notification jobs ended (a newer version of the same event superseded them)", n), now); err != nil {
						logger.Warn("routing: superseded delivery audit failed", "error", err)
					}
				}
				// Traffic aggregates outlive the message history they
				// summarise (the daily report counts them, not the capped
				// history rows): keep them for the reporting horizon only.
				if n, err := store.PruneTrafficCounters(ctx, now.Add(-sqlite.TrafficCounterRetention)); err != nil {
					logger.Warn("storage: traffic counter prune failed", "error", err)
				} else if n > 0 {
					logger.Debug("storage: traffic counter buckets pruned", "removed", n)
				}
				// Retention removes the completed history, including the
				// jobs the validity policy just ended.
				if d := time.Duration(notificationRetention.Load()); d <= 0 {
					return
				}
				cutoff := now.Add(-time.Duration(notificationRetention.Load()))
				n, err := store.PruneActionFires(cutoff)
				if err != nil {
					logger.Warn("routing: fire ledger prune failed", "error", err)
					return
				}
				if n > 0 {
					logger.Debug("routing: fire ledger pruned (completed history)", "removed", n)
				}
			}
			prune()
			ticker := time.NewTicker(time.Hour)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					prune()
				}
			}
		}()
	}

	// Durable dispatch-inbox maintenance: ordinary retention removes ONLY
	// rows whose hazard carries an authoritative expiry that has already
	// passed — the staleness gates would suppress them anyway. Pending
	// messages (no expiry, future expiry) are never aged out by clock age
	// alone, and every removal is an explicit outcome recorded in the
	// audit log. Below the low-disk alarm threshold the cutoff shortens
	// so auxiliary data stops competing with primary storage on a full
	// card. A retention of 0 disables pruning.
	{
		wg.Add(1)
		go func() {
			defer wg.Done()
			interval := cfg.App.ExpirationInterval
			if interval <= 0 {
				interval = time.Minute
			}
			prune := func() {
				retention := time.Duration(inboxRetention.Load())
				if retention <= 0 {
					return
				}
				now := time.Now()
				cutoff := now.Add(-retention)
				minFree := storageMinFreeMB.Load() * 1024 * 1024
				lowDisk := false
				if minFree > 0 {
					if free, err := store.FreeBytes(ctx); err != nil {
						logger.Warn("storage: free space check failed", "error", err)
					} else if free < minFree {
						lowDisk = true
						short := now.Add(-dispatch.LowDiskInboxRetention)
						if short.After(cutoff) {
							cutoff = short
						}
						logger.Warn("storage: low disk space, shortening inbox retention",
							"free_mb", free/1024/1024, "min_free_mb", storageMinFreeMB.Load())
					}
				}
				n, err := store.PruneInbox(ctx, cutoff)
				if err != nil {
					logger.Warn("dispatch: inbox prune failed", "error", err)
					return
				}
				if n > 0 {
					logger.Info("dispatch: inbox pending-expiry prune",
						"dropped_expired", n, "low_disk", lowDisk)
					if err := store.RecordAudit("system", "inbox-expiry-prune",
						fmt.Sprintf("%d expired pending inbox rows removed (validity policy)", n), now); err != nil {
						logger.Warn("dispatch: inbox prune audit failed", "error", err)
					}
				}
				// Panel tombstone pruning: expired compose communications
				// and deleted EMCOM networks stop being useful once the
				// broker has seen their tombstone sync.
				if n, err := store.PruneComposeHazards(ctx, cutoff); err != nil {
					logger.Warn("compose: tombstone prune failed", "error", err)
				} else if n > 0 {
					logger.Debug("compose: tombstones pruned", "removed", n)
				}
				// Compose auto-expiry reconciliation: the AfterFunc timers
				// live only in this process, so a restart must re-apply
				// every expires_at that passed in the meantime.
				if webSrv != nil {
					if n, err := webSrv.AutoExpireCompose(ctx); err != nil {
						logger.Warn("compose: auto-expiry reconciliation failed", "error", err)
					} else if n > 0 {
						logger.Info("compose: auto-expiry reconciled", "expired", n)
					}
				}
				if n, err := store.PruneEmcomNetworks(ctx, cutoff); err != nil {
					logger.Warn("emcom: tombstone prune failed", "error", err)
				} else if n > 0 {
					logger.Debug("emcom: tombstones pruned", "removed", n)
				}
			}
			prune()
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					prune()
				}
			}
		}()
	}

	// Config page, "retention and limits" section: the panel moves the
	// windows the loops above honour, the plugin manager's journal/event
	// cleanup and the low-disk alarm at runtime.
	if webSrv != nil {
		webSrv.SetRetentionApplier(func(l web.RetentionLimits) {
			manager.SetRetention(l.Change, l.Event)
			notificationRetention.Store(int64(l.Notification))
			inboxRetention.Store(int64(l.Inbox))
			storageMinFreeMB.Store(l.MinFreeMB)
		})
	}

	// Durable APRS message history: pruned to the retention bound at
	// startup and then hourly (the store also prunes on every insert).
	{
		wg.Add(1)
		go func() {
			defer wg.Done()
			prune := func() {
				n, err := store.PruneAPRSMessages(ctx, storage.APRSMessageRetentionEntries)
				if err != nil {
					logger.Warn("aprs: message history prune failed", "error", err)
					return
				}
				if n > 0 {
					logger.Debug("aprs: message history pruned", "removed", n)
				}
			}
			prune()
			ticker := time.NewTicker(time.Hour)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					prune()
				}
			}
		}()
	}

	// Durable GSM/SMS history: pruned to the retention bound at startup
	// and then hourly (the store also prunes on every insert).
	{
		wg.Add(1)
		go func() {
			defer wg.Done()
			prune := func() {
				n, err := store.PruneGSMMessages(ctx, storage.GSMMessageRetentionEntries)
				if err != nil {
					logger.Warn("gsm: message history prune failed", "error", err)
					return
				}
				if n > 0 {
					logger.Debug("gsm: message history pruned", "removed", n)
				}
			}
			prune()
			ticker := time.NewTicker(time.Hour)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					prune()
				}
			}
		}()
	}

	// Durable visitor analytics: the store prunes on every new day, this
	// hourly sweep keeps the table at the retention bound even when no
	// new visits arrive (e.g. clock jumps).
	{
		wg.Add(1)
		go func() {
			defer wg.Done()
			prune := func() {
				n, err := store.PruneSiteVisits(ctx, storage.SiteVisitRetentionDays)
				if err != nil {
					logger.Warn("web: site visits prune failed", "error", err)
					return
				}
				if n > 0 {
					logger.Debug("web: site visits pruned", "removed", n)
				}
			}
			prune()
			ticker := time.NewTicker(time.Hour)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					prune()
				}
			}
		}()
	}

	// Durable HTTP-ingest outbox: rows the broker could not confirm for
	// longer than outboxRetention are pruned hourly, so a prolonged
	// broker outage cannot grow the database without bound. The local
	// delivery already happened; only the cross-instance sync of stale
	// requests is dropped. Still-valid rows are never pruned: beyond
	// the capacity bound appends are rejected with an explicit 503
	// until publishing drains the queue, and the fullness alarm below
	// warns before that happens.
	{
		wg.Add(1)
		go func() {
			defer wg.Done()
			prune := func() {
				n, err := store.PruneOutbox(ctx, time.Now().Add(-outboxRetention))
				if err != nil {
					logger.Warn("ingest_http: outbox prune failed", "error", err)
					return
				}
				if n > 0 {
					logger.Info("ingest_http: outbox aged rows pruned", "removed", n)
				}
				// Fullness alarm: a still-valid backlog near the bound is
				// about to turn every append into an explicit 503.
				if backlog, err := store.OutboxCount(ctx); err == nil && backlog >= storage.OutboxCapacity*9/10 {
					logger.Warn("ingest_http: outbox backlog high — still-valid rows near capacity; appends are rejected with 503 until publishing drains",
						"backlog", backlog, "capacity", storage.OutboxCapacity)
				}
				// Async-failure sweep: re-arm any accepted job whose
				// action+version still carries a failure marker (safety
				// net for the atomic recorder path).
				if n, err := store.RequeueMarkedDeliveries(ctx, time.Now()); err != nil {
					logger.Warn("actions: marked-delivery sweep failed", "error", err)
				} else if n > 0 {
					logger.Info("actions: marked deliveries re-armed", "jobs", n)
				}
			}
			prune()
			ticker := time.NewTicker(time.Hour)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					prune()
				}
			}
		}()
	}

	// Durable radio-command registry: anchors older than the retention
	// window are pruned at startup and then hourly, so the registry
	// cannot grow without bound while replays (short retransmission
	// windows) always find their anchor.
	{
		wg.Add(1)
		go func() {
			defer wg.Done()
			prune := func() {
				n, err := store.PruneCommandEvents(ctx, time.Now().Add(-commandRegistryRetention))
				if err != nil {
					logger.Warn("radio: command registry prune failed", "error", err)
					return
				}
				if n > 0 {
					logger.Debug("radio: command registry pruned", "removed", n)
				}
			}
			prune()
			ticker := time.NewTicker(time.Hour)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					prune()
				}
			}
		}()
	}

	if webSrv != nil {
		serveErr := make(chan error, 1)
		go webSrv.Serve(serveErr)
		go func() {
			select {
			case err := <-serveErr:
				logger.Error("http server failed", "error", err)
				stop()
			case <-ctx.Done():
			}
		}()
		webSrv.MarkReady()
	}
	logger.Info("ready",
		"web_enabled", cfg.Web.Enabled,
		"receivers", len(cfg.Dispatch.Receivers),
		"actions", len(cfg.Actions),
		"ingest_http", len(ingestHandlers))

	<-ctx.Done()
	logger.Info("WarnFlux stopping")

	// Shutdown order: stop HTTP state-changing work → stop receiver intake
	// → stop Router core (sources, ingestion, outputs, existing semantics)
	// → drain dispatch ingress → drain/close actions → disconnect receiver
	// clients. SQLite closes last via defer.
	if webSrv != nil {
		httpCtx, cancelHTTP := context.WithTimeout(context.Background(), httpShutdownWait)
		if err := webSrv.Shutdown(httpCtx); err != nil {
			logger.Warn("http shutdown", "error", err)
		}
		cancelHTTP()
	}

	receivers.StopIntakeAll()

	// Stop the rule engine before the ingress is drained/closed: it is the
	// ingress consumer, and no action may be submitted after the action
	// manager starts shutting down below.
	cancelRouting()
	routingWG.Wait()

	// The manager stops sources, drains ingestion and closes outputs with
	// bounded timeouts.
	wg.Wait()

	drainCtx, cancelDrain := context.WithTimeout(context.Background(), dispatchDrainWait)
	_ = ingress.Drain(drainCtx)
	cancelDrain()
	ingress.StopIntake()

	actionCtx, cancelActions := context.WithTimeout(context.Background(), actionShutdownMax)
	if err := actionsMgr.Shutdown(actionCtx); err != nil {
		logger.Error("action shutdown incomplete", "error", err)
	}
	cancelActions()

	receivers.DisconnectAll()

	logger.Info("WarnFlux stopped")
	return nil
}

// newLogger builds the application logger. Output always goes to stdout so
// Docker and systemd keep working; when app.log_file is set, output is also
// written to a rotating file of at most app.log_max_size_mb, keeping up to
// app.log_max_backups rotated copies. capture additionally receives every
// line (the in-memory ring buffer behind the /logs viewer).
func newLogger(app config.App, capture io.Writer) (*slog.Logger, io.Closer, error) {
	opts := logHandlerOptions(app.SlogLevel())
	if app.LogFile == "" {
		logger := slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, capture), opts))
		return logger, nopCloser{}, nil
	}

	// Never leave the rotated history unbounded: lumberjack deletes
	// nothing when MaxBackups is 0 and no age limit is set, so a zero value
	// (only reachable through a construction that skipped the config
	// validation) falls back to the shipped default.
	maxBackups := app.LogMaxBackups
	if maxBackups <= 0 {
		maxBackups = config.Default().App.LogMaxBackups
	}
	rotator := &lumberjack.Logger{
		Filename:   app.LogFile,
		MaxSize:    app.LogMaxSizeMB,
		MaxBackups: maxBackups,
		LocalTime:  true,
	}
	logger := slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, rotator, capture), opts))
	return logger, rotator, nil
}

// logHandlerOptions returns the option set every logger variant shares. Log
// timestamps are UTC (RFC3339 with "Z"), the way machine-readable logs are
// read: the station's display zone applies to the panel and the
// notifications, never to the log stream — a "13:01+02:00" line means
// nothing to a collector that does not know this host.
func logHandlerOptions(level slog.Level) *slog.HandlerOptions {
	return &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				if t, ok := a.Value.Any().(time.Time); ok {
					return slog.Time(slog.TimeKey, t.UTC())
				}
			}
			return a
		},
	}
}

type nopCloser struct{}

func (nopCloser) Close() error { return nil }

// runTimeSync runs the clock discipline process: the same image, the same
// configuration file, but no database, no web server and no radio links. It is
// a separate process on purpose — stepping the clock needs CAP_SYS_TIME, and
// the panel must never carry that capability.
func runTimeSync(configPath string) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}
	if !cfg.TimeSync.Enabled {
		return fmt.Errorf("time_sync is disabled in %s", configPath)
	}
	keep := setupTimeSyncLogger(cfg)
	defer keep()

	logger := slog.Default()
	daemon := timesync.NewDaemon(timesync.Config{
		NTPServers:    cfg.TimeSync.NTPServers,
		Interval:      cfg.TimeSync.Interval,
		GPSDevice:     cfg.TimeSync.GPSDevice,
		GPSBaud:       cfg.TimeSync.GPSBaud,
		StepThreshold: cfg.TimeSync.StepThreshold,
		Serve:         cfg.TimeSync.Serve,
		ServeListen:   cfg.TimeSync.ServeListen,
		StatusFile:    cfg.TimeSync.StatusFile,
	}, nil, logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("time sync starting",
		"servers", len(cfg.TimeSync.NTPServers),
		"gps", cfg.TimeSync.GPSDevice,
		"interval", cfg.TimeSync.Interval.String(),
		"serve", cfg.TimeSync.Serve,
		"listen", cfg.TimeSync.ServeListen)
	return daemon.Run(ctx)
}

// setupTimeSyncLogger installs the configured log level and optional rotating
// log file for the discipline process (it has no web UI to configure it).
func setupTimeSyncLogger(cfg *config.Config) func() {
	level := slog.LevelInfo
	switch cfg.App.LogLevel {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}
	var closers []func() error
	handlers := []slog.Handler{slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level})}
	if cfg.App.LogFile != "" {
		rotator := &lumberjack.Logger{
			Filename:   cfg.App.LogFile,
			MaxSize:    cfg.App.LogMaxSizeMB,
			MaxBackups: cfg.App.LogMaxBackups,
		}
		closers = append(closers, rotator.Close)
		handlers = append(handlers, slog.NewTextHandler(rotator, &slog.HandlerOptions{Level: level}))
	}
	slog.SetDefault(slog.New(teeHandler(handlers)))
	return func() {
		for _, close := range closers {
			_ = close()
		}
	}
}

// teeHandler fans one record out to every handler (stdout + log file).
type teeHandler []slog.Handler

func (t teeHandler) Enabled(ctx context.Context, level slog.Level) bool {
	for _, h := range t {
		if h.Enabled(ctx, level) {
			return true
		}
	}
	return false
}

func (t teeHandler) Handle(ctx context.Context, r slog.Record) error {
	var firstErr error
	for _, h := range t {
		if err := h.Handle(ctx, r.Clone()); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (t teeHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	out := make(teeHandler, len(t))
	for i, h := range t {
		out[i] = h.WithAttrs(attrs)
	}
	return out
}

func (t teeHandler) WithGroup(name string) slog.Handler {
	out := make(teeHandler, len(t))
	for i, h := range t {
		out[i] = h.WithGroup(name)
	}
	return out
}
