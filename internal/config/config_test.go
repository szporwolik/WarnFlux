package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const exampleConfig = `app:
  log_level: info
  expiration_interval: 1m
  change_retention: 24h
  notification_retention: 168h

storage:
  driver: sqlite
  path: ./warnflux.db

sources:
  - id: imgw-warnings
    type: imgw
    enabled: true
    runtime:
      restart: true
      shutdown_timeout: 10s
    config:
      poll_interval: 5m
      request_timeout: 10s

outputs:
  - id: mqtt-main
    type: mqtt
    enabled: true
    runtime:
      timeout: 10s
      failure_threshold: 5
    config:
      broker: tcp://localhost:1883
      topic_prefix: warnflux
      heartbeat_interval: 30s
`

func writeTempConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	return path
}

// TestPluginIDValidation pins the durable identity format: plugin IDs (and
// especially output IDs, which are persisted journal consumer identities)
// must be lowercase slugs. Uppercase is rejected, not silently lowercased.
func TestPluginIDValidation(t *testing.T) {
	for _, id := range []string{"mqtt-main", "imgw-warnings", "a", "out_a.b-1", "trailing-"} {
		if _, err := Load(writeTempConfig(t, "sources:\n  - id: "+id+"\n    type: imgw\n")); err != nil {
			t.Errorf("id %q rejected: %v", id, err)
		}
	}
	for _, id := range []string{"", "Has Space", "-leading", "UPPER", "uni☃", strings.Repeat("x", 65)} {
		if _, err := Load(writeTempConfig(t, "sources:\n  - id: "+id+"\n    type: imgw\n")); err == nil {
			t.Errorf("id %q accepted, want rejection", id)
		}
	}
	// Outer whitespace is trimmed before validation.
	if _, err := Load(writeTempConfig(t, "outputs:\n  - id: '  out-a  '\n    type: mqtt\n    enabled: false\n")); err != nil {
		t.Errorf("trimmed id rejected: %v", err)
	}
}

// TestMeshtasticHazardsDigestConfig pins the hourly emcom-channel digest
// setting: default 1h, explicit 0 disables, explicit values pass through
// and out-of-range values are rejected.
func TestMeshtasticHazardsDigestConfig(t *testing.T) {
	cfg, err := Load(writeTempConfig(t, "meshtastic:\n  enabled: false\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Meshtastic.EmcomHazardsInterval != time.Hour {
		t.Errorf("default EmcomHazardsInterval = %s, want 1h", cfg.Meshtastic.EmcomHazardsInterval)
	}

	cfg, err = Load(writeTempConfig(t, "meshtastic:\n  emcom_hazards_interval: 30m\n"))
	if err != nil {
		t.Fatalf("Load(30m): %v", err)
	}
	if cfg.Meshtastic.EmcomHazardsInterval != 30*time.Minute {
		t.Errorf("explicit EmcomHazardsInterval = %s, want 30m", cfg.Meshtastic.EmcomHazardsInterval)
	}

	cfg, err = Load(writeTempConfig(t, "meshtastic:\n  emcom_hazards_interval: 0s\n"))
	if err != nil {
		t.Fatalf("Load(0): %v", err)
	}
	if cfg.Meshtastic.EmcomHazardsInterval != 0 {
		t.Errorf("explicit 0 = %s, want digest disabled", cfg.Meshtastic.EmcomHazardsInterval)
	}

	if _, err := Load(writeTempConfig(t, "meshtastic:\n  emcom_hazards_interval: 30s\n")); err == nil {
		t.Error("30s accepted, want rejection (minimum 1m)")
	}
}

// TestMeshtasticBeaconAnchorConfig pins the presence beacon cadence: a
// daily clock time by default (06:00), a spacing as the alternative, and
// the two rules that keep the modes unambiguous.
func TestMeshtasticBeaconAnchorConfig(t *testing.T) {
	cfg, err := Load(writeTempConfig(t, "meshtastic:\n  enabled: false\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Meshtastic.EmcomAt != BeaconAtDefault || cfg.Meshtastic.EmcomInterval != 0 {
		t.Errorf("defaults = at %q interval %s, want %q / 0",
			cfg.Meshtastic.EmcomAt, cfg.Meshtastic.EmcomInterval, BeaconAtDefault)
	}

	cfg, err = Load(writeTempConfig(t, "meshtastic:\n  emcom_at: \"21:30\"\n"))
	if err != nil {
		t.Fatalf("Load(at): %v", err)
	}
	if cfg.Meshtastic.EmcomAt != "21:30" {
		t.Errorf("explicit EmcomAt = %q, want 21:30", cfg.Meshtastic.EmcomAt)
	}

	// The spacing alternative wins over the default anchor, but not over an
	// explicit one.
	cfg, err = Load(writeTempConfig(t, "meshtastic:\n  emcom_interval: 4h\n"))
	if err != nil {
		t.Fatalf("Load(interval): %v", err)
	}
	if cfg.Meshtastic.EmcomAt != "" || cfg.Meshtastic.EmcomInterval != 4*time.Hour {
		t.Errorf("interval mode = at %q interval %s, want \"\" / 4h",
			cfg.Meshtastic.EmcomAt, cfg.Meshtastic.EmcomInterval)
	}

	// An explicit empty anchor with a zero interval turns the beacon off.
	cfg, err = Load(writeTempConfig(t, "meshtastic:\n  emcom_at: \"\"\n"))
	if err != nil {
		t.Fatalf("Load(off): %v", err)
	}
	if cfg.Meshtastic.EmcomAt != "" || cfg.Meshtastic.EmcomInterval != 0 {
		t.Errorf("beacon off = at %q interval %s", cfg.Meshtastic.EmcomAt, cfg.Meshtastic.EmcomInterval)
	}

	if _, err := Load(writeTempConfig(t, "meshtastic:\n  emcom_at: \"06:00\"\n  emcom_interval: 4h\n")); err == nil {
		t.Error("anchor plus spacing accepted, want rejection")
	}
	if _, err := Load(writeTempConfig(t, "meshtastic:\n  emcom_at: \"6 rano\"\n")); err == nil {
		t.Error("bogus anchor time accepted, want rejection")
	}
}

// TestMeshtasticTransportConfig pins the node-link selection: the
// default is serial, "tcp" requires a host, unknown values are rejected
// and the host passes through trimmed.
func TestMeshtasticTransportConfig(t *testing.T) {
	cfg, err := Load(writeTempConfig(t, "meshtastic:\n  enabled: false\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Meshtastic.Transport != "" {
		t.Errorf("default Transport = %q, want empty (serial)", cfg.Meshtastic.Transport)
	}

	cfg, err = Load(writeTempConfig(t, "meshtastic:\n  transport: tcp\n  host: 192.168.1.40\n"))
	if err != nil {
		t.Fatalf("Load(tcp): %v", err)
	}
	if cfg.Meshtastic.Transport != "tcp" || cfg.Meshtastic.Host != "192.168.1.40" {
		t.Errorf("tcp config = transport %q host %q", cfg.Meshtastic.Transport, cfg.Meshtastic.Host)
	}

	cfg, err = Load(writeTempConfig(t, "meshtastic:\n  transport: SERIAL\n"))
	if err != nil {
		t.Fatalf("Load(serial): %v", err)
	}
	if cfg.Meshtastic.Transport != "serial" {
		t.Errorf("SERIAL normalized = %q, want lowercase serial", cfg.Meshtastic.Transport)
	}

	if _, err := Load(writeTempConfig(t, "meshtastic:\n  transport: tcp\n")); err == nil {
		t.Error("tcp without host accepted, want rejection")
	}
	if _, err := Load(writeTempConfig(t, "meshtastic:\n  transport: udp\n  host: 10.0.0.1\n")); err == nil {
		t.Error("unknown transport accepted, want rejection")
	}
}

func TestLoadFullConfig(t *testing.T) {
	cfg, err := Load(writeTempConfig(t, exampleConfig))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.App.LogLevel != "info" {
		t.Errorf("log level = %q", cfg.App.LogLevel)
	}
	if cfg.App.ExpirationInterval != time.Minute {
		t.Errorf("expiration_interval = %s", cfg.App.ExpirationInterval)
	}
	if cfg.App.ChangeRetention != 24*time.Hour {
		t.Errorf("change_retention = %s", cfg.App.ChangeRetention)
	}
	if cfg.App.EventRetention != 30*24*time.Hour {
		t.Errorf("event_retention = %s", cfg.App.EventRetention)
	}
	if cfg.App.NotificationRetention != 168*time.Hour {
		t.Errorf("notification_retention = %s", cfg.App.NotificationRetention)
	}
	if cfg.Storage.Driver != "sqlite" || cfg.Storage.Path != "./warnflux.db" {
		t.Errorf("storage = %+v", cfg.Storage)
	}
	if cfg.Web.Header1 != "WarnFlux" || cfg.Web.Header2 != "" {
		t.Errorf("web headers defaults = %q / %q, want WarnFlux / empty", cfg.Web.Header1, cfg.Web.Header2)
	}
	if len(cfg.Sources) != 1 || len(cfg.Outputs) != 1 {
		t.Fatalf("sources=%d outputs=%d", len(cfg.Sources), len(cfg.Outputs))
	}
	src := cfg.Sources[0]
	if src.ID != "imgw-warnings" || src.Type != "imgw" || !src.Enabled {
		t.Errorf("unexpected source: %+v", src)
	}
	if src.Runtime.Restart != true || src.Runtime.ShutdownTimeout != 10*time.Second {
		t.Errorf("source runtime: %+v", src.Runtime)
	}
	if src.Config == nil {
		t.Error("source config node missing")
	}
	out := cfg.Outputs[0]
	if out.ID != "mqtt-main" || !out.Enabled {
		t.Errorf("unexpected output: %+v", out)
	}
	if out.Runtime.Timeout != 10*time.Second || out.Runtime.FailureThreshold != 5 {
		t.Errorf("output runtime: %+v", out.Runtime)
	}
	if out.Config == nil {
		t.Error("output config node missing")
	}
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load(writeTempConfig(t, ""))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.App.LogLevel != "info" {
		t.Errorf("log level = %q", cfg.App.LogLevel)
	}
	if cfg.App.ExpirationInterval != time.Minute {
		t.Errorf("expiration_interval = %s", cfg.App.ExpirationInterval)
	}
	if cfg.App.ChangeRetention != 24*time.Hour {
		t.Errorf("change_retention = %s", cfg.App.ChangeRetention)
	}
	if cfg.App.EventRetention != 30*24*time.Hour {
		t.Errorf("event_retention = %s", cfg.App.EventRetention)
	}
	if cfg.App.NotificationRetention != 30*24*time.Hour {
		t.Errorf("notification_retention default = %s", cfg.App.NotificationRetention)
	}
	if cfg.Storage.Driver != "sqlite" || cfg.Storage.Path != "" {
		t.Errorf("storage defaults = %+v", cfg.Storage)
	}
}

// TestLoadAPRSArea pins the operational-area keys of the aprs section:
// they must decode (strict YAML) and default to unset when omitted.
func TestLoadAPRSArea(t *testing.T) {
	cfg, err := Load(writeTempConfig(t, ""))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.APRS.AreaLatitude != nil || cfg.APRS.AreaLongitude != nil || cfg.APRS.AreaRadiusKM != 0 {
		t.Fatalf("area defaults = %+v/%+v/%v, want unset", cfg.APRS.AreaLatitude, cfg.APRS.AreaLongitude, cfg.APRS.AreaRadiusKM)
	}

	cfg, err = Load(writeTempConfig(t, `
aprs:
  enabled: true
  callsign: "SP9MOA-10"
  gridsquare: "KO00BA"
  area_latitude: 50.0562
  area_longitude: 20.0610
  area_radius_km: 35
`))
	if err != nil {
		t.Fatalf("Load with area: %v", err)
	}
	if cfg.APRS.AreaLatitude == nil || cfg.APRS.AreaLongitude == nil {
		t.Fatalf("area center = %+v/%+v, want set", cfg.APRS.AreaLatitude, cfg.APRS.AreaLongitude)
	}
	if *cfg.APRS.AreaLatitude != 50.0562 || *cfg.APRS.AreaLongitude != 20.0610 || cfg.APRS.AreaRadiusKM != 35 {
		t.Fatalf("area = %+v/%+v r=%v, want 50.0562/20.0610 r=35", *cfg.APRS.AreaLatitude, *cfg.APRS.AreaLongitude, cfg.APRS.AreaRadiusKM)
	}
}

func TestLoadPluginRuntimeDefaults(t *testing.T) {
	cfg, err := Load(writeTempConfig(t, "sources:\n  - id: s\n    type: imgw\n    enabled: true\noutputs:\n  - id: o\n    type: mqtt\n    enabled: true\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.Sources[0].Runtime; got.Restart != true || got.ShutdownTimeout != 10*time.Second {
		t.Errorf("source runtime defaults = %+v", got)
	}
	if got := cfg.Outputs[0].Runtime; got.Timeout != 10*time.Second || got.FailureThreshold != 5 {
		t.Errorf("output runtime defaults = %+v", got)
	}
}

func TestLoadPluginDuplicateIDRejected(t *testing.T) {
	_, err := Load(writeTempConfig(t, "sources:\n  - id: x\n    type: imgw\noutputs:\n  - id: x\n    type: mqtt\n"))
	if err == nil || !strings.Contains(err.Error(), "duplicate plugin id") {
		t.Errorf("error = %v, want duplicate plugin id", err)
	}
}

func TestLoadPluginMissingTypeRejected(t *testing.T) {
	if _, err := Load(writeTempConfig(t, "sources:\n  - id: x\n")); err == nil {
		t.Fatal("expected error for missing type, got nil")
	}
	if _, err := Load(writeTempConfig(t, "sources:\n  - type: imgw\n")); err == nil {
		t.Fatal("expected error for missing id, got nil")
	}
}

func TestLoadPluginInvalidRuntimeRejected(t *testing.T) {
	if _, err := Load(writeTempConfig(t, "sources:\n  - id: x\n    type: imgw\n    runtime:\n      shutdown_timeout: 0s\n")); err == nil {
		t.Fatal("expected error for shutdown_timeout 0s, got nil")
	}
	if _, err := Load(writeTempConfig(t, "outputs:\n  - id: x\n    type: mqtt\n    runtime:\n      failure_threshold: 0\n")); err == nil {
		t.Fatal("expected error for failure_threshold 0, got nil")
	}
}

func TestLoadRejectsTrailingDocument(t *testing.T) {
	_, err := Load(writeTempConfig(t, "app:\n  log_level: info\n---\nsomething:\n  unexpected: true\n"))
	if err == nil {
		t.Fatal("expected error for trailing YAML document, got nil")
	}
	if !strings.Contains(err.Error(), "multiple YAML documents") {
		t.Errorf("error should mention multiple documents, got: %v", err)
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Fatal("expected error for missing file, got nil")
	}
}

// TestLoadConfigSizeLimit pins the 1 MiB configuration file bound: a local
// administrator controls the file, but os.ReadFile must not accept
// arbitrary sizes by accident.
func TestLoadConfigSizeLimit(t *testing.T) {
	if _, err := Load(writeTempConfig(t, exampleConfig)); err != nil {
		t.Fatalf("small config rejected: %v", err)
	}

	// Exactly at the limit: the example config padded with YAML comments.
	pad := maxConfigFileBytes - len(exampleConfig) - 1
	if pad < 0 {
		t.Fatalf("example config already exceeds the limit (%d > %d)", len(exampleConfig), maxConfigFileBytes)
	}
	exact := exampleConfig + "\n" + strings.Repeat("#", pad)
	if len(exact) != maxConfigFileBytes {
		t.Fatalf("test setup: exact config is %d bytes, want %d", len(exact), maxConfigFileBytes)
	}
	if _, err := Load(writeTempConfig(t, exact)); err != nil {
		t.Fatalf("exact-limit config rejected: %v", err)
	}

	// One byte over: rejected with a clear error.
	_, err := Load(writeTempConfig(t, exact+"\n"))
	if err == nil {
		t.Fatal("config over the size limit must be rejected")
	}
	if !strings.Contains(err.Error(), "exceeds the maximum") {
		t.Errorf("error %q must explain the size limit", err)
	}
}

func TestLoadInvalidYAML(t *testing.T) {
	if _, err := Load(writeTempConfig(t, "app: [unclosed\n")); err == nil {
		t.Fatal("expected error for invalid YAML, got nil")
	}
}

func TestLoadUnknownField(t *testing.T) {
	_, err := Load(writeTempConfig(t, "app:\n  verbosity: 3\n"))
	if err == nil {
		t.Fatal("expected error for unknown field, got nil")
	}
	if !strings.Contains(err.Error(), "verbosity") {
		t.Errorf("error should mention the unknown field, got: %v", err)
	}
}

func TestLoadInvalidLogLevel(t *testing.T) {
	if _, err := Load(writeTempConfig(t, "app:\n  log_level: loud\n")); err == nil {
		t.Fatal("expected error for invalid log level, got nil")
	}
}

func TestLoadInvalidStorageDriver(t *testing.T) {
	_, err := Load(writeTempConfig(t, "storage:\n  driver: postgres\n"))
	if err == nil {
		t.Fatal("expected error for unsupported storage driver, got nil")
	}
	if !strings.Contains(err.Error(), "storage.driver") {
		t.Errorf("error should mention storage.driver, got: %v", err)
	}
}

func TestLoadWebBasePath(t *testing.T) {
	// A prefix is normalized to the canonical "/segment" form; a bare "/"
	// or trailing slashes mean the site root.
	for raw, want := range map[string]string{
		"":           "",
		"/":          "",
		"sosna":      "/sosna",
		"/sosna/":    "/sosna",
		"/a/b/":      "/a/b",
		"  /sosna  ": "/sosna",
	} {
		cfg, err := Load(writeTempConfig(t, "web:\n  base_path: \""+raw+"\"\n"))
		if err != nil {
			t.Fatalf("Load base_path=%q: %v", raw, err)
		}
		if cfg.Web.BasePath != want {
			t.Errorf("base_path %q = %q, want %q", raw, cfg.Web.BasePath, want)
		}
	}
	// Query strings, wildcards and traversal are rejected: the prefix is
	// spliced into every generated URL.
	for _, bad := range []string{"/so sna", "/sosna?x=1", "/sosna#frag", "/a//b", "/../x", "/sosna*"} {
		if _, err := Load(writeTempConfig(t, "web:\n  base_path: \""+bad+"\"\n")); err == nil {
			t.Errorf("expected error for base_path %q, got nil", bad)
		}
	}
}

func TestLoadWebTilesConfig(t *testing.T) {
	// A complete custom basemap block loads as written: strings trimmed,
	// numbers kept.
	cfg, err := Load(writeTempConfig(t, `web:
  tiles_url: "  https://tiles.example.test/moa/{z}/{x}/{y}.jpg  "
  tiles_min_zoom: 10
  tiles_max_zoom: 18
  tiles_bounds: " 49.805,19.58,50.395,20.665 "
  tiles_attribution: " MOA-EMCOM © SP9MOA "
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Web.TilesURL != "https://tiles.example.test/moa/{z}/{x}/{y}.jpg" {
		t.Errorf("tiles_url = %q", cfg.Web.TilesURL)
	}
	if cfg.Web.TilesMinZoom != 10 || cfg.Web.TilesMaxZoom != 18 {
		t.Errorf("zoom range = %d..%d, want 10..18", cfg.Web.TilesMinZoom, cfg.Web.TilesMaxZoom)
	}
	if cfg.Web.TilesBounds != "49.805,19.58,50.395,20.665" {
		t.Errorf("tiles_bounds = %q", cfg.Web.TilesBounds)
	}
	if cfg.Web.TilesAttribution != "MOA-EMCOM © SP9MOA" {
		t.Errorf("tiles_attribution = %q", cfg.Web.TilesAttribution)
	}

	// A template without all three placeholders would request one tile
	// for every cell; impossible zoom ranges and boxes are rejected too.
	for _, bad := range []string{
		"web:\n  tiles_url: \"https://tiles.example.test/all.jpg\"\n",
		"web:\n  tiles_url: \"https://tiles.example.test/{z}/{x}.jpg\"\n",
		"web:\n  tiles_min_zoom: 12\n  tiles_max_zoom: 10\n",
		"web:\n  tiles_max_zoom: 30\n",
		"web:\n  tiles_min_zoom: 25\n",
		"web:\n  tiles_bounds: \"49.8,19.5,50.4\"\n",
		"web:\n  tiles_bounds: \"50.4,19.5,49.8,20.6\"\n",
		"web:\n  tiles_bounds: \"49.8,20.6,50.4,19.5\"\n",
		"web:\n  tiles_bounds: \"a,b,c,d\"\n",
	} {
		if _, err := Load(writeTempConfig(t, bad)); err == nil {
			t.Errorf("expected error for %q, got nil", bad)
		}
	}
}

func TestLoadTimezone(t *testing.T) {
	// Default: Europe/Warsaw even without an explicit setting.
	cfg, err := Load(writeTempConfig(t, "app:\n  log_level: info\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.App.Timezone != "Europe/Warsaw" {
		t.Errorf("default timezone = %q, want Europe/Warsaw", cfg.App.Timezone)
	}
	// Explicit zone overrides the default.
	cfg, err = Load(writeTempConfig(t, "app:\n  timezone: UTC\n"))
	if err != nil {
		t.Fatalf("Load UTC: %v", err)
	}
	if cfg.App.Timezone != "UTC" {
		t.Errorf("timezone = %q, want UTC", cfg.App.Timezone)
	}
	// An unknown IANA name is rejected.
	if _, err := Load(writeTempConfig(t, "app:\n  timezone: Mars/Olympus\n")); err == nil {
		t.Fatal("expected error for invalid timezone, got nil")
	}
}

func TestLoadInvalidExpirationAndRetention(t *testing.T) {
	if _, err := Load(writeTempConfig(t, "app:\n  expiration_interval: 0s\n")); err == nil {
		t.Fatal("expected error for expiration_interval 0s, got nil")
	}
	if _, err := Load(writeTempConfig(t, "app:\n  change_retention: 0s\n")); err == nil {
		t.Fatal("expected error for change_retention 0s, got nil")
	}
}

func TestLoadLogRotation(t *testing.T) {
	cfg, err := Load(writeTempConfig(t, "app:\n  log_file: /var/log/hr.log\n  log_max_size_mb: 25\n  log_max_backups: 3\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.App.LogFile != "/var/log/hr.log" || cfg.App.LogMaxSizeMB != 25 || cfg.App.LogMaxBackups != 3 {
		t.Errorf("log rotation = %+v", cfg.App)
	}
	if _, err := Load(writeTempConfig(t, "app:\n  log_max_size_mb: 0\n")); err == nil {
		t.Fatal("expected error for log_max_size_mb 0, got nil")
	}
	// Zero backups would keep every rotated file forever (reported P2).
	if _, err := Load(writeTempConfig(t, "app:\n  log_max_backups: 0\n")); err == nil {
		t.Fatal("expected error for log_max_backups 0, got nil")
	}
	if _, err := Load(writeTempConfig(t, "app:\n  log_max_backups: -1\n")); err == nil {
		t.Fatal("expected error for log_max_backups -1, got nil")
	}
}

func TestLoadIngestHTTP(t *testing.T) {
	cfg, err := Load(writeTempConfig(t, `
ingest_http:
  - id: news
    enabled: true
    api_key: "supersecret-key-123"
    broker: tcp://localhost:1883
    client_id: warnflux-ingest-news
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.IngestHTTP) != 1 {
		t.Fatalf("ingest_http = %+v", cfg.IngestHTTP)
	}
	got := cfg.IngestHTTP[0]
	if got.ID != "news" || !got.Enabled || got.APIKey != "supersecret-key-123" ||
		got.Broker != "tcp://localhost:1883" || got.ClientID != "warnflux-ingest-news" {
		t.Errorf("instance = %+v", got)
	}
	if got.TopicPrefix != "" {
		t.Errorf("topic_prefix = %q, want empty (inherited from the mqtt output at startup)", got.TopicPrefix)
	}

	// Minimal brokerless instance: broker settings stay empty (the
	// primary mqtt output provides them at startup) and the client id
	// gets its default.
	cfg, err = Load(writeTempConfig(t, `
ingest_http:
  - id: news
    enabled: true
    api_key: "supersecret-key-123"
`))
	if err != nil {
		t.Fatalf("Load minimal: %v", err)
	}
	got = cfg.IngestHTTP[0]
	if got.Broker != "" || got.TopicPrefix != "" || got.ClientID != "warnflux-ingest-news" {
		t.Errorf("minimal instance = %+v, want empty broker/prefix and default client id", got)
	}

	// Hardening options map through unchanged.
	cfg, err = Load(writeTempConfig(t, `
ingest_http:
  - id: news
    enabled: true
    api_key: "supersecret-key-123"
    previous_key: "old-key-123"
    allowed_cidrs: ["192.0.2.0/24", "2001:db8::1"]
    rate_limit_per_minute: 30
`))
	if err != nil {
		t.Fatalf("Load hardened: %v", err)
	}
	got = cfg.IngestHTTP[0]
	if got.PreviousKey != "old-key-123" || got.RateLimitPerMinute != 30 ||
		len(got.AllowedCIDRs) != 2 || got.AllowedCIDRs[0] != "192.0.2.0/24" {
		t.Errorf("hardened instance = %+v", got)
	}
	if got.RateLimitPerMinute != 30 {
		t.Errorf("rate limit = %d, want 30", got.RateLimitPerMinute)
	}
}

func TestLoadIngestHTTPValidation(t *testing.T) {
	valid := "ingest_http:\n  - id: news\n    enabled: true\n    api_key: \"supersecret-key-123\"\n    broker: tcp://b:1883\n    client_id: c\n"
	cases := []struct {
		name string
		yaml string
		want string
	}{
		{"missing key", "ingest_http:\n  - id: news\n    enabled: true\n    broker: tcp://b:1883\n    client_id: c\n", "api_key"},
		{"short key", "ingest_http:\n  - id: news\n    enabled: true\n    api_key: short\n    broker: tcp://b:1883\n    client_id: c\n", "16 characters"},
		{"key and file", "ingest_http:\n  - id: news\n    enabled: true\n    api_key: \"supersecret-key-123\"\n    api_key_file: /tmp/k\n    broker: tcp://b:1883\n    client_id: c\n", "mutually exclusive"},
		{"bad id", "ingest_http:\n  - id: Bad ID!\n    enabled: true\n    api_key: \"supersecret-key-123\"\n    broker: tcp://b:1883\n    client_id: c\n", "lowercase slug"},
		{"duplicate id", "ingest_http:\n  - id: news\n    enabled: true\n    api_key: \"supersecret-key-123\"\n    broker: tcp://b:1883\n    client_id: c\n  - id: news\n    enabled: true\n    api_key: \"supersecret-key-456\"\n    broker: tcp://b:1883\n    client_id: c2\n", "duplicate instance"},
		{"bad prefix", "ingest_http:\n  - id: news\n    enabled: true\n    api_key: \"supersecret-key-123\"\n    broker: tcp://b:1883\n    client_id: c\n    topic_prefix: \"warn/flux/#\"\n", "topic_prefix"},
		{"whitespace broker", "ingest_http:\n  - id: news\n    enabled: true\n    api_key: \"supersecret-key-123\"\n    broker: \"tcp://b :1883\"\n    client_id: c\n", "whitespace"},
	}
	for _, c := range cases {
		if _, err := Load(writeTempConfig(t, c.yaml)); err == nil {
			t.Errorf("%s: accepted, want rejection mentioning %q", c.name, c.want)
		} else if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error = %v, want mention of %q", c.name, err, c.want)
		}
	}

	// A disabled instance needs no key and no broker.
	if _, err := Load(writeTempConfig(t, "ingest_http:\n  - id: news\n    enabled: false\n")); err != nil {
		t.Errorf("disabled instance rejected: %v", err)
	}

	// The ingest id shares one namespace with source plugin ids.
	if _, err := Load(writeTempConfig(t, "sources:\n  - id: news\n    type: imgw\n"+valid)); err == nil {
		t.Error("ingest id colliding with a source id accepted")
	}
}

// TestLoadGeoAreas covers the top-level geo block: it must decode into
// cfg.Geo.Areas and remain strict (unknown fields fail, like everywhere
// else in the configuration).
func TestLoadGeoAreas(t *testing.T) {
	cfg, err := Load(writeTempConfig(t, `
geo:
  areas:
    - code: "9999901"
      type: powiat
      slug: test-powiat
      name: Test Powiat
      parents: [malopolskie]
    - code: "9999902"
      type: gmina
      slug: test-gmina
      name: Test Gmina
      parents: [test-powiat]
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.Geo.Areas) != 2 {
		t.Fatalf("geo areas = %d, want 2", len(cfg.Geo.Areas))
	}
	first := cfg.Geo.Areas[0]
	if first.Code != "9999901" || first.Type != "powiat" || first.Slug != "test-powiat" || first.Name != "Test Powiat" ||
		len(first.Parents) != 1 || first.Parents[0] != "malopolskie" {
		t.Errorf("first area = %+v", first)
	}
	if got := cfg.Geo.Areas[1].Parents[0]; got != "test-powiat" {
		t.Errorf("second area parents = %v", cfg.Geo.Areas[1].Parents)
	}

	if _, err := Load(writeTempConfig(t, "geo:\n  areas:\n    - code: \"1\"\n      type: powiat\n      slug: x\n      name: X\n      unknown_field: 1\n")); err == nil {
		t.Error("unknown geo.areas field accepted")
	}
}
