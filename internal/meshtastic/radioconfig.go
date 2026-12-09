package meshtastic

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "github.com/kabili207/meshtastic-go/core/proto"
	"github.com/kabili207/meshtastic-go/transport/client"
	"google.golang.org/protobuf/proto"
)

// RadioConfig is the device configuration as the radio last reported it. The
// panel shows these values and the profile below is applied against them, so the
// station never needs an external tool (nor a stopped panel) to see or tune its
// own radio.
type RadioConfig struct {
	Role              string    `json:"role"`
	RebroadcastMode   string    `json:"rebroadcast_mode"`
	NodeInfoBroadcast int64     `json:"node_info_broadcast_secs"`
	Timezone          string    `json:"timezone"`
	HopLimit          int64     `json:"hop_limit"`
	TxPower           int64     `json:"tx_power_dbm"`
	ModemPreset       string    `json:"modem_preset"`
	Region            string    `json:"region"`
	RxBoostedGain     bool      `json:"rx_boosted_gain"`
	PositionInterval  int64     `json:"position_broadcast_secs"`
	PositionSmart     bool      `json:"position_smart"`
	FixedPosition     bool      `json:"fixed_position"`
	TelemetryEnabled  bool      `json:"telemetry_enabled"`
	TelemetryInterval int64     `json:"telemetry_interval_secs"`
	NeighborEnabled   bool      `json:"neighbor_enabled"`
	NeighborInterval  int64     `json:"neighbor_interval_secs"`
	NeighborOverLoRa  bool      `json:"neighbor_over_lora"`
	StoreForward      bool      `json:"store_forward_enabled"`
	StoreForwardSrv   bool      `json:"store_forward_server"`
	StoreForwardHB    bool      `json:"store_forward_heartbeat"`
	StoreForwardRecs  int64     `json:"store_forward_records"`
	Channels          []RadioCh `json:"channels"`
	ReadAt            time.Time `json:"read_at"`
}

// RadioCh is one device channel slot as the radio reports it.
type RadioCh struct {
	Index     int    `json:"index"`
	Role      string `json:"role"`
	Name      string `json:"name"`
	KeyLength int    `json:"key_length"`
	Precision int64  `json:"position_precision"`
}

// radioStore keeps the config sections the radio reports, so the panel can show
// them and the profile can be checked against what the device actually holds.
type radioStore struct {
	mu     sync.Mutex
	device *pb.Config_DeviceConfig
	lora   *pb.Config_LoRaConfig
	pos    *pb.Config_PositionConfig
	tele   *pb.ModuleConfig_TelemetryConfig
	neigh  *pb.ModuleConfig_NeighborInfoConfig
	sf     *pb.ModuleConfig_StoreForwardConfig
	chans  map[int]*pb.Channel
	readAt time.Time
}

func (h *Hub) radio() *radioStore {
	if h.radioCfg == nil {
		h.radioCfg = &radioStore{chans: map[int]*pb.Channel{}}
	}
	return h.radioCfg
}

// storeRadioState refreshes the snapshot from whatever the device has reported
// so far (called after the handshake and on every config push).
func (h *Hub) storeRadioState(st *client.DeviceState) {
	if st == nil {
		return
	}
	rs := h.radio()
	rs.mu.Lock()
	defer rs.mu.Unlock()
	for _, c := range st.Configs() {
		switch {
		case c.GetDevice() != nil:
			rs.device = proto.Clone(c.GetDevice()).(*pb.Config_DeviceConfig)
		case c.GetLora() != nil:
			rs.lora = proto.Clone(c.GetLora()).(*pb.Config_LoRaConfig)
		case c.GetPosition() != nil:
			rs.pos = proto.Clone(c.GetPosition()).(*pb.Config_PositionConfig)
		}
	}
	for _, m := range st.Modules() {
		switch {
		case m.GetTelemetry() != nil:
			rs.tele = proto.Clone(m.GetTelemetry()).(*pb.ModuleConfig_TelemetryConfig)
		case m.GetNeighborInfo() != nil:
			rs.neigh = proto.Clone(m.GetNeighborInfo()).(*pb.ModuleConfig_NeighborInfoConfig)
		case m.GetStoreForward() != nil:
			rs.sf = proto.Clone(m.GetStoreForward()).(*pb.ModuleConfig_StoreForwardConfig)
		}
	}
	for _, ch := range st.Channels() {
		if ch != nil {
			rs.chans[int(ch.GetIndex())] = proto.Clone(ch).(*pb.Channel)
		}
	}
	rs.readAt = time.Now()
}

// storeRadioUpdate records one config push the device sent after a change (the
// firmware streams the new section to every connected client, which is how a
// write is confirmed without reconnecting).
func (h *Hub) storeRadioUpdate(msg proto.Message) {
	rs := h.radio()
	rs.mu.Lock()
	defer rs.mu.Unlock()
	switch m := msg.(type) {
	case *pb.Config:
		switch {
		case m.GetDevice() != nil:
			rs.device = proto.Clone(m.GetDevice()).(*pb.Config_DeviceConfig)
		case m.GetLora() != nil:
			rs.lora = proto.Clone(m.GetLora()).(*pb.Config_LoRaConfig)
		case m.GetPosition() != nil:
			rs.pos = proto.Clone(m.GetPosition()).(*pb.Config_PositionConfig)
		}
	case *pb.ModuleConfig:
		switch {
		case m.GetTelemetry() != nil:
			rs.tele = proto.Clone(m.GetTelemetry()).(*pb.ModuleConfig_TelemetryConfig)
		case m.GetNeighborInfo() != nil:
			rs.neigh = proto.Clone(m.GetNeighborInfo()).(*pb.ModuleConfig_NeighborInfoConfig)
		case m.GetStoreForward() != nil:
			rs.sf = proto.Clone(m.GetStoreForward()).(*pb.ModuleConfig_StoreForwardConfig)
		}
	case *pb.Channel:
		rs.chans[int(m.GetIndex())] = proto.Clone(m).(*pb.Channel)
	}
	rs.readAt = time.Now()
}

// RadioConfig reports the device configuration snapshot (zero value when the
// radio has not reported one yet).
func (h *Hub) RadioConfig() RadioConfig {
	rs := h.radio()
	rs.mu.Lock()
	defer rs.mu.Unlock()
	out := RadioConfig{ReadAt: rs.readAt}
	if d := rs.device; d != nil {
		out.Role = strings.TrimPrefix(d.GetRole().String(), "CLIENT_BASE_")
		out.Role = d.GetRole().String()
		out.RebroadcastMode = d.GetRebroadcastMode().String()
		out.NodeInfoBroadcast = int64(d.GetNodeInfoBroadcastSecs())
		out.Timezone = d.GetTzdef()
	}
	if l := rs.lora; l != nil {
		out.HopLimit = int64(l.GetHopLimit())
		out.TxPower = int64(l.GetTxPower())
		out.ModemPreset = l.GetModemPreset().String()
		out.Region = l.GetRegion().String()
		out.RxBoostedGain = l.GetSx126XRxBoostedGain()
	}
	if p := rs.pos; p != nil {
		out.PositionInterval = int64(p.GetPositionBroadcastSecs())
		out.PositionSmart = p.GetPositionBroadcastSmartEnabled()
		out.FixedPosition = p.GetFixedPosition()
	}
	if t := rs.tele; t != nil {
		out.TelemetryEnabled = t.GetDeviceTelemetryEnabled()
		out.TelemetryInterval = int64(t.GetDeviceUpdateInterval())
	}
	if n := rs.neigh; n != nil {
		out.NeighborEnabled = n.GetEnabled()
		out.NeighborInterval = int64(n.GetUpdateInterval())
		out.NeighborOverLoRa = n.GetTransmitOverLora()
	}
	if s := rs.sf; s != nil {
		out.StoreForward = s.GetEnabled()
		out.StoreForwardSrv = s.GetIsServer()
		out.StoreForwardHB = s.GetHeartbeat()
		out.StoreForwardRecs = int64(s.GetRecords())
	}
	idx := make([]int, 0, len(rs.chans))
	for i := range rs.chans {
		idx = append(idx, i)
	}
	sort.Ints(idx)
	for _, i := range idx {
		ch := rs.chans[i]
		out.Channels = append(out.Channels, RadioCh{
			Index:     i,
			Role:      ch.GetRole().String(),
			Name:      ch.GetSettings().GetName(),
			KeyLength: len(ch.GetSettings().GetPsk()),
			Precision: int64(ch.GetSettings().GetModuleSettings().GetPositionPrecision()),
		})
	}
	return out
}

// SOSNA profile: what one always-powered station that also relays for the club
// should run. Kept as constants so the panel and its tests agree.
const (
	profileNodeInfoSecs   = 3600
	profilePositionSecs   = 300
	profileTelemetrySecs  = 1800
	profileNeighborSecs   = 14400
	profileSFRecords      = 100
	profileSFReturnMax    = 25
	profileSFReturnWindow = 3600
	profileTimezone       = "CET-1CEST,M3.5.0,M10.5.0/3"
)

// ProfileReport says what one profile pass did: the fields it changed and the
// ones the device refused or clamped.
type ProfileReport struct {
	Changed []string `json:"changed"`
	Failed  []string `json:"failed"`
	// Config is the radio's state AFTER the pass.
	Config RadioConfig `json:"config"`
}

// ApplySOSNAProfile brings the radio to the station profile: NodeInfo hourly (the
// public-key exchange direct messages depend on), telemetry on, neighbour info
// over LoRa, the store-and-forward server with its heartbeat, and the Polish
// timezone. Channels, role, hop limit and TX power are NOT touched: they belong
// to the mesh around the station, not to this profile.
func (h *Hub) ApplySOSNAProfile(ctx context.Context) (ProfileReport, error) {
	var rep ProfileReport
	h.mu.Lock()
	conn := h.conn
	h.mu.Unlock()
	if conn == nil || !conn.IsConnected() {
		return rep, errDeviceNotConnected
	}
	rs := h.radio()
	rs.mu.Lock()
	dev := proto.Clone(rs.device).(*pb.Config_DeviceConfig)
	pos := proto.Clone(rs.pos).(*pb.Config_PositionConfig)
	tel := proto.Clone(rs.tele).(*pb.ModuleConfig_TelemetryConfig)
	ni := proto.Clone(rs.neigh).(*pb.ModuleConfig_NeighborInfoConfig)
	sf := proto.Clone(rs.sf).(*pb.ModuleConfig_StoreForwardConfig)
	rs.mu.Unlock()
	if dev == nil || pos == nil || tel == nil || ni == nil || sf == nil {
		return rep, errors.New("meshtastic: the radio has not reported its configuration yet")
	}

	type step struct {
		name string
		want func() bool
		msg  *pb.AdminMessage
	}
	var steps []step

	if dev.GetNodeInfoBroadcastSecs() != profileNodeInfoSecs || dev.GetTzdef() != profileTimezone {
		d := proto.Clone(dev).(*pb.Config_DeviceConfig)
		d.NodeInfoBroadcastSecs = profileNodeInfoSecs
		d.Tzdef = profileTimezone
		steps = append(steps, step{
			name: "node_info_broadcast_secs=" + fmt.Sprint(profileNodeInfoSecs) + " timezone",
			want: func() bool { return true },
			msg: &pb.AdminMessage{PayloadVariant: &pb.AdminMessage_SetConfig{SetConfig: &pb.Config{
				PayloadVariant: &pb.Config_Device{Device: d}}}},
		})
	}
	if pos.GetPositionBroadcastSecs() != profilePositionSecs {
		p := proto.Clone(pos).(*pb.Config_PositionConfig)
		p.PositionBroadcastSecs = profilePositionSecs
		steps = append(steps, step{
			name: "position_broadcast_secs=" + fmt.Sprint(profilePositionSecs),
			want: func() bool { return true },
			msg: &pb.AdminMessage{PayloadVariant: &pb.AdminMessage_SetConfig{SetConfig: &pb.Config{
				PayloadVariant: &pb.Config_Position{Position: p}}}},
		})
	}
	if !tel.GetDeviceTelemetryEnabled() || tel.GetDeviceUpdateInterval() != profileTelemetrySecs {
		t := proto.Clone(tel).(*pb.ModuleConfig_TelemetryConfig)
		t.DeviceTelemetryEnabled = true
		t.DeviceUpdateInterval = profileTelemetrySecs
		steps = append(steps, step{
			name: "device telemetry",
			want: func() bool { return true },
			msg: &pb.AdminMessage{PayloadVariant: &pb.AdminMessage_SetModuleConfig{SetModuleConfig: &pb.ModuleConfig{
				PayloadVariant: &pb.ModuleConfig_Telemetry{Telemetry: t}}}},
		})
	}
	if !ni.GetEnabled() || ni.GetUpdateInterval() < profileNeighborSecs || !ni.GetTransmitOverLora() {
		n := proto.Clone(ni).(*pb.ModuleConfig_NeighborInfoConfig)
		n.Enabled = true
		n.UpdateInterval = profileNeighborSecs
		n.TransmitOverLora = true
		steps = append(steps, step{
			name: "neighbor info over LoRa",
			want: func() bool { return true },
			msg: &pb.AdminMessage{PayloadVariant: &pb.AdminMessage_SetModuleConfig{SetModuleConfig: &pb.ModuleConfig{
				PayloadVariant: &pb.ModuleConfig_NeighborInfo{NeighborInfo: n}}}},
		})
	}
	if !sf.GetEnabled() || !sf.GetIsServer() || !sf.GetHeartbeat() || sf.GetRecords() != profileSFRecords {
		s := proto.Clone(sf).(*pb.ModuleConfig_StoreForwardConfig)
		s.Enabled = true
		s.IsServer = true
		s.Heartbeat = true
		s.Records = profileSFRecords
		s.HistoryReturnMax = profileSFReturnMax
		s.HistoryReturnWindow = profileSFReturnWindow
		steps = append(steps, step{
			name: "store & forward server",
			want: func() bool { return true },
			msg: &pb.AdminMessage{PayloadVariant: &pb.AdminMessage_SetModuleConfig{SetModuleConfig: &pb.ModuleConfig{
				PayloadVariant: &pb.ModuleConfig_StoreForward{StoreForward: s}}}},
		})
	}

	for _, s := range steps {
		if err := ctx.Err(); err != nil {
			return rep, err
		}
		// One message at a time and no edit transaction: the firmware on this
		// build silently drops the sets sent inside begin/commit_edit_settings.
		if err := h.sendAdmin(ctx, s.msg); err != nil {
			rep.Failed = append(rep.Failed, s.name+": "+err.Error())
			continue
		}
		rep.Changed = append(rep.Changed, s.name)
		time.Sleep(700 * time.Millisecond)
	}
	rep.Config = h.RadioConfig()
	return rep, nil
}

// adminVerdictWait bounds the wait for the device's answer to one admin frame.
const adminVerdictWait = 4 * time.Second

// sendAdmin writes one admin frame to the device and waits for its verdict: the
// modem's queueStatus proves the frame was accepted, a ROUTING refusal carries
// the device's reason.
func (h *Hub) sendAdmin(ctx context.Context, msg *pb.AdminMessage) error {
	h.mu.Lock()
	conn := h.conn
	self := h.self
	h.mu.Unlock()
	if conn == nil || !conn.IsConnected() || self == nil || self.ID == "" {
		return errDeviceNotConnected
	}
	num64, err := strconv.ParseUint(normalizeMeshID(self.ID), 16, 32)
	if err != nil {
		return fmt.Errorf("meshtastic: our own node number %q is unreadable", self.ID)
	}
	num := uint32(num64)
	payload, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	if err := h.acquireSend(ctx); err != nil {
		return err
	}
	defer h.releaseSend()
	ps := &pendingSend{to: num, at: time.Now(), lastTry: time.Now(), text: "\x00admin", wantAck: true, probe: true}
	if err := h.transmit(ps, &pb.ToRadio{PayloadVariant: &pb.ToRadio_Packet{Packet: &pb.MeshPacket{
		To:             num,
		WantAck:        true,
		PayloadVariant: &pb.MeshPacket_Decoded{Decoded: &pb.Data{Portnum: pb.PortNum_ADMIN_APP, Payload: payload}},
	}}}, conn, time.Now()); err != nil {
		h.dropPending(ps)
		return err
	}
	if reason := h.probeRefusal(ps, adminVerdictWait); reason != "" {
		h.dropPending(ps)
		return fmt.Errorf("the radio refused the change: %s", reason)
	}
	h.dropPending(ps)
	return nil
}
