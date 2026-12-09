package meshtastic

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/kabili207/meshtastic-go/core/proto"
	"github.com/kabili207/meshtastic-go/transport/client"
	"google.golang.org/protobuf/proto"
)

// configConn is a live-looking transport that streams the device configuration
// the way the firmware does on connect, records every admin frame it is asked to
// write, and answers each one with the modem's queueStatus.
type configConn struct {
	hub *Hub

	mu     sync.Mutex
	admins []*pb.AdminMessage
}

func (c *configConn) Connect(context.Context) error                   { return nil }
func (c *configConn) IsConnected() bool                               { return true }
func (c *configConn) Stop() error                                     { return nil }
func (c *configConn) SetPacketHandler(func(*pb.MeshPacket))           {}
func (c *configConn) Handle(proto.Message, func(proto.Message) error) {}

func (c *configConn) State() *client.DeviceState {
	st := client.NewTransport(nil, client.TransportConfig{}).State()
	return st
}

func (c *configConn) SendToRadio(msg *pb.ToRadio) error {
	pkt := msg.GetPacket()
	if pkt == nil || pkt.GetDecoded().GetPortnum() != pb.PortNum_ADMIN_APP {
		return nil
	}
	am := &pb.AdminMessage{}
	if err := proto.Unmarshal(pkt.GetDecoded().GetPayload(), am); err != nil {
		return err
	}
	c.mu.Lock()
	c.admins = append(c.admins, am)
	c.mu.Unlock()
	// The modem's verdict: accepted.
	c.hub.sendMu.Lock()
	for _, q := range c.hub.echoQueue {
		if q.text == "\x00admin" {
			q.status = TxSent
		}
	}
	c.hub.sendMu.Unlock()
	// The firmware then streams the section it just changed to every connected
	// client — that push is what the panel reads back.
	switch v := am.GetPayloadVariant().(type) {
	case *pb.AdminMessage_SetConfig:
		c.hub.storeRadioUpdate(v.SetConfig)
	case *pb.AdminMessage_SetModuleConfig:
		c.hub.storeRadioUpdate(v.SetModuleConfig)
	case *pb.AdminMessage_SetChannel:
		c.hub.storeRadioUpdate(v.SetChannel)
	}
	return nil
}

func (c *configConn) adminCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.admins)
}

// profileHub builds a hub whose radio already reports the pre-profile state.
func profileHub(t *testing.T) (*Hub, *configConn) {
	t.Helper()
	conn := &configConn{}
	h := attachedHub(t, conn)
	conn.hub = h
	h.self = &SelfInfo{ID: "1ba292c8"}
	h.radioCfg = &radioStore{
		device: &pb.Config_DeviceConfig{
			Role: pb.Config_DeviceConfig_CLIENT_BASE, RebroadcastMode: pb.Config_DeviceConfig_ALL,
			NodeInfoBroadcastSecs: 10800, Tzdef: "GMT-1GMT,M3.5.0,M10.5.0/3",
		},
		lora:  &pb.Config_LoRaConfig{Region: pb.Config_LoRaConfig_EU_868, ModemPreset: pb.Config_LoRaConfig_SHORT_FAST, HopLimit: 7, TxPower: 27},
		pos:   &pb.Config_PositionConfig{PositionBroadcastSecs: 3600, FixedPosition: true},
		tele:  &pb.ModuleConfig_TelemetryConfig{DeviceTelemetryEnabled: false, DeviceUpdateInterval: 2147483647},
		neigh: &pb.ModuleConfig_NeighborInfoConfig{},
		sf:    &pb.ModuleConfig_StoreForwardConfig{},
		chans: map[int]*pb.Channel{
			0: {Index: 0, Role: pb.Channel_PRIMARY},
			1: {Index: 1, Role: pb.Channel_SECONDARY, Settings: &pb.ChannelSettings{Name: "SP9MOA", Psk: make([]byte, 32)}},
		},
		readAt: time.Now(),
	}
	return h, conn
}

// TestRadioConfigReportsTheDevice pins the read side: the panel must show what
// the radio reported, including the values that decide reach and visibility.
func TestRadioConfigReportsTheDevice(t *testing.T) {
	h, _ := profileHub(t)
	rc := h.RadioConfig()
	if rc.Role != "CLIENT_BASE" || rc.RebroadcastMode != "ALL" {
		t.Fatalf("role = %q/%q", rc.Role, rc.RebroadcastMode)
	}
	if rc.HopLimit != 7 || rc.TxPower != 27 || rc.ModemPreset != "SHORT_FAST" {
		t.Fatalf("lora = %+v", rc)
	}
	if rc.NodeInfoBroadcast != 10800 || rc.PositionInterval != 3600 {
		t.Fatalf("intervals = %+v", rc)
	}
	if len(rc.Channels) != 2 || rc.Channels[1].Name != "SP9MOA" || rc.Channels[1].KeyLength != 32 {
		t.Fatalf("channels = %+v", rc.Channels)
	}
}

// TestApplySOSNAProfileWritesOnlyWhatDiffers pins the write side: the profile
// reaches the radio through the hub's own session (no external tool, no stopped
// panel), it never touches the mesh-defining settings, and a second pass is a
// no-op.
func TestApplySOSNAProfileWritesOnlyWhatDiffers(t *testing.T) {
	h, conn := profileHub(t)
	rep, err := h.ApplySOSNAProfile(context.Background())
	if err != nil {
		t.Fatalf("ApplySOSNAProfile: %v", err)
	}
	if len(rep.Failed) != 0 {
		t.Fatalf("failed steps: %v", rep.Failed)
	}
	if got := conn.adminCount(); got != 5 {
		t.Fatalf("admin frames = %d, want one per changed section (5)", got)
	}
	// The frames must not carry a channel, role, hop-limit or TX-power change:
	// those belong to the mesh around the station.
	for _, am := range conn.admins {
		if ch := am.GetSetChannel(); ch != nil {
			t.Fatalf("the profile wrote a channel: %+v", ch)
		}
		if l := am.GetSetConfig().GetLora(); l != nil {
			t.Fatalf("the profile wrote the LoRa config: %+v", l)
		}
		if d := am.GetSetConfig().GetDevice(); d != nil && d.GetRole() != pb.Config_DeviceConfig_CLIENT_BASE {
			t.Fatalf("the profile changed the role: %v", d.GetRole())
		}
	}
	if rep.Config.NodeInfoBroadcast != profileNodeInfoSecs {
		t.Errorf("report says nodeinfo = %d, want %d", rep.Config.NodeInfoBroadcast, profileNodeInfoSecs)
	}

	// A second pass on a radio that already runs the profile must write nothing:
	// the device's own push has already updated what the panel reads.
	before := conn.adminCount()
	rep, err = h.ApplySOSNAProfile(context.Background())
	if err != nil {
		t.Fatalf("second pass: %v", err)
	}
	if got := conn.adminCount() - before; got != 0 {
		t.Fatalf("the second pass wrote %d frames, want an idempotent no-op", got)
	}
	if len(rep.Changed) != 0 {
		t.Fatalf("the second pass reported changes: %v", rep.Changed)
	}
}

// TestApplySOSNAProfileNeedsTheRadio: with no session there is nothing to
// configure, and the panel gets an error instead of a silent success.
func TestApplySOSNAProfileNeedsTheRadio(t *testing.T) {
	h, _ := profileHub(t)
	h.mu.Lock()
	h.conn = nil
	h.mu.Unlock()
	if _, err := h.ApplySOSNAProfile(context.Background()); err == nil || !strings.Contains(err.Error(), "not connected") {
		t.Fatalf("error = %v, want the missing radio", err)
	}
}
