package meshtastic

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/kabili207/meshtastic-go/core/proto"
)

// TestRefreshPeerKeysBroadcasts is the operator's key-refresh remedy: it must
// go out as a channel BROADCAST on the asked channel — a direct request would be
// encrypted with the very key that is stale, and a peer that cannot decode it
// would never answer.
func TestRefreshPeerKeysBroadcasts(t *testing.T) {
	conn := &recordingConn{}
	h := attachedHub(t, conn)

	if err := h.RefreshPeerKeys(context.Background(), 1); err != nil {
		t.Fatalf("RefreshPeerKeys: %v", err)
	}
	if len(conn.writes) != 1 {
		t.Fatalf("frames written = %d, want one", len(conn.writes))
	}
	pkt := conn.writes[0].GetPacket()
	if pkt.GetTo() != 0xffffffff {
		t.Fatalf("destination = %08x, want the broadcast id", pkt.GetTo())
	}
	if pkt.GetChannel() != 1 {
		t.Fatalf("channel = %d, want 1", pkt.GetChannel())
	}
	if pkt.GetDecoded().GetPortnum() != pb.PortNum_NODEINFO_APP || !pkt.GetDecoded().GetWantResponse() {
		t.Fatalf("payload = %v, want a NODEINFO_APP request", pkt.GetDecoded())
	}
	if pkt.GetHopLimit() != tracerouteHopLimit {
		t.Fatalf("hop limit = %d, want %d (far nodes must hear the ask)", pkt.GetHopLimit(), tracerouteHopLimit)
	}
	// The placeholder must be in the pairing queue, or the device's answer
	// (queueStatus) would be handed to the next message instead.
	h.sendMu.Lock()
	queued := len(h.echoQueue)
	h.sendMu.Unlock()
	if queued != 1 {
		t.Fatalf("echo queue = %d entries, want the refresh placeholder", queued)
	}

	if err := h.RefreshPeerKeys(context.Background(), 9); err == nil {
		t.Fatal("channel 9 accepted, want the 0-7 bound")
	}
}

// TestRefreshPeerKeysHonoursCancellation pins the request path: a cancelled or
// expired admin request must not put a frame on the air.
func TestRefreshPeerKeysHonoursCancellation(t *testing.T) {
	conn := &recordingConn{}
	h := attachedHub(t, conn)
	if err := h.acquireSend(context.Background()); err != nil {
		t.Fatalf("acquireSend: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := h.RefreshPeerKeys(ctx, 0); err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	h.releaseSend()
	if got := conn.count(); got != 0 {
		t.Fatalf("a cancelled refresh transmitted %d frames", got)
	}
}

// TestEnabledChannelsTracksDeviceRoles pins the channel list the refresh uses:
// only PRIMARY/SECONDARY slots are asked, and a disabled slot is never chosen.
func TestEnabledChannelsTracksDeviceRoles(t *testing.T) {
	h, err := NewHub(Config{Enabled: true, Device: "/dev/fake"}, nil)
	if err != nil {
		t.Fatalf("NewHub: %v", err)
	}
	h.mu.Lock()
	h.channelEnabled = []bool{true, true, false}
	h.mu.Unlock()
	got := h.EnabledChannels()
	if len(got) != 2 || got[0] != 0 || got[1] != 1 {
		t.Fatalf("enabled channels = %v, want [0 1]", got)
	}
	_ = time.Second
}
