package meshtastic

import (
	"context"
	"strings"
	"testing"
	"time"

	pb "github.com/kabili207/meshtastic-go/core/proto"
	"github.com/kabili207/meshtastic-go/transport/client"
	"google.golang.org/protobuf/proto"
)

// TestTracerouteGapRespectsTheFirmware pins the pacing bug: the device refuses
// a second TRACEROUTE_APP from the same client within 30 seconds, so a re-send
// every 12 s never left the radio and the panel waited out the whole window for
// an answer to a frame that was never transmitted.
func TestTracerouteGapRespectsTheFirmware(t *testing.T) {
	if tracerouteProbeGap < 30*time.Second {
		t.Fatalf("probe gap = %v, want at least the firmware's 30 s traceroute limit", tracerouteProbeGap)
	}
}

// TestTracerouteRefusalIsReportedNowhereToWait: a probe the device rejects must
// be reported immediately with the device's reason, not turned into "the
// destination stayed silent" after the whole timeout.
func TestTracerouteRefusalIsReported(t *testing.T) {
	conn := &answeringConn{refuse: map[int]pb.Routing_Error{0: pb.Routing_RATE_LIMIT_EXCEEDED}}
	h := attachedHub(t, conn)
	conn.hub = h

	started := time.Now()
	_, err := h.Traceroute(context.Background(), "11111111", 30*time.Second)
	waited := time.Since(started)
	if err == nil {
		t.Fatal("a refused probe reported success")
	}
	if !strings.Contains(err.Error(), "refused") {
		t.Fatalf("error = %v, want the device's refusal", err)
	}
	if waited > 10*time.Second {
		t.Fatalf("the refused probe waited %v before reporting", waited.Round(time.Millisecond))
	}
	// The placeholder must not survive a refused frame: it would claim the next
	// answer the device reports.
	h.sendMu.Lock()
	left := len(h.echoQueue)
	h.sendMu.Unlock()
	if left != 0 {
		t.Fatalf("echo queue = %d entries after a refused probe, want none", left)
	}
}

// TestTracerouteAnswersFromTheDestination: the native round trip must still work
// — the answer arrives as a raw TRACEROUTE_APP frame (what firmware 2.x sends
// back to the client) and the probe resolves with reached=true.
func TestTracerouteAnswersFromTheDestination(t *testing.T) {
	conn := &directAnswerConn{dest: 0x11111111}
	h := attachedHub(t, conn)
	conn.hub = h

	res, err := h.Traceroute(context.Background(), "11111111", 10*time.Second)
	if err != nil {
		t.Fatalf("Traceroute: %v", err)
	}
	if !res.Reached {
		t.Fatalf("reached = false, want the destination's own answer: %+v", res)
	}
	if len(res.Hops) != 1 || res.Hops[0].ID != "11111111" {
		t.Fatalf("hops = %+v, want the answering node alone", res.Hops)
	}
	if res.Hops[0].SNR == 0 {
		t.Errorf("the answer carried no SNR: %+v", res.Hops[0])
	}
}

// directAnswerConn answers every TRACEROUTE_APP frame the way firmware 2.x does:
// the destination sends its own RouteDiscovery back on the same port.
type directAnswerConn struct {
	hub  *Hub
	dest uint32
}

func (c *directAnswerConn) Connect(context.Context) error                   { return nil }
func (c *directAnswerConn) IsConnected() bool                               { return true }
func (c *directAnswerConn) Stop() error                                     { return nil }
func (c *directAnswerConn) State() *client.DeviceState                      { return nil }
func (c *directAnswerConn) SetPacketHandler(func(*pb.MeshPacket))           {}
func (c *directAnswerConn) Handle(proto.Message, func(proto.Message) error) {}

func (c *directAnswerConn) SendToRadio(msg *pb.ToRadio) error {
	pkt := msg.GetPacket()
	if pkt == nil || pkt.GetDecoded().GetPortnum() != pb.PortNum_TRACEROUTE_APP {
		return nil
	}
	rd := &pb.RouteDiscovery{SnrTowards: []int32{60}, SnrBack: []int32{51}}
	payload, err := proto.Marshal(rd)
	if err != nil {
		return err
	}
	go func() {
		time.Sleep(20 * time.Millisecond)
		c.hub.handlePacket(&pb.MeshPacket{
			From: c.dest,
			To:   0,
			PayloadVariant: &pb.MeshPacket_Decoded{Decoded: &pb.Data{
				Portnum: pb.PortNum_TRACEROUTE_APP,
				Payload: payload,
			}},
		})
	}()
	return nil
}
