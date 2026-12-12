package mqtt

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/szporwolik/WarnFlux/internal/core"
)

// TestInformationSkipsAnAbsentBroker pins the fix for the 2026-12-09 outage: with
// the network gone, the information publish used to wait out its whole budget for
// a connection and then look like a callback that ignores its context — which the
// worker answered by switching the capability off. A latest-state snapshot must
// return at once instead: the next poll republishes it.
func TestInformationSkipsAnAbsentBroker(t *testing.T) {
	fc := &fakeClient{connected: false}
	o := newTestOutput(fc)
	// The client exists but was never connected: exactly the broker-down state.
	started := time.Now()
	err := o.PublishInformation(context.Background(), core.InformationMessage{
		Source: "weather", ProducerID: "openmeteo", Key: "home", Kind: "snapshot",
		GeneratedAt: time.Now(), Payload: []byte(`{}`),
	})
	waited := time.Since(started)
	if err == nil {
		t.Fatal("a snapshot reported success with no broker connection")
	}
	if !errors.Is(err, errBrokerNotConnected) {
		t.Fatalf("error = %v, want the not-connected sentinel", err)
	}
	if waited > time.Second {
		t.Fatalf("the publish waited %v for a broker that is not there", waited.Round(time.Millisecond))
	}
}
