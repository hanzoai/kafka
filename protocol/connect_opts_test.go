package protocol

import (
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/nats-io/nats.go"
	"hanzo.ai/kafka/types"
)

type spyDialer struct {
	called atomic.Bool
	got    string
}

func (s *spyDialer) Dial(_, address string) (net.Conn, error) {
	s.called.Store(true)
	s.got = address
	return nil, errors.New("spy dialer intercepted")
}

func TestConnectForwardsNATSOptions(t *testing.T) {
	spy := &spyDialer{}
	b := NewBroker(&types.Configuration{
		PubSubUrl: "nats://pubsub.zt:4222",
	})
	err := b.Connect(nats.SetCustomDialer(spy))
	if err == nil {
		b.Shutdown()
		t.Fatal("expected spy dialer error")
	}
	if !spy.called.Load() {
		t.Fatalf("Connect did not invoke custom dialer; err=%v", err)
	}
	if spy.got != "pubsub.zt:4222" {
		t.Fatalf("custom dialer address = %q, want pubsub.zt:4222", spy.got)
	}
	if strings.Contains(err.Error(), "no such host") {
		t.Fatalf("unexpected DNS lookup error: %v", err)
	}
}

func TestServeForwardsNATSOptions(t *testing.T) {
	spy := &spyDialer{}
	b := NewBroker(&types.Configuration{
		PubSubUrl: "nats://pubsub.zt:4222",
	})
	err := b.Serve(nats.SetCustomDialer(spy))
	if err == nil {
		b.Shutdown()
		t.Fatal("expected spy dialer error")
	}
	if !spy.called.Load() {
		t.Fatalf("Serve did not invoke custom dialer; err=%v", err)
	}
	if spy.got != "pubsub.zt:4222" {
		t.Fatalf("custom dialer address = %q, want pubsub.zt:4222", spy.got)
	}
}
