package peer

import (
	"testing"

	"github.com/pion/webrtc/v4"
)

// Messages that arrive before anyone listens are delivered, in order.
func TestEarlyMessages(t *testing.T) {
	ch := &webrtc.DataChannel{}
	g := &gate{}
	l := &Link{gates: map[*webrtc.DataChannel]*gate{ch: g}}
	got := ""
	g.receive(webrtc.DataChannelMessage{Data: []byte("1")})
	g.receive(webrtc.DataChannelMessage{Data: []byte("2")})
	l.OnMessage(ch, func(m webrtc.DataChannelMessage) { got += string(m.Data) })
	g.receive(webrtc.DataChannelMessage{Data: []byte("3")})
	if got != "123" {
		t.Fatalf("got %q", got)
	}
}
