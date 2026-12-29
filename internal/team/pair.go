package team

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	mrand "math/rand/v2"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/peer"
	"github.com/Siddhant-Kashyap/sendfast-cli/internal/signaling"
)

// pair keeps the direct link between us and one other member alive.
//
// Both sides hold a random secret, handed out when the newer one was approved.
// It gives them a private room code to meet under, and authenticates every
// signal they exchange there. SDP carries the DTLS fingerprints, so nobody who
// lacks the secret (another client or the signaling server) can take the
// other end's place.
//
// The signaling socket is only open while the link is being set up or
// repaired: the server allows few sockets per network, and many members can
// share one.
type pair struct {
	self, remote string
	secret       []byte
	wsURL, ua    string
	conn         *peer.Connection
	ctx          context.Context
	cancel       context.CancelFunc
	wake         chan struct{}

	mu       sync.Mutex
	cl       *signaling.Client
	link     *peer.Link
	lastUsed time.Time
}

// signed is the signal payload: D is the real one, M its MAC.
type signed struct {
	D []byte `json:"d"`
	M []byte `json:"m"`
}

var (
	errNoSocket  = errors.New("signaling socket is not open")
	signalLinger = 5 * time.Second
)

func newPair(ctx context.Context, wsURL string, o Options, self, remote string, secret []byte, onLink func(*peer.Link), onLost func()) *pair {
	pctx, cancel := context.WithCancel(ctx)
	p := &pair{self: self, remote: remote, secret: secret, wsURL: wsURL, ua: o.UserAgent, ctx: pctx, cancel: cancel, wake: make(chan struct{}, 1)}
	p.conn = peer.New(p, peer.Options{Server: o.Server, ForceRelay: o.ForceRelay, UserAgent: o.UserAgent})
	p.conn.OnLink = func(l *peer.Link) {
		p.mu.Lock()
		p.link = l
		p.lastUsed = time.Now()
		p.mu.Unlock()
		onLink(l)
	}
	p.conn.OnLost = func() {
		p.mu.Lock()
		p.link = nil
		p.mu.Unlock()
		p.conn.SetRemote("") // renegotiate once both are back in the pair room
		onLost()
		p.poke()
	}
	go p.run()
	return p
}

// Self implements peer.Signaler.
func (p *pair) Self() string { return p.self }

// Signal implements peer.Signaler. Without a socket the signal is dropped and
// a socket is opened; peer.Connection repeats what matters.
func (p *pair) Signal(data any) error {
	b, err := json.Marshal(data)
	if err != nil {
		return err
	}
	p.mu.Lock()
	cl := p.cl
	p.lastUsed = time.Now()
	p.mu.Unlock()
	if cl == nil {
		p.poke()
		return errNoSocket
	}
	return cl.Signal(signed{D: b, M: p.mac(p.self, b)})
}

// Linked reports the link to the server if the signaling socket is still open.
func (p *pair) Linked(took time.Duration, route string) {
	p.mu.Lock()
	cl := p.cl
	p.mu.Unlock()
	if cl != nil {
		cl.Linked(took, route)
	}
}

func (p *pair) poke() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (p *pair) mac(from string, b []byte) []byte {
	h := hmac.New(sha256.New, p.secret)
	h.Write([]byte("signal|" + from + "|"))
	h.Write(b)
	return h.Sum(nil)
}

// room is the code both sides derive from their secret.
func (p *pair) room() string {
	const alphabet = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
	h := hmac.New(sha256.New, p.secret)
	h.Write([]byte("room"))
	sum := h.Sum(nil)
	code := make([]byte, 6)
	for i := range code {
		code[i] = alphabet[int(sum[i])%len(alphabet)]
	}
	return string(code)
}

func (p *pair) settled() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.link != nil && p.link.PC.ConnectionState() == webrtc.PeerConnectionStateConnected && time.Since(p.lastUsed) > signalLinger
}

func (p *pair) run() {
	fails := 0
	for p.ctx.Err() == nil {
		if p.settled() {
			select {
			case <-p.wake:
			case <-p.ctx.Done():
				return
			}
		}
		if p.meet() {
			fails = 0
			continue
		}
		fails = min(fails+1, 5)
		// Jittered, so members behind one address don't hit rate limits together.
		if !sleep(p.ctx, time.Duration(float64(fails)*2000*(0.5+mrand.Float64()))*time.Millisecond) {
			return
		}
	}
}

// meet stays in the pair room until the link is settled. False means it failed.
func (p *pair) meet() bool {
	cl, err := signaling.DialAs(p.ctx, p.wsURL, p.ua, p.self)
	if err != nil {
		return false
	}
	p.mu.Lock()
	p.cl = cl
	p.lastUsed = time.Now()
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		p.cl = nil
		p.mu.Unlock()
		go cl.Close()
	}()
	if cl.JoinOrCreate(p.room()) != nil {
		return false
	}
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	present := false // the other side is in the room too
	for {
		select {
		case <-p.ctx.Done():
			return true
		case <-p.wake:
			// The link died while we were both still here: nobody will
			// "join" again, so start over right away.
			p.mu.Lock()
			lost := p.link == nil
			p.mu.Unlock()
			if lost && present {
				p.conn.SetRemote(p.remote)
			}
		case <-tick.C:
			if p.settled() {
				return true
			}
		case m := <-cl.Messages():
			switch m.Type {
			case "joined", "peer-joined":
				if m.Peer == p.remote {
					present = true
					p.conn.SetRemote(p.remote)
				}
			case "peer-left":
				if m.Peer == p.remote {
					present = false
				}
			case "signal":
				var s signed
				if json.Unmarshal(m.Data, &s) == nil && hmac.Equal(s.M, p.mac(p.remote, s.D)) {
					p.mu.Lock()
					p.lastUsed = time.Now()
					p.mu.Unlock()
					p.conn.HandleSignal(s.D)
				}
			case "error":
				return false
			}
		}
	}
}

func (p *pair) close() {
	p.cancel()
	p.conn.Close()
}

func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-time.After(d):
		return true
	case <-ctx.Done():
		return false
	}
}
