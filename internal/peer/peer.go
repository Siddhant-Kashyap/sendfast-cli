// Package peer keeps a WebRTC link to the other peer alive across failures.
// It is a port of the web app's peer.ts and must stay wire-compatible with it.
//
// Roles are deterministic: the peer with the smaller id is the initiator and
// always creates offers. Each offer starts a new session (sid); stale messages
// for older sessions are ignored. When a link dies a fresh session is
// negotiated automatically and transfers resume on it. The non-initiator asks
// for a new session by sending {need:true}.
//
// A brief hiccup (ICE "disconnected") is repaired first with an ICE restart on
// the same connection, so the data channels survive. Only if that doesn't
// recover within disconnectGrace is the connection rebuilt.
//
// Channels are negotiated (fixed ids) on both sides:
//
//	id 0    -> "control": ordered, reliable, JSON
//	id 1..N -> "data-i":  unordered, reliable, binary chunks
package peer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/signaling"
)

const (
	DataChannelCount   = 4
	connectTimeout     = 20 * time.Second
	iceRestartAfter    = 1500 * time.Millisecond
	iceRestartRetry    = 6 * time.Second
	disconnectGrace    = 25 * time.Second
	needRetry          = 5 * time.Second
	sctpReceiveBufSize = 16 << 20

	// How often ICE tries a route before giving up on it. pion's default is 7,
	// but it retries every route each time a candidate arrives. They come in a
	// burst, which used up all 7 before the other side was ready to answer, so
	// good direct routes were dropped and connecting took 20 s or more.
	// connectTimeout is what limits the attempt.
	iceMaxChecks = 200
)

// Link is a ready connection: one control channel and N data channels.
type Link struct {
	PC      *webrtc.PeerConnection
	Control *webrtc.DataChannel
	Data    []*webrtc.DataChannel

	gates map[*webrtc.DataChannel]*gate
}

// gate holds messages back until someone listens. The other side may see the
// link open, and send, before our OnLink has run; pion drops messages that
// arrive while a channel has no handler.
type gate struct {
	mu      sync.Mutex
	handler func(webrtc.DataChannelMessage)
	early   []webrtc.DataChannelMessage
}

func (g *gate) receive(m webrtc.DataChannelMessage) {
	g.mu.Lock()
	h := g.handler
	if h == nil {
		g.early = append(g.early, m)
	}
	g.mu.Unlock()
	if h != nil {
		h(m)
	}
}

// OnMessage sets the handler of one of the link's channels, and first gives it
// what already arrived. Use this rather than the channel's own OnMessage. Call
// it when ready to answer, without holding locks the handler takes.
func (l *Link) OnMessage(ch *webrtc.DataChannel, h func(webrtc.DataChannelMessage)) {
	g := l.gates[ch]
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, m := range g.early {
		h(m)
	}
	g.early, g.handler = nil, h
}

// MaxMessageSize is the largest message the remote accepts.
func (l *Link) MaxMessageSize() int {
	if s := l.PC.SCTP(); s != nil {
		if n := s.GetCapabilities().MaxMessageSize; n > 0 {
			return int(n)
		}
	}
	return 64 * 1024
}

// Route describes the selected ICE path: "lan", "internet", "relay" or "".
func (l *Link) Route() string {
	st := l.PC.GetStats()
	var pair *webrtc.ICECandidatePairStats
	for _, s := range st {
		if p, ok := s.(webrtc.ICECandidatePairStats); ok && p.Nominated && p.State == webrtc.StatsICECandidatePairStateSucceeded {
			pp := p
			pair = &pp
			break
		}
	}
	if pair == nil {
		return ""
	}
	local, _ := st[pair.LocalCandidateID].(webrtc.ICECandidateStats)
	remote, _ := st[pair.RemoteCandidateID].(webrtc.ICECandidateStats)
	switch {
	case local.CandidateType == webrtc.ICECandidateTypeRelay || remote.CandidateType == webrtc.ICECandidateTypeRelay:
		return "relay"
	case local.CandidateType == webrtc.ICECandidateTypeHost:
		return "lan"
	default:
		return "internet"
	}
}

// Options configure a Connection.
type Options struct {
	Server     string // site URL, e.g. https://sendfilefast.strk-labs.com (for /api/ice)
	ForceRelay bool   // only use TURN (hides IPs from the other peer)
	UserAgent  string
}

type session struct {
	sid     string
	remote  string
	link    *Link
	pending []webrtc.ICECandidateInit
	ready   bool
	created time.Time
	timers  []*time.Timer
	hiccup  []*time.Timer
}

// Connection negotiates and maintains the link. All state changes run on one
// goroutine (the work queue), mirroring the JS promise chain.
type Connection struct {
	OnLink  func(*Link)
	OnLost  func()
	OnState func(state string) // connecting | connected | reconnecting | idle

	sig  Signaler
	opts Options
	api  *webrtc.API
	work chan func()
	ctx  context.Context
	stop context.CancelFunc

	// owned by the work goroutine
	remote        string
	sess          *session
	needTimer     *time.Timer
	everConnected bool
	waiting       time.Time // since when we have been trying to connect
	disposed      bool
	disposeOnce   sync.Once
}

// Signaler carries signal payloads to the other peer. *signaling.Client is one.
type Signaler interface {
	Self() string // our peer id; the lower id of the two is the initiator
	Signal(data any) error
}

// linkReporter is a Signaler that can tell the server how long connecting took
// and over which route ("lan", "internet", "relay"), for its connection log.
type linkReporter interface {
	Linked(took time.Duration, route string)
}

// New creates a Connection on top of a signaling client. Feed it signal
// messages with HandleSignal and the other peer's id with SetRemote.
func New(sig Signaler, opts Options) *Connection {
	se := webrtc.SettingEngine{}
	se.SetSCTPMaxReceiveBufferSize(sctpReceiveBufSize)
	se.SetICEMaxBindingRequests(iceMaxChecks)
	ctx, cancel := context.WithCancel(context.Background())
	c := &Connection{
		OnLink:  func(*Link) {},
		OnLost:  func() {},
		OnState: func(string) {},
		sig:     sig,
		opts:    opts,
		api:     webrtc.NewAPI(webrtc.WithSettingEngine(se)),
		work:    make(chan func(), 256),
		ctx:     ctx,
		stop:    cancel,
	}
	go func() {
		for {
			select {
			case f := <-c.work:
				f()
			case <-ctx.Done():
				return
			}
		}
	}()
	return c
}

func (c *Connection) do(f func()) {
	select {
	case c.work <- f:
	case <-c.ctx.Done():
	}
}

func (c *Connection) after(d time.Duration, f func()) *time.Timer {
	return time.AfterFunc(d, func() { c.do(f) })
}

func (c *Connection) initiator() bool { return c.remote != "" && c.sig.Self() < c.remote }

// SetRemote sets the other peer's id ("" when the server says they left).
func (c *Connection) SetRemote(peer string) {
	c.do(func() {
		c.remote = peer
		if peer != "" {
			if c.waiting.IsZero() {
				c.waiting = time.Now()
			}
			c.ensure()
		}
	})
}

// HandleSignal processes a signal{data} payload from the other peer.
func (c *Connection) HandleSignal(data json.RawMessage) {
	c.do(func() { c.onSignal(data) })
}

// Close tears everything down.
func (c *Connection) Close() {
	c.disposeOnce.Do(func() {
		done := make(chan struct{})
		c.do(func() {
			c.disposed = true
			if c.needTimer != nil {
				c.needTimer.Stop()
			}
			if c.sess != nil {
				c.drop(c.sess)
			}
			close(done)
		})
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
		c.stop()
	})
}

func (c *Connection) ensure() {
	if c.disposed || c.remote == "" {
		return
	}
	if s := c.sess; s != nil {
		if s.remote == c.remote {
			return
		}
		c.drop(s)
	}
	if c.initiator() {
		c.startSession()
	} else {
		c.requestSession()
	}
}

func (c *Connection) requestSession() {
	if c.needTimer != nil {
		c.needTimer.Stop()
	}
	var ask func()
	ask = func() {
		if c.disposed || c.remote == "" || (c.sess != nil && c.sess.ready) {
			return
		}
		_ = c.sig.Signal(map[string]bool{"need": true})
		c.needTimer = c.after(needRetry, ask)
	}
	ask()
}

func (c *Connection) startSession() {
	if c.disposed || c.remote == "" {
		return
	}
	if c.sess != nil {
		c.drop(c.sess)
	}
	s, err := c.newSession(signaling.RandomID(), c.remote)
	if err != nil {
		logErr(err)
		c.after(time.Second, c.ensure)
		return
	}
	offer, err := s.link.PC.CreateOffer(nil)
	if err == nil {
		err = s.link.PC.SetLocalDescription(offer)
	}
	if err != nil {
		logErr(err)
		return
	}
	_ = c.sig.Signal(sdpSignal{Sid: s.sid, SDP: s.link.PC.LocalDescription()})
}

type sdpSignal struct {
	Sid string                     `json:"sid"`
	SDP *webrtc.SessionDescription `json:"sdp"`
}

type candSignal struct {
	Sid       string                   `json:"sid"`
	Candidate *webrtc.ICECandidateInit `json:"candidate"` // null = end of candidates
}

func (c *Connection) onSignal(raw json.RawMessage) {
	if c.disposed {
		return
	}
	var d map[string]json.RawMessage
	if json.Unmarshal(raw, &d) != nil {
		return
	}
	str := func(k string) string {
		var s string
		_ = json.Unmarshal(d[k], &s)
		return s
	}
	if _, ok := d["restart"]; ok {
		if s := c.sess; c.initiator() && s != nil && s.sid == str("restart") {
			c.restartIce(s)
		}
		return
	}
	if _, ok := d["need"]; ok {
		s := c.sess
		negotiating := s != nil && !s.ready && time.Since(s.created) < connectTimeout
		if c.initiator() && !negotiating {
			c.startSession()
		}
		return
	}
	sid := str("sid")
	if rawSDP, ok := d["sdp"]; ok {
		var sdp webrtc.SessionDescription
		if json.Unmarshal(rawSDP, &sdp) != nil {
			return
		}
		if sdp.Type == webrtc.SDPTypeOffer {
			if c.initiator() || c.remote == "" {
				return
			}
			cur := c.sess
			if cur != nil && cur.sid == sid && cur.link.PC.RemoteDescription() != nil {
				// ICE restart of the live session: renegotiate in place.
				c.answer(cur, sdp)
				return
			}
			if cur != nil {
				c.drop(cur)
			}
			if c.needTimer != nil {
				c.needTimer.Stop()
			}
			s, err := c.newSession(sid, c.remote)
			if err != nil {
				logErr(err)
				return
			}
			c.answer(s, sdp)
			c.flush(s)
		} else if s := c.sess; s != nil && s.sid == sid {
			if err := s.link.PC.SetRemoteDescription(sdp); err != nil {
				logErr(err)
			}
			c.flush(s)
		}
		return
	}
	s := c.sess
	if s == nil || s.sid != sid {
		return
	}
	var cand *webrtc.ICECandidateInit
	if json.Unmarshal(d["candidate"], &cand) != nil || cand == nil || cand.Candidate == "" {
		return
	}
	if s.link.PC.RemoteDescription() != nil {
		_ = s.link.PC.AddICECandidate(*cand)
	} else {
		s.pending = append(s.pending, *cand)
	}
}

func (c *Connection) answer(s *session, offer webrtc.SessionDescription) {
	pc := s.link.PC
	if err := pc.SetRemoteDescription(offer); err != nil {
		logErr(err)
		return
	}
	ans, err := pc.CreateAnswer(nil)
	if err == nil {
		err = pc.SetLocalDescription(ans)
	}
	if err != nil {
		logErr(err)
		return
	}
	_ = c.sig.Signal(sdpSignal{Sid: s.sid, SDP: pc.LocalDescription()})
}

func (c *Connection) flush(s *session) {
	for _, cand := range s.pending {
		_ = s.link.PC.AddICECandidate(cand)
	}
	s.pending = nil
}

func (c *Connection) newSession(sid, remote string) (*session, error) {
	if c.everConnected {
		c.OnState("reconnecting")
	} else {
		c.OnState("connecting")
	}
	cfg := webrtc.Configuration{ICEServers: FetchICEServers(c.opts.Server, c.opts.UserAgent)}
	if c.opts.ForceRelay {
		cfg.ICETransportPolicy = webrtc.ICETransportPolicyRelay
	}
	pc, err := c.api.NewPeerConnection(cfg)
	if err != nil {
		return nil, err
	}
	yes, no := true, false
	mk := func(label string, id uint16, ordered bool) (*webrtc.DataChannel, error) {
		o := ordered
		return pc.CreateDataChannel(label, &webrtc.DataChannelInit{Negotiated: &yes, ID: &id, Ordered: &o})
	}
	control, err := mk("control", 0, true)
	if err != nil {
		pc.Close()
		return nil, err
	}
	data := make([]*webrtc.DataChannel, DataChannelCount)
	for i := range data {
		if data[i], err = mk(fmt.Sprintf("data-%d", i), uint16(i+1), no); err != nil {
			pc.Close()
			return nil, err
		}
	}
	link := &Link{PC: pc, Control: control, Data: data, gates: map[*webrtc.DataChannel]*gate{}}
	for _, ch := range append([]*webrtc.DataChannel{control}, data...) {
		g := &gate{}
		link.gates[ch] = g
		ch.OnMessage(g.receive)
	}
	s := &session{sid: sid, remote: remote, link: link, created: time.Now()}
	c.sess = s

	pc.OnICECandidate(func(cand *webrtc.ICECandidate) {
		c.do(func() {
			if c.sess != s {
				return
			}
			var init *webrtc.ICECandidateInit
			if cand != nil {
				j := cand.ToJSON()
				init = &j
			}
			_ = c.sig.Signal(candSignal{Sid: sid, Candidate: init})
		})
	})

	pc.OnConnectionStateChange(func(st webrtc.PeerConnectionState) {
		c.do(func() { c.onPCState(s, st) })
	})
	for _, ch := range append([]*webrtc.DataChannel{control}, data...) {
		ch.OnClose(func() { c.do(func() { c.lost(s) }) })
	}
	s.timers = append(s.timers, c.after(connectTimeout, func() {
		if !s.ready {
			c.lost(s)
		}
	}))

	var mu sync.Mutex
	open := 0
	for _, ch := range append([]*webrtc.DataChannel{control}, data...) {
		ch.OnOpen(func() {
			mu.Lock()
			open++
			all := open == DataChannelCount+1
			mu.Unlock()
			if !all {
				return
			}
			c.do(func() {
				if c.sess != s {
					return
				}
				s.ready = true
				c.everConnected = true
				if c.needTimer != nil {
					c.needTimer.Stop()
				}
				c.OnState("connected")
				if r, ok := c.sig.(linkReporter); ok && !c.waiting.IsZero() {
					took := time.Since(c.waiting)
					go func() { r.Linked(took, link.Route()) }()
				}
				c.waiting = time.Time{}
				c.OnLink(link)
			})
		})
	}
	return s, nil
}

func (c *Connection) onPCState(s *session, st webrtc.PeerConnectionState) {
	if c.sess != s {
		return
	}
	down := func() bool { return s.link.PC.ConnectionState() != webrtc.PeerConnectionStateConnected }
	switch {
	case st == webrtc.PeerConnectionStateConnected:
		for _, t := range s.hiccup {
			t.Stop()
		}
		s.hiccup = nil
	case st == webrtc.PeerConnectionStateClosed:
		c.lost(s)
	case (st == webrtc.PeerConnectionStateDisconnected || st == webrtc.PeerConnectionStateFailed) && s.ready && len(s.hiccup) == 0:
		restart := func() {
			if down() {
				c.restartIce(s)
			}
		}
		first := iceRestartAfter
		if st == webrtc.PeerConnectionStateFailed {
			first = 0
		}
		s.hiccup = append(s.hiccup, c.after(first, restart))
		for t := iceRestartAfter + iceRestartRetry; t < disconnectGrace; t += iceRestartRetry {
			s.hiccup = append(s.hiccup, c.after(t, restart))
		}
		s.hiccup = append(s.hiccup, c.after(disconnectGrace, func() {
			if down() {
				c.lost(s)
			}
		}))
	case st == webrtc.PeerConnectionStateFailed && !s.ready:
		c.lost(s)
	}
}

func (c *Connection) restartIce(s *session) {
	if c.disposed || c.sess != s {
		return
	}
	if !c.initiator() {
		_ = c.sig.Signal(map[string]string{"restart": s.sid})
		return
	}
	pc := s.link.PC
	if pc.SignalingState() != webrtc.SignalingStateStable {
		return
	}
	offer, err := pc.CreateOffer(&webrtc.OfferOptions{ICERestart: true})
	if err == nil {
		err = pc.SetLocalDescription(offer)
	}
	if err != nil {
		logErr(err)
		return
	}
	_ = c.sig.Signal(sdpSignal{Sid: s.sid, SDP: pc.LocalDescription()})
}

func (c *Connection) lost(s *session) {
	if c.sess != s {
		return
	}
	wasReady := s.ready
	c.drop(s)
	if wasReady {
		c.waiting = time.Now()
		c.OnLost()
	}
	if c.disposed {
		return
	}
	if c.remote != "" {
		c.OnState("reconnecting")
	} else {
		c.OnState("idle")
	}
	c.after(300*time.Millisecond, c.ensure)
}

func (c *Connection) drop(s *session) {
	if c.sess == s {
		c.sess = nil
	}
	for _, t := range append(s.timers, s.hiccup...) {
		t.Stop()
	}
	pc := s.link.PC
	go pc.Close() // Close blocks on DTLS/SCTP shutdown; never stall the work queue
}

// FetchICEServers gets STUN + short-lived TURN credentials from /api/ice.
func FetchICEServers(server, userAgent string) []webrtc.ICEServer {
	fallback := []webrtc.ICEServer{{URLs: []string{"stun:stun.l.google.com:19302"}}}
	req, err := http.NewRequest("GET", strings.TrimRight(server, "/")+"/api/ice", nil)
	if err != nil {
		return fallback
	}
	req.Header.Set("User-Agent", userAgent)
	cl := &http.Client{Timeout: 8 * time.Second}
	res, err := cl.Do(req)
	if err != nil {
		return fallback
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return fallback
	}
	var body struct {
		ICEServers []struct {
			URLs       json.RawMessage `json:"urls"`
			Username   string          `json:"username"`
			Credential string          `json:"credential"`
		} `json:"iceServers"`
	}
	if json.NewDecoder(res.Body).Decode(&body) != nil || len(body.ICEServers) == 0 {
		return fallback
	}
	var out []webrtc.ICEServer
	for _, s := range body.ICEServers {
		var urls []string
		if json.Unmarshal(s.URLs, &urls) != nil {
			var one string
			if json.Unmarshal(s.URLs, &one) != nil {
				continue
			}
			urls = []string{one}
		}
		out = append(out, webrtc.ICEServer{URLs: urls, Username: s.Username, Credential: s.Credential})
	}
	if len(out) == 0 {
		return fallback
	}
	return out
}

// Debug enables internal error logging (to stderr).
var Debug = false

func logErr(err error) {
	if Debug {
		log.Printf("[peer] %v", err)
	}
}
