// Package session wires signaling, the peer link and the transfer engine into
// one room session. Both the CLI and the MCP server use it.
package session

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/peer"
	"github.com/Siddhant-Kashyap/sendfast-cli/internal/signaling"
	"github.com/Siddhant-Kashyap/sendfast-cli/internal/transfer"
)

// DefaultServer is the public sendFast deployment.
const DefaultServer = "https://sendfilefast.strk-labs.com"

// Event is something that happened in the session (also the --json output).
type Event struct {
	Event string         `json:"event"` // room | peer | link | transfer | error
	Code  string         `json:"code,omitempty"`
	Link  string         `json:"link,omitempty"`
	State string         `json:"state,omitempty"`
	Kind  string         `json:"kind,omitempty"`
	Name  string         `json:"name,omitempty"`
	Route string         `json:"route,omitempty"`
	Info  *transfer.Info `json:"transfer,omitempty"`
	Error string         `json:"error,omitempty"`
}

// Options configure a session.
type Options struct {
	Server     string
	ForceRelay bool
	Kind       string // announced to the other side: agent | cli
	Name       string // e.g. "Claude Code · sid-laptop"
	UserAgent  string
	Decide     func(transfer.Info) transfer.Decision
	OnEvent    func(Event)
}

// Session is one room.
type Session struct {
	Code   string
	Link   string
	Engine *transfer.Engine

	opts Options
	sig  *signaling.Client
	conn *peer.Connection

	mu        sync.Mutex
	remote    string
	link      *peer.Link
	connected bool
	everPeer  bool
	peerLeft  chan struct{}
	closeOnce sync.Once
	ctx       context.Context
	cancel    context.CancelFunc
}

// Open creates a room (code == "") or joins one, and returns once the server
// has confirmed it.
func Open(ctx context.Context, code string, o Options) (*Session, error) {
	if o.Server == "" {
		o.Server = DefaultServer
	}
	if o.OnEvent == nil {
		o.OnEvent = func(Event) {}
	}
	wsURL, err := signaling.WSURL(o.Server)
	if err != nil {
		return nil, err
	}
	sig, err := signaling.Dial(ctx, wsURL, o.UserAgent)
	if err != nil {
		return nil, err
	}
	sctx, cancel := context.WithCancel(context.Background())
	s := &Session{opts: o, sig: sig, Engine: transfer.NewEngine(), peerLeft: make(chan struct{}, 1), ctx: sctx, cancel: cancel}
	s.Engine.Kind, s.Engine.Name, s.Engine.Decide = o.Kind, o.Name, o.Decide
	s.Engine.OnUpdate = func(i transfer.Info) { o.OnEvent(Event{Event: "transfer", Info: &i}) }
	s.Engine.OnHello = func(kind, name string) { o.OnEvent(Event{Event: "peer", State: "hello", Kind: kind, Name: name}) }

	s.conn = peer.New(sig, peer.Options{Server: o.Server, ForceRelay: o.ForceRelay, UserAgent: o.UserAgent})
	s.conn.OnLink = func(l *peer.Link) {
		s.mu.Lock()
		s.connected = true
		s.link = l
		s.mu.Unlock()
		s.Engine.Attach(l)
		// The channels are open, so ICE has a selected pair: the route is known now.
		go o.OnEvent(Event{Event: "link", State: "connected", Route: l.Route()})
	}
	s.conn.OnLost = func() {
		s.mu.Lock()
		s.connected = false
		s.link = nil
		s.mu.Unlock()
		s.Engine.Detach()
	}
	s.conn.OnState = func(st string) {
		if st != "connected" {
			o.OnEvent(Event{Event: "link", State: st})
		}
	}
	sig.OnStatus = func(up bool) {
		if !up {
			o.OnEvent(Event{Event: "link", State: "signaling-reconnecting"})
		}
	}

	ready := make(chan error, 1)
	go s.loop(ready)
	if code == "" {
		err = sig.Create()
	} else {
		err = sig.Join(code)
	}
	if err == nil {
		select {
		case err = <-ready:
		case <-time.After(20 * time.Second):
			err = errors.New("the signaling server did not answer")
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	if err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func (s *Session) loop(ready chan<- error) {
	first := true
	for {
		var m signaling.Msg
		select {
		case m = <-s.sig.Messages():
		case <-s.ctx.Done():
			return
		}
		switch m.Type {
		case "created", "joined":
			if first {
				first = false
				s.Code = m.Code
				s.Link = fmt.Sprintf("%s/?r=%s", strings.TrimRight(s.opts.Server, "/"), m.Code)
				s.opts.OnEvent(Event{Event: "room", Code: s.Code, Link: s.Link})
				ready <- nil
			}
			if m.Type == "joined" && m.Peer != "" {
				s.setRemote(m.Peer)
			}
		case "peer-joined":
			s.setRemote(m.Peer)
		case "peer-left":
			s.mu.Lock()
			if s.remote == m.Peer {
				s.remote = ""
			}
			s.mu.Unlock()
			s.conn.SetRemote("")
			s.opts.OnEvent(Event{Event: "peer", State: "left"})
			select {
			case s.peerLeft <- struct{}{}:
			default:
			}
		case "signal":
			s.conn.HandleSignal(m.Data)
		case "error":
			if first {
				first = false
				ready <- errors.New(m.Error)
			} else {
				s.opts.OnEvent(Event{Event: "error", Error: m.Error})
			}
		}
	}
}

func (s *Session) setRemote(p string) {
	s.mu.Lock()
	s.remote = p
	s.everPeer = true
	s.mu.Unlock()
	s.opts.OnEvent(Event{Event: "peer", State: "joined"})
	s.conn.SetRemote(p)
}

// PeerLeft fires each time the other peer leaves the room.
func (s *Session) PeerLeft() <-chan struct{} { return s.peerLeft }

// Connected reports whether a data link is up.
func (s *Session) Connected() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.connected
}

// Route is the current network path (lan | internet | relay), "" if unknown.
func (s *Session) Route() string {
	s.mu.Lock()
	l := s.link
	s.mu.Unlock()
	if l == nil {
		return ""
	}
	return l.Route()
}

// HadPeer reports whether anyone ever joined.
func (s *Session) HadPeer() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.everPeer
}

// Close leaves the room and stops everything. Partial downloads are removed.
func (s *Session) Close() {
	s.closeOnce.Do(func() {
		s.Engine.Close()
		s.conn.Close()
		s.sig.Close()
		s.cancel()
	})
}
