package team

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	mrand "math/rand/v2"
	"strings"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/peer"
	"github.com/Siddhant-Kashyap/sendfast-cli/internal/signaling"
)

// lobbyMsg is what host and newcomer exchange in the lobby. The newcomer
// repeats its hello every second until it is let in or turned away, and the
// host answers each one, so a lost message never matters.
type lobbyMsg struct {
	T       string         `json:"t"` // team-hello | team-welcome | team-reject
	Role    string         `json:"role,omitempty"`
	ID      string         `json:"id,omitempty"`
	Name    string         `json:"name,omitempty"`
	Order   int            `json:"order,omitempty"`
	Members []introduction `json:"members,omitempty"`
	Reason  string         `json:"reason,omitempty"`

	// For the matching number, see number.go.
	Commit []byte `json:"commit,omitempty"` // newcomer, from the start
	Nonce  []byte `json:"nonce,omitempty"`  // host: after the commit; newcomer: after the host's
}

func sendLobby(l *peer.Link, m lobbyMsg) {
	b, _ := json.Marshal(m)
	_ = l.Control.SendText(string(b))
}

// ---- host ---------------------------------------------------------------------

// visitor is whoever is in the lobby with the host. Fields are guarded by Team.mu.
type visitor struct {
	sigID    string
	conn     *peer.Connection
	link     *peer.Link // a visitor gets one link; a new one means asking again
	used     bool
	first    *lobbyMsg // its first hello: id, name and commitment are fixed by it
	nonce    []byte    // ours, picked after the commitment
	req      Request   // set once the matching number is known
	answer   *lobbyMsg // our decision, only ever sent on link
	conflict chan struct{}
}

func (v *visitor) pending() bool { return v.req.ID != "" && v.answer == nil }

// hostLoop keeps the lobby open whenever we are the host.
func (t *Team) hostLoop(cl *signaling.Client) {
	full := 0
	for t.ctx.Err() == nil {
		t.mu.Lock()
		host := t.isHostLocked()
		t.mu.Unlock()
		if !host {
			select {
			case <-t.hostWake:
			case <-t.ctx.Done():
			}
			continue
		}
		if cl == nil {
			var err error
			if cl, err = signaling.Dial(t.ctx, t.wsURL, t.opts.UserAgent); err == nil {
				err = cl.JoinOrCreate(t.code)
			}
			if err != nil {
				if cl != nil {
					go cl.Close()
					cl = nil
				}
				sleep(t.ctx, 3*time.Second)
				continue
			}
		}
		out := make(chan struct{})
		t.mu.Lock()
		t.lobby = out
		t.mu.Unlock()
		pause, err := t.hostLobby(cl)
		if err != nil && err.Error() == "room is full" && full < 5 {
			// Usually the previous host and its last visitor on their way out.
			full++
			pause = 500 * time.Millisecond
		} else if err == nil {
			full = 0
		}
		go func(cl *signaling.Client) {
			cl.Close()
			close(out)
		}(cl)
		cl = nil
		sleep(t.ctx, pause)
	}
	if cl != nil {
		cl.Close()
	}
}

// hostLobby serves the lobby until we stop hosting. After an error, or if an
// older member hosts already, wait for pause before trying again.
func (t *Team) hostLobby(cl *signaling.Client) (pause time.Duration, err error) {
	conflict := make(chan struct{}, 1)
	setVisitor := func(v *visitor) {
		t.mu.Lock()
		old := t.visitor
		t.visitor = v
		t.mu.Unlock()
		if old != nil {
			go old.conn.Close()
		}
	}
	defer setVisitor(nil)
	var cur *visitor
	arrive := func(id string) {
		if id == "" {
			return
		}
		if cur == nil || cur.sigID != id {
			cur = &visitor{sigID: id, conflict: conflict}
			v := cur
			v.conn = peer.New(cl, peer.Options{Server: t.opts.Server, ForceRelay: t.opts.ForceRelay, UserAgent: t.opts.UserAgent})
			v.conn.OnLink = func(l *peer.Link) {
				t.mu.Lock()
				again := v.used
				if !again {
					v.link, v.used = l, true
				}
				t.mu.Unlock()
				if again {
					return // whatever we approved, it was not this link
				}
				l.OnMessage(l.Control, func(m webrtc.DataChannelMessage) { t.onVisitor(v, l, m.Data) })
				t.greet(l, "host", nil)
			}
			v.conn.OnLost = func() {
				t.mu.Lock()
				v.link = nil
				t.mu.Unlock()
			}
			setVisitor(v)
		}
		cur.conn.SetRemote(id)
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-t.ctx.Done():
			return 0, nil
		case <-t.leaving:
			return 0, nil
		case <-conflict:
			return 30 * time.Second, nil // an older member hosts already
		case <-tick.C:
			t.mu.Lock()
			host := t.isHostLocked()
			t.mu.Unlock()
			if !host {
				return 0, nil
			}
		case m := <-cl.Messages():
			switch m.Type {
			case "joined", "peer-joined":
				arrive(m.Peer)
			case "peer-left":
				if cur != nil && cur.sigID == m.Peer {
					cur = nil
					setVisitor(nil)
				}
			case "signal":
				if cur != nil {
					cur.conn.HandleSignal(m.Data)
				}
			case "error":
				return 5 * time.Second, errors.New(m.Error)
			}
		}
	}
}

// greet announces us. The plain hello lets a browser that opened the code show a name.
func (t *Team) greet(l *peer.Link, role string, commit []byte) {
	b, _ := json.Marshal(map[string]string{"t": "hello", "kind": "agent", "name": t.opts.Name})
	_ = l.Control.SendText(string(b))
	t.mu.Lock()
	m := lobbyMsg{T: "team-hello", Role: role, ID: t.self, Name: t.opts.Name, Order: t.order, Commit: commit}
	t.mu.Unlock()
	sendLobby(l, m)
}

func (t *Team) onVisitor(v *visitor, l *peer.Link, raw []byte) {
	var m lobbyMsg
	if json.Unmarshal(raw, &m) != nil || m.T != "team-hello" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.visitor != v || v.link != l || t.state != Joined {
		return
	}
	if m.Role == "host" {
		if before(info{ID: m.ID, Order: m.Order}, info{ID: t.self, Order: t.order}) {
			select {
			case v.conflict <- struct{}{}:
			default:
			}
		}
		return
	}
	if v.first == nil {
		if !idRe.MatchString(m.ID) || m.ID == t.self || t.members[m.ID] != nil || len(m.Commit) != sha256.Size {
			return
		}
		m.Name = cleanName(m.Name)
		v.first, v.nonce = &m, newSecret()
		if len(t.members)+1 >= MaxMembers {
			v.answer = &lobbyMsg{T: "team-reject", Reason: "the team is full"}
		}
	}
	switch {
	case v.answer != nil:
		sendLobby(l, *v.answer)
	case v.req.ID != "":
	case len(m.Nonce) == 0:
		sendLobby(l, lobbyMsg{T: "team-hello", Role: "host", ID: t.self, Name: t.opts.Name, Order: t.order, Nonce: v.nonce})
	case hmac.Equal(commitment(m.Nonce), v.first.Commit):
		mine, theirs, err := certs(l)
		if err != nil {
			return
		}
		v.req = Request{ID: v.first.ID, Name: v.first.Name, Number: matchingNumber(
			party{mine, t.self, t.opts.Name, v.nonce},
			party{theirs, v.first.ID, v.first.Name, m.Nonce})}
		t.emitLocked(Event{Type: "join_request", Agent: v.req.ID, Name: v.req.Name, Number: v.req.Number})
	}
}

// Answer lets a newcomer in or turns it away. id comes from Snapshot.Requests.
func (t *Team) Answer(id string, allow bool) (Request, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.joinedLocked(); err != nil {
		return Request{}, err
	}
	v := t.visitor
	if v == nil || !v.pending() || v.link == nil || v.req.ID != id {
		return Request{}, errors.New("that agent is not waiting for approval (it may have left)")
	}
	if !allow {
		v.answer = &lobbyMsg{T: "team-reject", Reason: "the other side declined"}
	} else {
		if len(t.members)+1 >= MaxMembers {
			return Request{}, errors.New("the team is full")
		}
		me := introduction{info: info{ID: t.self, Name: t.opts.Name, Order: t.order}, Secret: newSecret()}
		fresh := info{ID: v.req.ID, Name: v.req.Name, Order: t.order}
		v.answer = &lobbyMsg{T: "team-welcome", Members: []introduction{me}}
		others := t.sortedLocked()
		for _, m := range others {
			fresh.Order = max(fresh.Order, m.Order)
		}
		fresh.Order++
		for _, m := range others {
			secret := newSecret()
			v.answer.Members = append(v.answer.Members, introduction{info: m.info, Secret: secret})
			data, err := encode(introduction{info: fresh, Secret: secret})
			if err != nil {
				return Request{}, err
			}
			t.queueLocked(m, "member", data)
		}
		v.answer.Order = fresh.Order
		t.addLocked(introduction{info: fresh, Secret: me.Secret})
	}
	sendLobby(v.link, *v.answer)
	return v.req, nil
}

// ---- newcomer -------------------------------------------------------------------

// Join asks to be let into a team. It returns once the code is known to be
// valid; the state stays Waiting until the host answers.
func Join(ctx context.Context, code string, o Options) (*Team, error) {
	t, err := newTeam(o)
	if err != nil {
		return nil, err
	}
	t.code, t.state = strings.ToUpper(strings.TrimSpace(code)), Waiting
	first := make(chan error, 1)
	go t.joinLoop(first)
	select {
	case err = <-first:
	case <-ctx.Done():
		err = ctx.Err()
	}
	if err != nil {
		t.cancel()
		return nil, err
	}
	go t.maintain()
	return t, nil
}

func (t *Team) joinLoop(first chan error) {
	report := func(err error) {
		select {
		case first <- err: // buffered: only the first one is read
		default:
		}
	}
	missing, known := 0, false
	for t.ctx.Err() == nil {
		cl, err := signaling.Dial(t.ctx, t.wsURL, t.opts.UserAgent)
		if err == nil {
			err = cl.Join(t.code)
		}
		if err != nil {
			report(err)
		} else {
			err = t.joinLobby(cl, func() { missing, known = 0, true; report(nil) })
		}
		if cl != nil {
			go cl.Close()
		}
		var done finished
		switch {
		case err == nil:
			t.hostLoop(nil)
			return
		case errors.As(err, &done):
			report(err)
			t.finish(done)
			return
		case err.Error() == "room not found":
			// Between two hosts the room is briefly gone, so look again
			// before calling the code wrong.
			missing++
			if !known && missing < 5 {
				sleep(t.ctx, time.Second)
				continue
			}
			report(err)
			if missing > 5 {
				t.finish(finished{Failed, "the team no longer exists"})
				return
			}
		default:
			report(nil) // e.g. someone else is in the lobby: keep trying
		}
		sleep(t.ctx, time.Duration(3000+mrand.IntN(3000))*time.Millisecond)
	}
}

// finished is a final answer to our request to join.
type finished struct{ state, reason string }

func (f finished) Error() string { return f.reason }

func (t *Team) finish(f finished) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.state != Waiting {
		return
	}
	t.state, t.reason = f.state, f.reason
	t.emitLocked(Event{Type: f.state, Text: f.reason})
}

// joinLobby waits in the lobby. nil means we are in; finished is final;
// any other error means try again.
func (t *Team) joinLobby(cl *signaling.Client, found func()) error {
	conn := peer.New(cl, peer.Options{Server: t.opts.Server, ForceRelay: t.opts.ForceRelay, UserAgent: t.opts.UserAgent})
	defer func() { go conn.Close() }()
	links := make(chan *peer.Link, 4)
	msgs := make(chan lobbyMsg, 16)
	conn.OnLink = func(l *peer.Link) {
		l.OnMessage(l.Control, func(m webrtc.DataChannelMessage) {
			var x lobbyMsg
			if json.Unmarshal(m.Data, &x) == nil && strings.HasPrefix(x.T, "team-") {
				select {
				case msgs <- x:
				default:
				}
			}
		})
		select {
		case links <- l:
		default:
		}
	}
	conn.OnLost = func() {
		select {
		case links <- nil:
		default:
		}
	}
	// Each attempt is a new request, with its own id, link and number.
	t.mu.Lock()
	t.self, t.number = signaling.RandomID(), ""
	hello := lobbyMsg{T: "team-hello", Role: "join", ID: t.self, Name: t.opts.Name}
	t.mu.Unlock()
	nonce := newSecret()
	hello.Commit = commitment(nonce)
	var link *peer.Link
	var linkedAt time.Time
	isTeam := false
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-t.ctx.Done():
			return t.ctx.Err()
		case l := <-links:
			if l == nil || link != nil {
				return errors.New("the connection to the host was lost")
			}
			link, linkedAt = l, time.Now()
			t.greet(link, "join", hello.Commit)
		case <-tick.C:
			if link == nil {
				continue
			}
			if !isTeam && time.Since(linkedAt) > 10*time.Second {
				return finished{Failed, "that code is a file room, not a team"}
			}
			sendLobby(link, hello)
		case m := <-msgs:
			isTeam = true
			switch {
			case m.T == "team-hello" && m.Role != "host":
				return errors.New("only another newcomer is here")
			case m.T == "team-hello" && link != nil && len(m.Nonce) == 32 && hello.Nonce == nil:
				mine, theirs, err := certs(link)
				if err != nil {
					return err
				}
				hello.Nonce = nonce
				number := matchingNumber(party{theirs, m.ID, m.Name, m.Nonce}, party{mine, hello.ID, hello.Name, nonce})
				t.mu.Lock()
				t.number = number
				t.emitLocked(Event{Type: "waiting", Name: cleanName(m.Name), Number: number})
				t.mu.Unlock()
				sendLobby(link, hello)
			case m.T == "team-welcome" && hello.Nonce == nil:
				return errors.New("the host skipped the matching number")
			case m.T == "team-reject":
				return finished{Rejected, m.Reason}
			case m.T == "team-welcome":
				return t.welcome(m)
			}
		case m := <-cl.Messages():
			switch m.Type {
			case "joined", "peer-joined":
				found()
				if m.Peer != "" {
					conn.SetRemote(m.Peer)
				}
			case "peer-left":
				conn.SetRemote("")
				if link != nil {
					return errors.New("the host left") // ask the next one
				}
			case "signal":
				conn.HandleSignal(m.Data)
			case "error":
				return errors.New(m.Error)
			}
		}
	}
}

func (t *Team) welcome(m lobbyMsg) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.state != Waiting {
		return finished{t.state, t.reason}
	}
	t.state, t.order, t.number = Joined, m.Order, ""
	t.emitLocked(Event{Type: "approved"})
	for _, in := range m.Members {
		t.addLocked(in)
	}
	return nil
}
