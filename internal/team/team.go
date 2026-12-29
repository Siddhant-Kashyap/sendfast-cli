// Package team connects several agents under one code so they can message each
// other and see what everyone is working on.
//
// The code is a lobby: an ordinary two-peer room where the host (the member
// who has been in the team longest) meets one newcomer at a time. The newcomer
// gets nothing until the host's side approves it. It then receives the member
// list with one secret per member and links directly to each of them (see
// pair.go), so messages never pass through the server or through the host, and
// the team survives any member leaving. If the host leaves, the next member
// takes over the lobby.
//
// Approval lasts as long as the member does: dropped links are repaired
// without asking again, but leaving, exiting, or being unreachable for
// goneAfter ends the membership.
package team

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/pion/webrtc/v4"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/peer"
	"github.com/Siddhant-Kashyap/sendfast-cli/internal/signaling"
)

// MaxMembers limits a team; every member holds a link to every other one.
const MaxMembers = 8

const (
	maxFrame  = 60_000 // SCTP messages up to 64 KiB are always accepted
	maxOutbox = 500
	maxInbox  = 1000
)

// Variables so tests can shorten them.
var (
	goneAfter      = 5 * time.Minute  // unreachable this long: membership ends
	neverCameAfter = 2 * time.Minute  // approved but never linked
	standInAfter   = 15 * time.Second // the host is unreachable: take over the lobby
	resendAfter    = 1500 * time.Millisecond
)

// States of our own membership.
const (
	Waiting  = "waiting" // for the host to approve us
	Joined   = "joined"
	Rejected = "rejected"
	Failed   = "failed"
	Left     = "left"
)

// Options configure a team.
type Options struct {
	Server     string
	Name       string // how we appear, e.g. "Claude Code · laptop"
	UserAgent  string
	ForceRelay bool
}

// Status is what an agent says it is doing.
type Status struct {
	Task     string    `json:"task"`
	Files    []string  `json:"files,omitempty"`
	Progress string    `json:"progress,omitempty"`
	Updated  time.Time `json:"updated"`
}

// Agent is one member as seen from here.
type Agent struct {
	ID         string  `json:"id"`
	Name       string  `json:"name"`
	You        bool    `json:"you,omitempty"`
	Connection string  `json:"connection,omitempty"` // connecting | connected | reconnecting
	Route      string  `json:"route,omitempty"`      // lan | internet | relay
	Status     *Status `json:"status,omitempty"`
}

// Request is a newcomer waiting for our approval.
type Request struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	// Number must be the same on the newcomer's side.
	Number string `json:"number"`
}

// Event is something the agent should know about.
type Event struct {
	Type   string    `json:"type"` // message | status | waiting | join_request | joined | left | approved | rejected | failed
	Agent  string    `json:"agent,omitempty"`
	Name   string    `json:"name,omitempty"`
	Text   string    `json:"text,omitempty"`
	To     string    `json:"to,omitempty"` // message: you | everyone
	Status *Status   `json:"status,omitempty"`
	Number string    `json:"number,omitempty"` // waiting, join_request: the matching number
	Time   time.Time `json:"time"`
}

// Snapshot is the team as seen from here.
type Snapshot struct {
	State    string    `json:"state"`
	Reason   string    `json:"reason,omitempty"`
	Code     string    `json:"code"`
	Host     bool      `json:"host"`             // newcomers ask us for approval
	Number   string    `json:"number,omitempty"` // while waiting: must match the host's
	Agents   []Agent   `json:"agents"`
	Requests []Request `json:"requests"`
	Unread   int       `json:"unread"`
}

type info struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Order int    `json:"order"` // joining order; the lowest present hosts
}

type introduction struct {
	info
	Secret []byte `json:"secret"`
}

// frame is the reliable envelope on a member link. Seq counts from 1 per
// direction; Ack is the last one received in order. Seq 0 is a bare ack.
type frame struct {
	T    string          `json:"t"` // "team"
	Seq  uint64          `json:"seq,omitempty"`
	Ack  uint64          `json:"ack"`
	Kind string          `json:"kind,omitempty"` // msg | status | member | leave
	Data json.RawMessage `json:"data,omitempty"`
}

type text struct {
	Text string `json:"text"`
	All  bool   `json:"all,omitempty"`
}

type member struct {
	info
	pair     *pair
	link     *peer.Link
	linked   bool      // ever
	since    time.Time // added, or link lost
	seen     time.Time // last time the link was up
	status   *Status
	seq      uint64
	recv     uint64
	out      []frame // not yet acknowledged
	progress time.Time
}

// Team is our membership in one team.
type Team struct {
	opts   Options
	wsURL  string
	self   string
	ctx    context.Context
	cancel context.CancelFunc

	hostWake chan struct{}
	leaving  chan struct{} // closed by Leave

	mu      sync.Mutex
	state   string
	reason  string
	code    string
	order   int
	number  string // while waiting
	members map[string]*member
	status  *Status
	visitor *visitor      // host: who is in the lobby
	lobby   chan struct{} // host: closed once we are out of the lobby
	inbox   []Event
	news    chan struct{} // closed and replaced when the inbox or state changes
}

var idRe = regexp.MustCompile(`^[0-9a-f]{24}$`)

func newTeam(o Options) (*Team, error) {
	wsURL, err := signaling.WSURL(o.Server)
	if err != nil {
		return nil, err
	}
	o.Name = cleanName(o.Name)
	ctx, cancel := context.WithCancel(context.Background())
	return &Team{
		opts: o, wsURL: wsURL, self: signaling.RandomID(), ctx: ctx, cancel: cancel,
		hostWake: make(chan struct{}, 1), leaving: make(chan struct{}), members: map[string]*member{}, news: make(chan struct{}),
	}, nil
}

// Create starts a team. We are its first member and host.
func Create(ctx context.Context, o Options) (*Team, error) {
	t, err := newTeam(o)
	if err != nil {
		return nil, err
	}
	cl, err := signaling.Dial(ctx, t.wsURL, o.UserAgent)
	if err != nil {
		t.cancel()
		return nil, err
	}
	fail := func(err error) (*Team, error) {
		t.cancel()
		go cl.Close()
		return nil, err
	}
	if err := cl.Create(); err != nil {
		return fail(err)
	}
	select {
	case m := <-cl.Messages():
		if m.Type != "created" {
			return fail(errors.New(m.Error))
		}
		t.code = m.Code
	case <-time.After(20 * time.Second):
		return fail(errors.New("the signaling server did not answer"))
	case <-ctx.Done():
		return fail(ctx.Err())
	}
	t.state, t.order = Joined, 1
	go t.hostLoop(cl)
	go t.maintain()
	return t, nil
}

// ---- public API -------------------------------------------------------------

// Snapshot describes the team right now.
func (t *Team) Snapshot() Snapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := Snapshot{State: t.state, Reason: t.reason, Code: t.code, Number: t.number, Host: t.isHostLocked(), Requests: []Request{}, Unread: len(t.inbox)}
	s.Agents = []Agent{{ID: t.self, Name: t.opts.Name, You: true, Status: t.status}}
	for _, m := range t.sortedLocked() {
		a := Agent{ID: m.ID, Name: m.Name, Status: m.status}
		switch {
		case m.link != nil:
			a.Connection = "connected"
			if m.link.PC.ConnectionState() == webrtc.PeerConnectionStateConnected {
				a.Route = m.link.Route()
			}
		case m.linked:
			a.Connection = "reconnecting"
		default:
			a.Connection = "connecting"
		}
		s.Agents = append(s.Agents, a)
	}
	if v := t.visitor; v != nil && v.pending() {
		s.Requests = append(s.Requests, v.req)
	}
	return s
}

// Send messages one member (by id or unique name), or everyone if to is "".
// It returns the names it goes to. Members that are reconnecting get it later.
func (t *Team) Send(to, body string) ([]string, error) {
	if strings.TrimSpace(body) == "" {
		return nil, errors.New("the message is empty")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.joinedLocked(); err != nil {
		return nil, err
	}
	all := to == "" || strings.EqualFold(to, "all") || strings.EqualFold(to, "everyone")
	var dst []*member
	if all {
		dst = t.sortedLocked()
	} else {
		for _, m := range t.sortedLocked() {
			if m.ID == to {
				dst = []*member{m}
				break
			}
			if strings.EqualFold(m.Name, to) {
				dst = append(dst, m)
			}
		}
		if len(dst) > 1 {
			return nil, fmt.Errorf("%d agents are called %q; use the id", len(dst), to)
		}
	}
	if len(dst) == 0 {
		return nil, errors.New("no such agent in the team")
	}
	data, err := encode(text{Text: body, All: all})
	if err != nil {
		return nil, err
	}
	for _, m := range dst {
		if len(m.out) >= maxOutbox {
			return nil, fmt.Errorf("too many undelivered messages for %s", m.Name)
		}
	}
	var names []string
	for _, m := range dst {
		t.queueLocked(m, "msg", data)
		names = append(names, m.Name)
	}
	return names, nil
}

// SetStatus tells everyone, including later members, what we are doing.
func (t *Team) SetStatus(s Status) error {
	s.Updated = time.Now().UTC()
	data, err := encode(s)
	if err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.joinedLocked(); err != nil {
		return err
	}
	t.status = &s
	for _, m := range t.members {
		t.queueLocked(m, "status", data)
	}
	return nil
}

// Next returns unread events, waiting up to d for the first one.
func (t *Team) Next(ctx context.Context, d time.Duration) []Event {
	timeout := time.NewTimer(d)
	defer timeout.Stop()
	for {
		t.mu.Lock()
		if len(t.inbox) > 0 {
			ev := t.inbox
			t.inbox = nil
			t.mu.Unlock()
			return ev
		}
		news := t.news
		t.mu.Unlock()
		select {
		case <-news:
		case <-timeout.C:
			return nil
		case <-ctx.Done():
			return nil
		case <-t.ctx.Done():
			return nil
		}
	}
}

// Leave says goodbye and closes every link.
func (t *Team) Leave() {
	t.mu.Lock()
	if t.state == Left {
		t.mu.Unlock()
		return
	}
	t.state = Left
	close(t.leaving)
	lobby := t.lobby
	t.mu.Unlock()
	if lobby != nil {
		// Free the lobby before saying goodbye: the next host moves in at once.
		select {
		case <-lobby:
		case <-time.After(time.Second):
		}
	}
	t.mu.Lock()
	for _, m := range t.members {
		t.queueLocked(m, "leave", nil)
	}
	t.mu.Unlock()
	for end := time.Now().Add(1500 * time.Millisecond); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		waiting := false
		t.mu.Lock()
		for _, m := range t.members {
			waiting = waiting || (m.link != nil && len(m.out) > 0)
		}
		t.mu.Unlock()
		if !waiting {
			break
		}
	}
	t.mu.Lock()
	var pairs []*pair
	for id, m := range t.members {
		pairs = append(pairs, m.pair)
		delete(t.members, id)
	}
	t.mu.Unlock()
	t.cancel()
	var wg sync.WaitGroup
	for _, p := range pairs {
		wg.Go(p.close)
	}
	wg.Wait()
}

// ---- members ----------------------------------------------------------------

func (t *Team) joinedLocked() error {
	switch t.state {
	case Joined:
		return nil
	case Waiting:
		return errors.New("not in the team yet: waiting for the other side to approve")
	}
	return fmt.Errorf("not in the team: %s %s", t.state, t.reason)
}

func (t *Team) sortedLocked() []*member {
	l := make([]*member, 0, len(t.members))
	for _, m := range t.members {
		l = append(l, m)
	}
	sort.Slice(l, func(i, j int) bool { return before(l[i].info, l[j].info) })
	return l
}

func before(a, b info) bool {
	if a.Order != b.Order {
		return a.Order < b.Order
	}
	return a.ID < b.ID
}

// isHostLocked: the longest-standing member we can reach hosts. If two think
// they do, they meet in the lobby and the newer one steps back.
func (t *Team) isHostLocked() bool {
	if t.state != Joined {
		return false
	}
	me := info{ID: t.self, Order: t.order}
	for _, m := range t.members {
		if before(m.info, me) && time.Since(m.seen) < standInAfter {
			return false
		}
	}
	return true
}

func (t *Team) addLocked(in introduction) {
	if !idRe.MatchString(in.ID) || in.ID == t.self || t.members[in.ID] != nil || len(in.Secret) != 32 || len(t.members)+1 >= MaxMembers {
		return
	}
	in.Name = cleanName(in.Name)
	m := &member{info: in.info, since: time.Now(), seen: time.Now()}
	t.members[in.ID] = m
	if t.status != nil {
		if data, err := encode(t.status); err == nil {
			t.queueLocked(m, "status", data)
		}
	}
	m.pair = newPair(t.ctx, t.wsURL, t.opts, t.self, in.ID, in.Secret,
		func(l *peer.Link) { t.onLink(m, l) },
		func() {
			t.mu.Lock()
			m.link, m.since = nil, time.Now()
			t.mu.Unlock()
		})
}

func (t *Team) removeLocked(m *member, reason string) {
	delete(t.members, m.ID)
	t.emitLocked(Event{Type: "left", Agent: m.ID, Name: m.Name, Text: reason})
	t.wakeHost()
	p := m.pair
	time.AfterFunc(500*time.Millisecond, p.close) // let the last ack out
}

func (t *Team) onLink(m *member, l *peer.Link) {
	defer l.OnMessage(l.Control, func(msg webrtc.DataChannelMessage) { t.onFrame(m, msg.Data) }) // after unlocking
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.members[m.ID] != m {
		return
	}
	m.link = l
	if !m.linked {
		m.linked = true
		t.emitLocked(Event{Type: "joined", Agent: m.ID, Name: m.Name})
	}
	t.resendLocked(m)
}

// ---- reliable frames ----------------------------------------------------------

func encode(v any) (json.RawMessage, error) {
	b, err := json.Marshal(v)
	if err == nil && len(b) > maxFrame {
		err = fmt.Errorf("too long (%d KB, the limit is %d KB); send it as a file instead", len(b)/1000, maxFrame/1000)
	}
	return b, err
}

func (t *Team) queueLocked(m *member, kind string, data json.RawMessage) {
	m.seq++
	f := frame{T: "team", Seq: m.seq, Kind: kind, Data: data}
	if len(m.out) == 0 {
		m.progress = time.Now()
	}
	m.out = append(m.out, f)
	t.writeLocked(m, f)
}

func (t *Team) writeLocked(m *member, f frame) {
	if m.link == nil {
		return
	}
	f.Ack = m.recv
	b, _ := json.Marshal(f)
	_ = m.link.Control.SendText(string(b))
}

func (t *Team) resendLocked(m *member) {
	m.progress = time.Now()
	for _, f := range m.out {
		t.writeLocked(m, f)
	}
}

func (t *Team) onFrame(m *member, raw []byte) {
	var f frame
	if json.Unmarshal(raw, &f) != nil || f.T != "team" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.members[m.ID] != m {
		return
	}
	for len(m.out) > 0 && m.out[0].Seq <= f.Ack {
		m.out = m.out[1:]
		m.progress = time.Now()
	}
	if f.Seq == 0 {
		return
	}
	fresh := f.Seq == m.recv+1 // anything else is a repeat, or follows a lost frame
	if fresh {
		m.recv++
	}
	t.writeLocked(m, frame{T: "team"})
	if !fresh || t.state != Joined {
		return
	}
	switch f.Kind {
	case "msg":
		var x text
		if json.Unmarshal(f.Data, &x) == nil {
			to := "you"
			if x.All {
				to = "everyone"
			}
			t.emitLocked(Event{Type: "message", Agent: m.ID, Name: m.Name, Text: x.Text, To: to})
		}
	case "status":
		var s Status
		if json.Unmarshal(f.Data, &s) == nil {
			m.status = &s
			t.emitLocked(Event{Type: "status", Agent: m.ID, Name: m.Name, Status: &s})
		}
	case "member":
		var in introduction
		if json.Unmarshal(f.Data, &in) == nil {
			t.addLocked(in)
		}
	case "leave":
		t.removeLocked(m, "left the team")
	}
}

// maintain resends unacknowledged frames and drops members that are gone.
func (t *Team) maintain() {
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-t.ctx.Done():
			return
		case <-tick.C:
		}
		t.wakeHost() // the host may have become unreachable
		t.mu.Lock()
		for _, m := range t.members {
			switch {
			case m.link != nil:
				if m.link.PC.ConnectionState() == webrtc.PeerConnectionStateConnected {
					m.seen = time.Now()
				}
				if len(m.out) > 0 && time.Since(m.progress) > resendAfter {
					t.resendLocked(m)
				}
			case m.linked && time.Since(m.since) > goneAfter:
				t.removeLocked(m, "connection lost")
			case !m.linked && time.Since(m.since) > neverCameAfter:
				t.removeLocked(m, "could not connect")
			}
		}
		t.mu.Unlock()
	}
}

// ---- helpers --------------------------------------------------------------------

func (t *Team) emitLocked(e Event) {
	e.Time = time.Now().UTC()
	t.inbox = append(t.inbox, e)
	if n := len(t.inbox) - maxInbox; n > 0 {
		t.inbox = t.inbox[n:]
	}
	close(t.news)
	t.news = make(chan struct{})
}

func (t *Team) wakeHost() {
	select {
	case t.hostWake <- struct{}{}:
	default:
	}
}

func newSecret() []byte {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return b
}

// cleanName keeps names chosen by others to one short printable line.
func cleanName(s string) string {
	s = strings.TrimSpace(strings.Map(func(r rune) rune {
		if !unicode.IsPrint(r) {
			return -1
		}
		return r
	}, s))
	if r := []rune(s); len(r) > 80 {
		s = string(r[:80])
	}
	if s == "" {
		s = "agent"
	}
	return s
}
