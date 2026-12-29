package team

import (
	"context"
	"crypto/hmac"
	"strings"
	"testing"
	"time"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/session"
	"github.com/Siddhant-Kashyap/sendfast-cli/internal/testserver"
)

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out: %s", what)
}

// expect reads events until one matches.
func expect(t *testing.T, tm *Team, typ, from, text string) Event {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); time.Now().Before(end); {
		evs := tm.Next(context.Background(), time.Second)
		for i, e := range evs {
			if e.Type == typ && (from == "" || e.Name == from) && (text == "" || e.Text == text) {
				tm.mu.Lock()
				tm.inbox = append(append([]Event{}, evs[i+1:]...), tm.inbox...)
				tm.mu.Unlock()
				return e
			}
		}
	}
	t.Fatalf("%s: no %s event from %q with %q", tm.opts.Name, typ, from, text)
	return Event{}
}

func create(t *testing.T, server, name string) *Team {
	t.Helper()
	tm, err := Create(context.Background(), Options{Server: server, Name: name})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tm.Leave)
	return tm
}

func request(t *testing.T, server, code, name string) *Team {
	t.Helper()
	tm, err := Join(context.Background(), code, Options{Server: server, Name: name})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tm.Leave)
	return tm
}

func answer(t *testing.T, host *Team, name string, allow bool) {
	t.Helper()
	e := expect(t, host, "join_request", name, "")
	if _, err := host.Answer(e.Agent, allow); err != nil {
		t.Fatal(err)
	}
}

func connected(tm *Team) int {
	n := 0
	for _, a := range tm.Snapshot().Agents {
		if a.Connection == "connected" {
			n++
		}
	}
	return n
}

func send(t *testing.T, tm *Team, to, text string) {
	t.Helper()
	if _, err := tm.Send(to, text); err != nil {
		t.Fatal(err)
	}
}

func TestTeam(t *testing.T) {
	t.Parallel()
	srv := testserver.New(t)
	a := create(t, srv.URL, "A")
	code := a.Snapshot().Code
	if err := a.SetStatus(Status{Task: "server", Files: []string{"hub.go"}}); err != nil {
		t.Fatal(err)
	}

	// Until approved, a newcomer sees nobody and can't talk.
	b := request(t, srv.URL, code, "B")
	eventually(t, "request", func() bool { return len(a.Snapshot().Requests) == 1 })
	if s := b.Snapshot(); s.State != Waiting || len(s.Agents) != 1 {
		t.Fatalf("before approval: %+v", s)
	}
	if _, err := b.Send("", "let me in"); err == nil {
		t.Fatal("sent before approval")
	}
	if _, err := a.Answer("someone-else", true); err == nil {
		t.Fatal("approved an unknown agent")
	}
	if n := a.Snapshot().Requests[0].Number; len(n) != 7 || n != b.Snapshot().Number {
		t.Fatalf("numbers differ: %q %q", n, b.Snapshot().Number)
	}
	answer(t, a, "B", true)
	if e := expect(t, b, "status", "A", ""); e.Status.Task != "server" {
		t.Fatalf("status: %+v", e.Status)
	}

	// The same code works for the next one, who links to both.
	c := request(t, srv.URL, code, "C")
	answer(t, a, "C", true)
	for _, x := range []*Team{a, b, c} {
		eventually(t, x.opts.Name+" sees both others", func() bool { return connected(x) == 2 })
	}
	send(t, c, "", "hi all")
	expect(t, a, "message", "C", "hi all")
	expect(t, b, "message", "C", "hi all")
	send(t, b, "c", "just you")
	if e := expect(t, c, "message", "B", "just you"); e.To != "you" {
		t.Fatalf("to: %+v", e)
	}
	send(t, b, "A", "marker")
	expect(t, a, "message", "B", "marker")
	for _, e := range a.Next(context.Background(), 0) {
		if e.Text == "just you" {
			t.Fatal("a direct message leaked")
		}
	}
	if _, err := b.Send("", strings.Repeat("x", maxFrame)); err == nil {
		t.Fatal("oversized message accepted")
	}

	// The host leaves: the others stay linked and B takes over the lobby.
	a.Leave()
	expect(t, b, "left", "A", "")
	expect(t, c, "left", "A", "")
	send(t, b, "", "still here")
	expect(t, c, "message", "B", "still here")
	d := request(t, srv.URL, code, "D")
	answer(t, b, "D", true)
	eventually(t, "D linked to both", func() bool { return connected(d) == 2 })
	send(t, d, "", "hello from D")
	expect(t, c, "message", "D", "hello from D")
}

// A dropped link comes back without a new approval, and nothing is lost,
// repeated or reordered.
func TestReconnect(t *testing.T) {
	t.Run("during setup", func(t *testing.T) { t.Parallel(); reconnect(t, false) })
	t.Run("signaling closed", func(t *testing.T) { t.Parallel(); reconnect(t, true) })
}

func reconnect(t *testing.T, settle bool) {
	srv := testserver.New(t)
	a := create(t, srv.URL, "A")
	b := request(t, srv.URL, a.Snapshot().Code, "B")
	answer(t, a, "B", true)
	eventually(t, "linked", func() bool { return connected(a) == 1 && connected(b) == 1 })
	if settle {
		eventually(t, "signaling sockets closed", func() bool {
			for _, tm := range []*Team{a, b} {
				tm.mu.Lock()
				for _, m := range tm.members {
					m.pair.mu.Lock()
					open := m.pair.cl != nil
					m.pair.mu.Unlock()
					if open {
						tm.mu.Unlock()
						return false
					}
				}
				tm.mu.Unlock()
			}
			return true
		})
	}

	a.mu.Lock()
	var m *member
	for _, m = range a.members {
	}
	old := m.link
	a.mu.Unlock()
	go old.PC.Close()
	eventually(t, "dropped", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return m.link != old // it may be back already
	})
	for _, s := range []string{"1", "2", "3"} {
		send(t, a, "", s)
	}
	var got []string
	for end := time.Now().Add(30 * time.Second); len(got) < 3 && time.Now().Before(end); {
		for _, e := range b.Next(context.Background(), time.Second) {
			if e.Type == "message" {
				got = append(got, e.Text)
			}
		}
	}
	for _, e := range b.Next(context.Background(), 2*time.Second) {
		if e.Type == "message" {
			got = append(got, e.Text)
		}
	}
	if strings.Join(got, "") != "123" {
		t.Fatalf("got %q", got)
	}
	if len(a.Snapshot().Requests) != 0 {
		t.Fatal("asked for approval again")
	}
}

func TestDeclineAndWrongCodes(t *testing.T) {
	t.Parallel()
	srv := testserver.New(t)
	a := create(t, srv.URL, "A")
	b := request(t, srv.URL, a.Snapshot().Code, "B")
	answer(t, a, "B", false)
	expect(t, b, "rejected", "", "")
	if s := b.Snapshot(); s.State != Rejected || connected(a) != 0 {
		t.Fatalf("%+v", s)
	}
	if _, err := Join(context.Background(), "NOPE99", Options{Server: srv.URL}); err == nil {
		t.Fatal("joined a missing room")
	}
	file, err := session.Open(context.Background(), "", session.Options{Server: srv.URL, Kind: "cli"})
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	c := request(t, srv.URL, file.Code, "C")
	expect(t, c, "failed", "", "")
}

// With someone in the middle, each side sees the attacker's certificate.
func TestMatchingNumber(t *testing.T) {
	n1, n2 := newSecret(), newSecret()
	h, j := party{"certH", "h", "H", n1}, party{"certJ", "j", "J", n2}
	want := matchingNumber(h, j)
	if matchingNumber(h, j) != want {
		t.Fatal("not deterministic")
	}
	mh, mj := h, j
	mh.cert, mj.cert = "evil", "evil"
	if matchingNumber(h, mj) == matchingNumber(mh, j) {
		t.Fatal("a changed certificate goes unnoticed")
	}
	if hmac.Equal(commitment(n1), commitment(n2)) {
		t.Fatal("commitment does not bind")
	}
}

// Both ends must agree on the room and MACs; a signal can't be reflected.
func TestPairSecrets(t *testing.T) {
	x := &pair{self: "a", remote: "b", secret: newSecret()}
	y := &pair{self: "b", remote: "a", secret: x.secret}
	z := &pair{self: "a", remote: "b", secret: newSecret()}
	m := x.mac(x.self, []byte("sdp"))
	if x.room() != y.room() || !hmac.Equal(m, y.mac(y.remote, []byte("sdp"))) {
		t.Fatal("ends disagree")
	}
	if hmac.Equal(m, x.mac(x.remote, []byte("sdp"))) || hmac.Equal(m, z.mac(z.self, []byte("sdp"))) {
		t.Fatal("forged signal accepted")
	}
	if n := cleanName("a\x1b[31m\nb"); strings.ContainsAny(n, "\x1b\n") {
		t.Fatalf("name %q", n)
	}
}
