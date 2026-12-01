package session

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/files"
	"github.com/Siddhant-Kashyap/sendfast-cli/internal/transfer"
)

// fakeServer is a minimal in-memory signaling server (two peers per room).
func fakeServer(t *testing.T) *httptest.Server {
	type client struct {
		peer string
		conn *websocket.Conn
		mu   sync.Mutex
	}
	var mu sync.Mutex
	rooms := map[string][]*client{}
	send := func(c *client, v any) {
		b, _ := json.Marshal(v)
		c.mu.Lock()
		defer c.mu.Unlock()
		_ = c.conn.Write(context.Background(), websocket.MessageText, b)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/ice", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"iceServers":[]}`)) // host candidates only
	})
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		c := &client{conn: conn}
		var room string
		for {
			_, b, err := conn.Read(context.Background())
			if err != nil {
				break
			}
			var m struct {
				Type, Code, Peer string
				Data             json.RawMessage
			}
			json.Unmarshal(b, &m)
			mu.Lock()
			switch m.Type {
			case "create":
				c.peer, room = m.Peer, "ABCDEF"
				rooms[room] = []*client{c}
				send(c, map[string]string{"type": "created", "code": room})
			case "join":
				c.peer, room = m.Peer, m.Code
				other := rooms[room]
				rooms[room] = append(other, c)
				reply := map[string]string{"type": "joined", "code": room}
				if len(other) > 0 {
					reply["peer"] = other[0].peer
					send(other[0], map[string]string{"type": "peer-joined", "peer": c.peer})
				}
				send(c, reply)
			case "signal":
				for _, o := range rooms[room] {
					if o != c {
						send(o, map[string]any{"type": "signal", "data": m.Data})
					}
				}
			}
			mu.Unlock()
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestSendAndReceive(t *testing.T) {
	srv := fakeServer(t)
	src := t.TempDir()
	big := make([]byte, 5<<20+12345)
	rand.Read(big)
	os.WriteFile(filepath.Join(src, "big.bin"), big, 0o644)
	os.MkdirAll(filepath.Join(src, "proj", "sub"), 0o755)
	os.WriteFile(filepath.Join(src, "proj", "sub", "x.txt"), []byte("hello"), 0o644)
	os.WriteFile(filepath.Join(src, "empty.txt"), nil, 0o644)
	out := t.TempDir()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	sender, err := Open(ctx, "", Options{Server: srv.URL, Kind: "agent", Name: "test sender"})
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()

	var hello sync.Once
	gotHello := make(chan string, 1)
	receiver, err := Open(ctx, sender.Code, Options{
		Server: srv.URL,
		Decide: func(i transfer.Info) transfer.Decision {
			p, err := files.SafeJoin(out, i.Name)
			return transfer.Decision{Accept: err == nil, Path: p}
		},
		OnEvent: func(e Event) {
			if e.Event == "peer" && e.State == "hello" {
				hello.Do(func() { gotHello <- e.Name })
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()

	list, err := files.Collect([]string{filepath.Join(src, "big.bin"), filepath.Join(src, "proj"), filepath.Join(src, "empty.txt")})
	if err != nil {
		t.Fatal(err)
	}
	if err := sender.Engine.Send(list); err != nil {
		t.Fatal(err)
	}
	for {
		done := 0
		for _, i := range sender.Engine.Snapshot() {
			if i.Status == transfer.Done {
				done++
			} else if i.Status.Final() {
				t.Fatalf("%s: %s %s", i.Name, i.Status, i.Error)
			}
		}
		if done == len(list) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("timed out")
		case <-time.After(50 * time.Millisecond):
		}
	}
	if name := <-gotHello; name != "test sender" {
		t.Errorf("hello name %q", name)
	}
	got, _ := os.ReadFile(filepath.Join(out, "big.bin"))
	if sha256.Sum256(got) != sha256.Sum256(big) {
		t.Error("big.bin differs")
	}
	if b, _ := os.ReadFile(filepath.Join(out, "proj", "sub", "x.txt")); !bytes.Equal(b, []byte("hello")) {
		t.Error("folder file differs")
	}
	if st, err := os.Stat(filepath.Join(out, "empty.txt")); err != nil || st.Size() != 0 {
		t.Error("empty file missing")
	}
	leftovers, _ := filepath.Glob(filepath.Join(out, "*.sendfast-part"))
	if len(leftovers) > 0 || strings.Contains(strings.Join(leftovers, ""), "part") {
		t.Errorf("partial files left: %v", leftovers)
	}
}
