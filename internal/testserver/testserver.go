// Package testserver is an in-memory sendFast signaling server for tests.
package testserver

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/coder/websocket"
)

// New starts a minimal in-memory signaling server (two peers per room).
func New(t testing.TB) *httptest.Server {
	type client struct {
		peer string
		conn *websocket.Conn
		mu   sync.Mutex
	}
	var mu sync.Mutex
	next := 0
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
				Create           bool
				Data             json.RawMessage
			}
			json.Unmarshal(b, &m)
			mu.Lock()
			switch m.Type {
			case "create":
				c.peer = m.Peer
				next++
				room = fmt.Sprintf("ROOM%02d", next)
				rooms[room] = []*client{c}
				send(c, map[string]string{"type": "created", "code": room})
			case "join":
				c.peer = m.Peer
				other, ok := rooms[m.Code]
				if (!ok && !m.Create) || len(other) >= 2 {
					reason := "room not found"
					if ok {
						reason = "room is full"
					}
					send(c, map[string]string{"type": "error", "error": reason})
					mu.Unlock()
					continue
				}
				room = m.Code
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
		mu.Lock()
		defer mu.Unlock()
		var left []*client
		for _, o := range rooms[room] {
			if o != c {
				left = append(left, o)
				send(o, map[string]string{"type": "peer-left", "peer": c.peer})
			}
		}
		if len(left) == 0 {
			delete(rooms, room)
		} else {
			rooms[room] = left
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}
