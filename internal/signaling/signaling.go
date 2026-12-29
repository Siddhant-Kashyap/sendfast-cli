// Package signaling is a client for the sendFast signaling server.
//
// Protocol (JSON text frames over WebSocket, see PROTOCOL.md):
//
//	client -> server: create{peer} | join{code,peer,create?} | signal{data} | linked{ms,route}
//	server -> client: created{code} | joined{code,peer?} | peer-joined{peer}
//	                  peer-left{peer} | signal{data} | error{error}
//
// The socket reconnects automatically with backoff. After a reconnect it
// re-joins the same room under the same peer id (join{create:true}), so the
// server swaps out the stale socket and recreates the room if it vanished.
package signaling

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	mrand "math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// Msg is one signaling message in either direction.
type Msg struct {
	Type   string          `json:"type"`
	Code   string          `json:"code,omitempty"`
	Peer   string          `json:"peer,omitempty"`
	Create bool            `json:"create,omitempty"`
	Data   json.RawMessage `json:"data,omitempty"`
	Error  string          `json:"error,omitempty"`
	Ms     int64           `json:"ms,omitempty"`
	Route  string          `json:"route,omitempty"`
}

// Client is a reconnecting signaling connection.
type Client struct {
	PeerID string
	// OnStatus is called with true when the socket is up, false while reconnecting.
	OnStatus func(up bool)

	wsURL     string
	userAgent string
	msgs      chan Msg

	mu     sync.Mutex
	conn   *websocket.Conn
	room   string
	closed bool
	ctx    context.Context
	cancel context.CancelFunc
}

// WSURL turns a site URL (https://host) into its signaling endpoint (wss://host/ws).
func WSURL(server string) (string, error) {
	u, err := url.Parse(strings.TrimRight(server, "/"))
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("invalid server URL %q", server)
	}
	switch u.Scheme {
	case "https", "wss":
		u.Scheme = "wss"
	case "http", "ws":
		u.Scheme = "ws"
	default:
		return "", fmt.Errorf("invalid server URL %q", server)
	}
	u.Path = "/ws"
	return u.String(), nil
}

// Dial connects to the signaling server at wsURL.
func Dial(ctx context.Context, wsURL, userAgent string) (*Client, error) {
	return DialAs(ctx, wsURL, userAgent, RandomID())
}

// DialAs is Dial with a chosen peer id.
func DialAs(ctx context.Context, wsURL, userAgent, peerID string) (*Client, error) {
	cctx, cancel := context.WithCancel(context.Background())
	c := &Client{
		PeerID:    peerID,
		OnStatus:  func(bool) {},
		wsURL:     wsURL,
		userAgent: userAgent,
		msgs:      make(chan Msg, 64),
		ctx:       cctx,
		cancel:    cancel,
	}
	conn, err := c.dial(ctx)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("cannot reach the signaling server: %w", err)
	}
	c.conn = conn
	go c.readLoop(conn)
	return c, nil
}

func (c *Client) dial(ctx context.Context) (*websocket.Conn, error) {
	dctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	h := http.Header{}
	h.Set("User-Agent", c.userAgent)
	conn, _, err := websocket.Dial(dctx, c.wsURL, &websocket.DialOptions{HTTPHeader: h})
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(1 << 20)
	return conn, nil
}

// Messages delivers server messages until the client is closed.
func (c *Client) Messages() <-chan Msg { return c.msgs }

func (c *Client) readLoop(conn *websocket.Conn) {
	for {
		_, b, err := conn.Read(c.ctx)
		if err != nil {
			break
		}
		var m Msg
		if json.Unmarshal(b, &m) != nil {
			continue
		}
		if m.Type == "error" && m.Error == "unknown message type" {
			continue // an older server that doesn't know "linked"
		}
		if m.Type == "created" || m.Type == "joined" {
			c.mu.Lock()
			c.room = m.Code
			c.mu.Unlock()
		}
		select {
		case c.msgs <- m:
		case <-c.ctx.Done():
			return
		}
	}
	c.mu.Lock()
	closed := c.closed
	if c.conn == conn {
		c.conn = nil
	}
	c.mu.Unlock()
	if closed {
		return
	}
	c.OnStatus(false)
	c.reconnect()
}

func (c *Client) reconnect() {
	for attempt := 0; ; attempt++ {
		delay := time.Duration(math.Min(8000, 300*math.Pow(2, float64(attempt)))*(0.8+mrand.Float64()*0.4)) * time.Millisecond
		select {
		case <-time.After(delay):
		case <-c.ctx.Done():
			return
		}
		conn, err := c.dial(c.ctx)
		if err != nil {
			continue
		}
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			conn.CloseNow()
			return
		}
		c.conn = conn
		room := c.room
		c.mu.Unlock()
		go c.readLoop(conn)
		c.OnStatus(true)
		if room != "" {
			_ = c.send(Msg{Type: "join", Code: room, Peer: c.PeerID, Create: true})
		}
		return
	}
}

// Create asks the server for a new room.
func (c *Client) Create() error { return c.send(Msg{Type: "create", Peer: c.PeerID}) }

// Join joins an existing room by code.
func (c *Client) Join(code string) error {
	return c.send(Msg{Type: "join", Code: strings.ToUpper(strings.TrimSpace(code)), Peer: c.PeerID})
}

// JoinOrCreate joins a room by code, creating it under that code if it is gone.
func (c *Client) JoinOrCreate(code string) error {
	return c.send(Msg{Type: "join", Code: code, Peer: c.PeerID, Create: true})
}

// Self is our peer id.
func (c *Client) Self() string { return c.PeerID }

// Signal relays data to the other peer in the room.
func (c *Client) Signal(data any) error {
	b, err := json.Marshal(data)
	if err != nil {
		return err
	}
	return c.send(Msg{Type: "signal", Data: b})
}

// Linked tells the server that the direct link is up, for its connection log.
func (c *Client) Linked(took time.Duration, route string) {
	_ = c.send(Msg{Type: "linked", Ms: took.Milliseconds(), Route: route})
}

// Room is the current room code ("" before created/joined).
func (c *Client) Room() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.room
}

var errOffline = errors.New("signaling socket is reconnecting")

func (c *Client) send(m Msg) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	if conn == nil {
		return errOffline
	}
	ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, b)
}

// Close leaves the room and closes the socket.
func (c *Client) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	conn := c.conn
	c.mu.Unlock()
	if conn != nil {
		_ = conn.Close(websocket.StatusNormalClosure, "bye")
	}
	c.cancel()
}

// RandomID returns 24 random hex characters (same shape as the web app's peer ids).
func RandomID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
