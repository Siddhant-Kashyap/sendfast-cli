package mcpserver

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/testserver"
)

// agent starts an MCP server and connects a client to it in memory.
func agent(t *testing.T, ctx context.Context, server, inbox, name string) *mcp.ClientSession {
	srv, cleanup := NewServer(ctx, Options{Server: server, Agent: name, Version: "test", Inbox: inbox})
	t.Cleanup(cleanup)
	st, ct := mcp.NewInMemoryTransports()
	if _, err := srv.Connect(ctx, st, nil); err != nil {
		t.Fatal(err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cs.Close() })
	return cs
}

func call(t *testing.T, ctx context.Context, cs *mcp.ClientSession, tool string, args map[string]any) Status {
	t.Helper()
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("%s: %v", tool, err)
	}
	if res.IsError {
		b, _ := json.Marshal(res.Content)
		t.Fatalf("%s: tool error %s", tool, b)
	}
	var st Status
	b, _ := json.Marshal(res.StructuredContent)
	json.Unmarshal(b, &st)
	return st
}

// Agent A receives, agent B sends into A's room: the agent-to-agent flow.
func TestAgentToAgent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	srv := testserver.New(t)

	inbox := t.TempDir()
	a := agent(t, ctx, srv.URL, inbox, "Agent A")
	b := agent(t, ctx, srv.URL, t.TempDir(), "Agent B")

	tools, err := a.ListTools(ctx, nil)
	if err != nil || len(tools.Tools) != 14 {
		t.Fatalf("tools: %v %v", err, tools)
	}

	recv := call(t, ctx, a, "receive_files", map[string]any{})
	if recv.Room == "" || recv.Link == "" || recv.Inbox != inbox || recv.Peer != "waiting" {
		t.Fatalf("receive_files: %+v", recv)
	}

	src := t.TempDir()
	data := make([]byte, 3<<20+7)
	rand.Read(data)
	os.WriteFile(filepath.Join(src, "report.bin"), data, 0o644)
	sent := call(t, ctx, b, "send_files", map[string]any{"paths": []string{filepath.Join(src, "report.bin")}, "room": recv.Room})
	if sent.Room != recv.Room || len(sent.Transfers) != 1 {
		t.Fatalf("send_files: %+v", sent)
	}

	got := call(t, ctx, a, "wait", map[string]any{"room": recv.Room, "for": "done", "timeout_seconds": 30})
	if got.Waited != "met" || len(got.Transfers) != 1 || got.Transfers[0].Status != "done" {
		t.Fatalf("wait: %+v", got)
	}
	if got.PeerKind != "agent" || got.PeerName == "" {
		t.Errorf("peer identity: %q %q", got.PeerKind, got.PeerName)
	}
	b2, _ := os.ReadFile(got.Transfers[0].Path)
	if filepath.Dir(got.Transfers[0].Path) != inbox || sha256.Sum256(b2) != sha256.Sum256(data) {
		t.Fatalf("received file wrong: %s", got.Transfers[0].Path)
	}
	sw := call(t, ctx, b, "wait", map[string]any{"room": recv.Room, "for": "done", "timeout_seconds": 30})
	if !sw.AllDone {
		t.Fatalf("sender not done: %+v", sw)
	}

	list := call(t, ctx, a, "close_room", map[string]any{"room": recv.Room})
	if list.Note != "closed" {
		t.Fatalf("close: %+v", list)
	}
	res, _ := a.CallTool(ctx, &mcp.CallToolParams{Name: "room_status", Arguments: map[string]any{"room": recv.Room}})
	if !res.IsError {
		t.Fatal("closed room still answers")
	}
}

func TestWaitTimeoutAndErrors(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	srv := testserver.New(t)
	a := agent(t, ctx, srv.URL, t.TempDir(), "Agent A")

	st := call(t, ctx, a, "send_files", map[string]any{"paths": []string{"server.go"}, "relay": false})
	_ = st
	w := call(t, ctx, a, "wait", map[string]any{"room": st.Room, "for": "peer", "timeout_seconds": 1})
	if w.Waited != "timeout" || w.Peer != "waiting" {
		t.Fatalf("wait timeout: %+v", w)
	}
	for _, c := range []struct {
		tool string
		args map[string]any
	}{
		{"send_files", map[string]any{"paths": []string{"/definitely/missing"}}},
		{"send_files", map[string]any{"paths": []string{}}},
		{"receive_files", map[string]any{"room": "NOPE99"}},
		{"wait", map[string]any{"room": st.Room, "for": "sometime"}},
		{"room_status", map[string]any{"room": "ZZZZZZ"}},
	} {
		res, err := a.CallTool(ctx, &mcp.CallToolParams{Name: c.tool, Arguments: c.args})
		if err == nil && !res.IsError {
			t.Errorf("%s %v: expected an error", c.tool, c.args)
		}
	}
}
