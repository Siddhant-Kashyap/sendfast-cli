package mcpserver

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/team"
	"github.com/Siddhant-Kashyap/sendfast-cli/internal/testserver"
)

func teamCall(t *testing.T, ctx context.Context, cs *mcp.ClientSession, out any, tool string, args map[string]any) {
	t.Helper()
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("%s: %v", tool, err)
	}
	b, _ := json.Marshal(res.StructuredContent)
	if res.IsError {
		c, _ := json.Marshal(res.Content)
		t.Fatalf("%s: %s", tool, c)
	}
	if err := json.Unmarshal(b, out); err != nil {
		t.Fatal(err)
	}
}

func waitEvent(t *testing.T, ctx context.Context, cs *mcp.ClientSession, typ string) team.Event {
	t.Helper()
	for ctx.Err() == nil {
		var out MessagesOut
		teamCall(t, ctx, cs, &out, "check_messages", map[string]any{"wait_seconds": 5})
		for _, e := range out.Events {
			if e.Type == typ {
				return e
			}
		}
	}
	t.Fatalf("no %s event", typ)
	return team.Event{}
}

func TestTeamTools(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	srv := testserver.New(t)
	a := agent(t, ctx, srv.URL, t.TempDir(), "Agent A")
	b := agent(t, ctx, srv.URL, t.TempDir(), "Agent B")

	var out TeamOut
	teamCall(t, ctx, a, &out, "create_team", map[string]any{})
	if out.Code == "" || !out.Host {
		t.Fatalf("create: %+v", out)
	}
	teamCall(t, ctx, b, &out, "join_team", map[string]any{"code": out.Code})
	if out.State != team.Waiting {
		t.Fatalf("join: %+v", out)
	}
	req := waitEvent(t, ctx, a, "join_request")
	if w := waitEvent(t, ctx, b, "waiting"); w.Number == "" || w.Number != req.Number {
		t.Fatalf("numbers: %q %q", w.Number, req.Number)
	}
	teamCall(t, ctx, a, &out, "approve_agent", map[string]any{"agent": req.Agent, "allow": true})
	waitEvent(t, ctx, b, "approved")
	teamCall(t, ctx, b, &out, "set_status", map[string]any{"task": "tests", "files": []string{"x_test.go"}})
	teamCall(t, ctx, b, &out, "send_message", map[string]any{"text": "hello"})
	if e := waitEvent(t, ctx, a, "message"); e.Text != "hello" {
		t.Fatalf("message: %+v", e)
	}
	teamCall(t, ctx, a, &out, "list_agents", map[string]any{})
	if len(out.Agents) != 2 || out.Agents[1].Status == nil || out.Agents[1].Status.Task != "tests" {
		t.Fatalf("agents: %+v", out.Agents)
	}
	teamCall(t, ctx, b, &out, "leave_team", map[string]any{})
	waitEvent(t, ctx, a, "left")
}
