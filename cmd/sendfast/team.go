package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/team"
)

const teamHelp = `Type a message to send it to everyone, or:
    /to NAME: TEXT     message one agent
    /status TEXT       share what you are working on
    /who               who is here and what they do
    /approve, /deny    answer the agent that is waiting to join
    /quit              leave`

// runTeam is a team member driven by stdin lines: for people, and for agents
// that only have a shell.
func runTeam(args []string) int {
	fs := flag.NewFlagSet("team", flag.ContinueOnError)
	var c common
	c.register(fs)
	pos, err := parse(fs, args)
	out := &output{json: c.json}
	if err != nil {
		return out.fail(2, err)
	}
	if len(pos) > 1 {
		return out.fail(2, errors.New("team: at most one team code"))
	}
	ctx, stop := signalContext()
	defer stop()
	so := c.options(out)
	opts := team.Options{Server: so.Server, Name: so.Name, UserAgent: so.UserAgent, ForceRelay: so.ForceRelay}
	var t *team.Team
	if len(pos) == 1 {
		t, err = team.Join(ctx, pos[0], opts)
	} else {
		t, err = team.Create(ctx, opts)
	}
	if err != nil {
		return out.fail(1, err)
	}
	defer t.Leave()
	s := t.Snapshot()
	switch {
	case c.json:
		out.emit(map[string]any{"event": "team", "team": s})
	case s.State == team.Waiting:
		out.say("Waiting for the other side to approve you…")
	default:
		out.say("Team code: %s\n  On another terminal: sendfast team %s\n\n  %s\n", spaced(s.Code), s.Code, teamHelp)
	}

	lines := make(chan string)
	go func() { // at EOF we stay in the team until interrupted
		sc := bufio.NewScanner(os.Stdin)
		sc.Buffer(nil, 1<<20)
		for sc.Scan() {
			select {
			case lines <- sc.Text():
			case <-ctx.Done():
				return
			}
		}
	}()
	events := make(chan []team.Event)
	go func() {
		for ctx.Err() == nil {
			if ev := t.Next(ctx, time.Minute); len(ev) > 0 {
				select {
				case events <- ev:
				case <-ctx.Done():
				}
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return 130
		case ev := <-events:
			for _, e := range ev {
				if c.json {
					out.emit(map[string]any{"event": "team_event", "team_event": e})
				} else {
					showEvent(out, e)
				}
				if e.Type == team.Rejected || e.Type == team.Failed {
					return 1
				}
			}
		case l := <-lines:
			quit, err := teamLine(ctx, out, t, strings.TrimSpace(l))
			if quit {
				return 0
			}
			if err != nil {
				if c.json {
					out.emit(map[string]any{"event": "error", "error": err.Error()})
				} else {
					out.say("%v", err)
				}
			}
		}
	}
}

func teamLine(_ context.Context, out *output, t *team.Team, l string) (quit bool, err error) {
	cmd, rest, _ := strings.Cut(l, " ")
	rest = strings.TrimSpace(rest)
	switch {
	case l == "":
	case cmd == "/quit":
		return true, nil
	case cmd == "/help":
		out.note(teamHelp)
	case cmd == "/status":
		err = t.SetStatus(team.Status{Task: rest})
	case cmd == "/approve" || cmd == "/deny":
		reqs := t.Snapshot().Requests
		if len(reqs) == 0 {
			return false, errors.New("nobody is waiting to join")
		}
		var r team.Request
		if r, err = t.Answer(reqs[0].ID, cmd == "/approve"); err == nil && cmd == "/approve" {
			out.note("Approved " + r.Name + ", connecting…")
		}
	case cmd == "/to":
		name, text, ok := strings.Cut(rest, ":")
		if !ok {
			return false, errors.New("use /to NAME: TEXT")
		}
		_, err = t.Send(strings.TrimSpace(name), strings.TrimSpace(text))
	case cmd == "/who":
		s := t.Snapshot()
		if out.json {
			out.emit(map[string]any{"event": "team", "team": s})
			return false, nil
		}
		for _, a := range s.Agents {
			line := a.Name
			if a.You {
				line += " (you)"
			} else {
				line += " · " + a.Connection
			}
			if a.Status != nil {
				line += " · " + describe(a.Status)
			}
			out.say("%s", printable(line))
		}
	case strings.HasPrefix(cmd, "/"):
		return false, fmt.Errorf("unknown command %s, try /help", cmd)
	default:
		_, err = t.Send("", l)
	}
	return false, err
}

func describe(s *team.Status) string {
	d := s.Task
	if len(s.Files) > 0 {
		d += " [" + strings.Join(s.Files, ", ") + "]"
	}
	if s.Progress != "" {
		d += " · " + s.Progress
	}
	return d
}

func showEvent(o *output, e team.Event) {
	name, text := printable(e.Name), printable(e.Text)
	switch e.Type {
	case "message":
		if e.To == "you" {
			name += " (to you)"
		}
		o.say("%s: %s", name, text)
	case "status":
		o.say("%s is working on: %s", name, printable(describe(e.Status)))
	case "join_request":
		o.say("%s wants to join. Number: %s\n  /approve if the other side shows the same number, otherwise /deny", name, e.Number)
	case "waiting":
		o.say("Asking %s to let you in. Number: %s (must be the same on both sides)", name, e.Number)
	case "joined":
		o.say("%s is connected", name)
	case "left":
		o.say("%s: %s", name, text)
	case "approved":
		o.say("You're in. %s", teamHelp)
	default:
		o.say("%s: %s", e.Type, text)
	}
}

// printable drops control characters, so others can't send terminal escapes.
func printable(s string) string {
	return strings.Map(func(r rune) rune {
		if (r < 0x20 && r != '\n' && r != '\t') || (r >= 0x7f && r < 0xa0) {
			return -1
		}
		return r
	}, s)
}
