// Command sendfast sends files directly between devices, peer to peer,
// from the terminal. It talks the same protocol as the sendFast web app, so a
// terminal can exchange files with a browser, a phone, or another terminal.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/files"
	"github.com/Siddhant-Kashyap/sendfast-cli/internal/mcpserver"
	"github.com/Siddhant-Kashyap/sendfast-cli/internal/session"
	"github.com/Siddhant-Kashyap/sendfast-cli/internal/transfer"
)

var version = "dev"

func init() {
	// Release builds set version via -ldflags; `go install …@vX` records it here.
	if version == "dev" {
		if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
			version = strings.TrimPrefix(bi.Main.Version, "v")
		}
	}
}

const usage = `sendfast — send files directly between devices, peer to peer.

Usage:
  sendfast send [flags] PATH...      send files or folders
  sendfast recv [flags] [CODE]       receive files (join CODE, or create a room)
  sendfast team [flags] [CODE]       message other agents (create a team, or join CODE)
  sendfast mcp [flags]               run as an MCP server (stdio) for AI agents
  sendfast version

Send creates a room and prints a code, a link and a QR code. Open the link on
any device (browser, phone) or run "sendfast recv CODE" on another machine.
Use "send --to CODE" to send into a room someone else created.

Common flags:
  --json           machine-readable output: one JSON event per line (for agents)
  --server URL     sendFast server (default $SENDFAST_SERVER or ` + session.DefaultServer + `)
  --relay          always go through the encrypted relay (hides your IP from the peer)
  --name NAME      how you appear to the other side (default: sendfast · <hostname>)
  --agent NAME     mark this end as an AI agent, e.g. --agent "Claude Code"

Send flags:
  --to CODE        join an existing room instead of creating one
  --wait DUR       how long to wait for the other side (default 30m)

Recv flags:
  -o, --out DIR    where to save files (default: current folder)
  --max-size SIZE  reject files larger than this, e.g. 2GB (default: no limit)
  --idle DUR       after something was received, exit when idle this long (default 15s)
  --wait DUR       how long to wait for files (default 30m)

MCP flags:
  --agent NAME     how the agent appears to the other side (default "AI agent")
  --inbox DIR      default folder for received files (default ./sendfast-inbox)

Files are never stored on the server. Received files never overwrite existing
ones ("name (1).ext"), and names can't escape the output folder.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	var code int
	switch os.Args[1] {
	case "send":
		code = runSend(os.Args[2:])
	case "recv", "receive":
		code = runRecv(os.Args[2:])
	case "team":
		code = runTeam(os.Args[2:])
	case "mcp":
		code = runMCP(os.Args[2:])
	case "version", "--version", "-v":
		fmt.Println("sendfast", version)
	case "help", "--help", "-h":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", os.Args[1], usage)
		code = 2
	}
	os.Exit(code)
}

// ---- shared ---------------------------------------------------------------------

type common struct {
	json   bool
	server string
	relay  bool
	name   string
	agent  string
	wait   time.Duration
}

func (c *common) register(fs *flag.FlagSet) {
	fs.BoolVar(&c.json, "json", false, "")
	fs.StringVar(&c.server, "server", envOr("SENDFAST_SERVER", session.DefaultServer), "")
	fs.BoolVar(&c.relay, "relay", false, "")
	fs.StringVar(&c.name, "name", "", "")
	fs.StringVar(&c.agent, "agent", os.Getenv("SENDFAST_AGENT"), "")
	fs.DurationVar(&c.wait, "wait", 30*time.Minute, "")
}

// parse allows flags anywhere (agents often put them after the paths).
func parse(fs *flag.FlagSet, args []string) ([]string, error) {
	fs.SetOutput(io.Discard)
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		args = fs.Args()
		if len(args) == 0 {
			return pos, nil
		}
		pos = append(pos, args[0])
		args = args[1:]
	}
}

func (c *common) options(out *output) session.Options {
	host, _ := os.Hostname()
	kind, name := "cli", c.name
	if c.agent != "" {
		kind = "agent"
		if name == "" {
			name = c.agent + " · " + host
		}
	}
	if name == "" {
		name = "sendfast · " + host
	}
	return session.Options{
		Server:     c.server,
		ForceRelay: c.relay,
		Kind:       kind,
		Name:       name,
		UserAgent:  fmt.Sprintf("sendfast/%s (%s; %s)", version, runtime.GOOS, runtime.GOARCH),
		OnEvent:    out.event,
	}
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// ---- send -----------------------------------------------------------------------

func runSend(args []string) int {
	fs := flag.NewFlagSet("send", flag.ContinueOnError)
	var c common
	c.register(fs)
	to := fs.String("to", "", "")
	paths, err := parse(fs, args)
	out := &output{json: c.json}
	if err != nil {
		return out.fail(2, err)
	}
	if len(paths) == 0 {
		return out.fail(2, errors.New("send: give at least one file or folder"))
	}
	list, err := files.Collect(paths)
	if err != nil {
		return out.fail(2, err)
	}

	ctx, stop := signalContext()
	defer stop()
	s, err := session.Open(ctx, *to, c.options(out))
	if err != nil {
		return out.fail(1, err)
	}
	defer s.Close()
	if *to == "" {
		out.room(s, "Waiting for the other device…")
	}
	if err := s.Engine.Send(list); err != nil {
		return out.fail(1, err)
	}

	deadline := time.Now().Add(c.wait)
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			out.note("Cancelled.")
			return 130
		case <-tick.C:
		}
		all := s.Engine.Snapshot()
		if allFinal(all, "send") {
			return out.summary(all, "send")
		}
		if !s.HadPeer() && time.Now().After(deadline) {
			return out.fail(1, fmt.Errorf("nobody joined within %s", c.wait))
		}
	}
}

// ---- recv -----------------------------------------------------------------------

func runRecv(args []string) int {
	fs := flag.NewFlagSet("recv", flag.ContinueOnError)
	var c common
	c.register(fs)
	dir := fs.String("out", ".", "")
	fs.StringVar(dir, "o", ".", "")
	maxSize := fs.String("max-size", "", "")
	idle := fs.Duration("idle", 15*time.Second, "")
	pos, err := parse(fs, args)
	out := &output{json: c.json}
	if err != nil {
		return out.fail(2, err)
	}
	if len(pos) > 1 {
		return out.fail(2, errors.New("recv: at most one room code"))
	}
	limit, err := parseSize(*maxSize)
	if err != nil {
		return out.fail(2, err)
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		return out.fail(1, err)
	}
	code := ""
	if len(pos) == 1 {
		code = pos[0]
	}

	var mu sync.Mutex
	lastActivity := time.Now()
	opts := c.options(out)
	inner := opts.OnEvent
	opts.OnEvent = func(e session.Event) {
		if e.Event == "transfer" {
			mu.Lock()
			lastActivity = time.Now()
			mu.Unlock()
		}
		inner(e)
	}
	opts.Decide = func(i transfer.Info) transfer.Decision {
		if limit > 0 && i.Size > limit {
			return transfer.Decision{}
		}
		p, err := files.SafeJoin(*dir, i.Name)
		if err != nil {
			return transfer.Decision{}
		}
		return transfer.Decision{Accept: true, Path: p}
	}

	ctx, stop := signalContext()
	defer stop()
	s, err := session.Open(ctx, code, opts)
	if err != nil {
		return out.fail(1, err)
	}
	defer s.Close()
	if code == "" {
		out.room(s, "Waiting for files…")
	}

	deadline := time.Now().Add(c.wait)
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	peerGone := false
	for {
		select {
		case <-ctx.Done():
			out.note("Cancelled.")
			return 130
		case <-s.PeerLeft():
			peerGone = true
		case <-tick.C:
		}
		all := s.Engine.Snapshot()
		received := 0
		for _, i := range all {
			if i.Direction == "receive" && i.Status.Final() {
				received++
			}
		}
		pending := s.Engine.Pending()
		mu.Lock()
		quiet := time.Since(lastActivity)
		mu.Unlock()
		switch {
		case received > 0 && !pending && (peerGone || quiet > *idle):
			return out.summary(all, "receive")
		case peerGone && !pending && received == 0 && !s.Connected():
			peerGone = false // they may come back (page reload); keep waiting
		case received == 0 && time.Now().After(deadline):
			return out.fail(1, fmt.Errorf("nothing received within %s", c.wait))
		}
	}
}

// ---- mcp ------------------------------------------------------------------------

func runMCP(args []string) int {
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	server := fs.String("server", envOr("SENDFAST_SERVER", session.DefaultServer), "")
	agent := fs.String("agent", envOr("SENDFAST_AGENT", "AI agent"), "")
	inbox := fs.String("inbox", envOr("SENDFAST_INBOX", "sendfast-inbox"), "")
	if _, err := parse(fs, args); err != nil {
		fmt.Fprintf(os.Stderr, "sendfast: %v\n", err)
		return 2
	}
	ctx, stop := signalContext()
	defer stop()
	err := mcpserver.Run(ctx, mcpserver.Options{
		Server:    *server,
		Agent:     *agent,
		Version:   version,
		Inbox:     *inbox,
		UserAgent: fmt.Sprintf("sendfast/%s (%s; %s; mcp)", version, runtime.GOOS, runtime.GOARCH),
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(os.Stderr, "sendfast mcp: %v\n", err)
		return 1
	}
	return 0
}

// ---- output -----------------------------------------------------------------------

type output struct {
	json bool
	mu   sync.Mutex
	line bool // a progress line is on screen
}

func (o *output) emit(v any) {
	b, _ := json.Marshal(v)
	o.mu.Lock()
	defer o.mu.Unlock()
	os.Stdout.Write(append(b, '\n'))
}

func (o *output) event(e session.Event) {
	if o.json {
		if e.Event == "room" {
			return // printed by room()
		}
		o.emit(e)
		return
	}
	switch e.Event {
	case "peer":
		switch e.State {
		case "hello":
			if e.Name != "" {
				o.say("Connected to %s", e.Name)
			}
		case "left":
			o.say("The other side left.")
		}
	case "link":
		switch e.State {
		case "connected":
			o.say("Link up (%s)", routeName(e.Route))
		case "reconnecting":
			o.say("Connection lost · reconnecting…")
		}
	case "transfer":
		o.progress(*e.Info)
	case "error":
		o.say("Error: %s", e.Error)
	}
}

func (o *output) room(s *session.Session, waiting string) {
	if o.json {
		o.emit(session.Event{Event: "room", Code: s.Code, Link: s.Link})
		return
	}
	fmt.Fprintf(os.Stderr, "\n  Room code: %s\n  Link:      %s\n\n", spaced(s.Code), s.Link)
	printQR(os.Stderr, s.Link)
	fmt.Fprintf(os.Stderr, "  Open the link or scan the QR code on the other device,\n  or run: sendfast recv %s\n\n  %s\n", s.Code, waiting)
}

func (o *output) say(format string, a ...any) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.line {
		fmt.Fprint(os.Stderr, "\r\033[K")
		o.line = false
	}
	fmt.Fprintf(os.Stderr, "  "+format+"\n", a...)
}

func (o *output) note(msg string) {
	if o.json {
		return
	}
	o.say("%s", msg)
}

func (o *output) progress(i transfer.Info) {
	arrow := "↑"
	if i.Direction == "receive" {
		arrow = "↓"
	}
	switch i.Status {
	case transfer.Done:
		o.say("%s %s  %s  done%s", arrow, i.Name, human(i.Size), speedSuffix(i))
		return
	case transfer.Rejected, transfer.Cancelled, transfer.Failed:
		msg := string(i.Status)
		if i.Error != "" {
			msg += ": " + i.Error
		}
		o.say("%s %s  %s", arrow, i.Name, msg)
		return
	case transfer.Offered, transfer.Waiting:
		return
	}
	pct := 100.0
	if i.Size > 0 {
		pct = float64(i.Bytes) * 100 / float64(i.Size)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	fmt.Fprintf(os.Stderr, "\r\033[K  %s %s  %5.1f%%  %s / %s  %s%s", arrow, i.Name, pct, human(i.Bytes), human(i.Size), i.Status, speedSuffix(i))
	o.line = true
}

func (o *output) summary(all []transfer.Info, dir string) int {
	var done, bad int
	var bytes int64
	var paths []string
	for _, i := range all {
		if i.Direction != dir {
			continue
		}
		if i.Status == transfer.Done {
			done++
			bytes += i.Size
			paths = append(paths, i.Path)
		} else {
			bad++
		}
	}
	if o.json {
		o.emit(map[string]any{"event": "done", "direction": dir, "files": done, "failed": bad, "bytes": bytes, "paths": paths})
	} else {
		verb := "Sent"
		if dir == "receive" {
			verb = "Received"
		}
		o.say("%s %d file(s), %s.%s", verb, done, human(bytes), map[bool]string{true: fmt.Sprintf(" %d failed.", bad), false: ""}[bad > 0])
	}
	if bad > 0 || done == 0 {
		return 1
	}
	return 0
}

func (o *output) fail(code int, err error) int {
	if o.json {
		o.emit(map[string]any{"event": "error", "error": err.Error()})
	} else {
		fmt.Fprintf(os.Stderr, "sendfast: %v\n", err)
		if code == 2 {
			fmt.Fprintln(os.Stderr, "Run \"sendfast help\" for usage.")
		}
	}
	return code
}

func allFinal(all []transfer.Info, dir string) bool {
	n := 0
	for _, i := range all {
		if i.Direction != dir {
			continue
		}
		n++
		if !i.Status.Final() {
			return false
		}
	}
	return n > 0
}

func speedSuffix(i transfer.Info) string {
	d := i.Active()
	if d < 500*time.Millisecond || i.Bytes == 0 {
		return ""
	}
	return fmt.Sprintf("  %s/s", human(int64(float64(i.Bytes)/d.Seconds())))
}

func routeName(r string) string {
	switch r {
	case "lan":
		return "direct · same network"
	case "internet":
		return "direct · over internet"
	case "relay":
		return "relayed via TURN"
	}
	return "direct"
}

func human(n int64) string {
	units := []string{"B", "KB", "MB", "GB", "TB"}
	v := float64(n)
	i := 0
	for v >= 1000 && i < len(units)-1 {
		v /= 1000
		i++
	}
	if i == 0 {
		return fmt.Sprintf("%d B", n)
	}
	return fmt.Sprintf("%.1f %s", v, units[i])
}

func parseSize(s string) (int64, error) {
	s = strings.TrimSpace(strings.ToUpper(s))
	if s == "" {
		return 0, nil
	}
	mult := int64(1)
	for _, u := range []struct {
		suf string
		m   int64
	}{{"TB", 1e12}, {"GB", 1e9}, {"MB", 1e6}, {"KB", 1e3}, {"B", 1}} {
		if strings.HasSuffix(s, u.suf) {
			mult = u.m
			s = strings.TrimSpace(strings.TrimSuffix(s, u.suf))
			break
		}
	}
	var v float64
	if _, err := fmt.Sscanf(s, "%g", &v); err != nil || v <= 0 {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	return int64(v * float64(mult)), nil
}

func spaced(code string) string { return strings.Join(strings.Split(code, ""), " ") }

func envOr(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}
