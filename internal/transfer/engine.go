// Package transfer is the file transfer engine: bidirectional, resumable,
// flow-controlled. It is a port of the web app's transfer.ts and must stay
// wire-compatible with it (see PROTOCOL.md).
//
// The engine outlives individual WebRTC links. When a link drops, active
// transfers pause; when a new link is attached they resume and only the chunks
// the receiver has not yet written are sent again.
//
// Control channel (JSON):
//
//	offer   {id,name,size,mime,chunk}  sender   -> receiver
//	accept  {id} | reject {id}         receiver -> sender
//	ack     {id,bytes}                 receiver -> sender   bytes durably written
//	probe   {id}                       sender   -> receiver "where were we?" after reconnecting
//	resume  {id,missing,bytes}         receiver -> sender   chunk ranges still needed [[from,to),...]
//	done    {id}                       receiver -> sender   file complete and closed
//	cancel  {id}                       either direction
//	hello   {kind,name}                either direction     who is on the other end (optional)
//
// Data channels (binary): [u32 id][u32 chunk index][payload], big-endian.
// Chunks are spread over several unordered channels; each chunk lands at
// index * chunk.
package transfer

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"mime"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/peer"
)

const (
	header         = 8
	maxChunk       = 256 * 1024
	highWater      = 8 << 20
	lowWater       = 2 << 20
	flowWindow     = 128 << 20
	ackBytes       = 32 << 20
	ackInterval    = time.Second
	updateInterval = 100 * time.Millisecond
)

// Status of a transfer.
type Status string

const (
	Waiting      Status = "waiting"
	Offered      Status = "offered"
	Transferring Status = "transferring"
	Paused       Status = "paused"
	Saving       Status = "saving"
	Done         Status = "done"
	Rejected     Status = "rejected"
	Cancelled    Status = "cancelled"
	Failed       Status = "failed"
)

// Final reports whether the status will not change again.
func (s Status) Final() bool { return s == Done || s == Rejected || s == Cancelled || s == Failed }

// Info is a snapshot of one transfer.
type Info struct {
	ID        uint32    `json:"id"`
	Direction string    `json:"direction"` // send | receive
	Name      string    `json:"name"`
	Size      int64     `json:"size"`
	Mime      string    `json:"mime,omitempty"`
	Status    Status    `json:"status"`
	Bytes     int64     `json:"bytes"`
	Path      string    `json:"path,omitempty"` // local file (source or destination)
	Resumes   int       `json:"resumes,omitempty"`
	Error     string    `json:"error,omitempty"`
	Started   time.Time `json:"-"`
	Finished  time.Time `json:"-"`
	pausedAt  time.Time
	pausedDur time.Duration
}

// Active is the time spent transferring (excluding pauses).
func (i Info) Active() time.Duration {
	end := i.Finished
	if end.IsZero() {
		end = time.Now()
	}
	if i.Started.IsZero() {
		return 0
	}
	return end.Sub(i.Started) - i.pausedDur
}

// File is something to send: a local path and the name the receiver sees.
// Name may contain "/" for files inside a folder.
type File struct {
	Path string
	Name string
}

// Decision is the receiver's answer to an offer.
type Decision struct {
	Accept bool
	Path   string // final destination when accepted
}

type control struct {
	T       string     `json:"t"`
	ID      uint32     `json:"id"`
	Name    string     `json:"name"`
	Size    int64      `json:"size"`
	Mime    string     `json:"mime"`
	Chunk   int        `json:"chunk"`
	Bytes   int64      `json:"bytes"`
	Missing [][2]int64 `json:"missing"`
	Kind    string     `json:"kind"`
}

type outgoing struct {
	info      *Info
	chunk     int
	mail      []control
	acked     int64
	cancelled bool
}

type incoming struct {
	info     *Info
	chunk    int64
	count    int64
	f        *os.File
	part     string
	state    []byte // per chunk: 0 missing, 1 writing, 2 written
	written  int64
	lastAck  int64
	ackTimer *time.Timer
}

var (
	errCancelled = errors.New("cancelled")
	errLinkLost  = errors.New("link lost")
)

// Engine runs transfers over whatever link is currently attached.
type Engine struct {
	// OnUpdate is called (throttled) whenever a transfer changes.
	OnUpdate func(Info)
	// OnHello is called when the other side says who it is.
	OnHello func(kind, name string)
	// Decide answers an incoming offer. Nil rejects everything.
	Decide func(Info) Decision
	// Kind and Name are announced to the other side in a hello message.
	Kind, Name string

	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	link     *peer.Link
	out      map[uint32]*outgoing
	in       map[uint32]*incoming
	queue    []*outgoing
	pumping  bool
	wake     chan struct{}
	lastEmit map[uint32]time.Time
	updates  chan Info
}

// NewEngine creates an idle engine.
func NewEngine() *Engine {
	ctx, cancel := context.WithCancel(context.Background())
	e := &Engine{
		OnUpdate: func(Info) {},
		OnHello:  func(string, string) {},
		ctx:      ctx,
		cancel:   cancel,
		out:      map[uint32]*outgoing{},
		in:       map[uint32]*incoming{},
		wake:     make(chan struct{}),
		lastEmit: map[uint32]time.Time{},
		updates:  make(chan Info, 4096),
	}
	// One dispatcher keeps updates in order and never calls out with the lock held.
	go func() {
		for i := range e.updates {
			e.OnUpdate(i)
		}
	}()
	return e
}

// broadcast wakes every waiter. Caller holds mu.
func (e *Engine) broadcast() {
	close(e.wake)
	e.wake = make(chan struct{})
}

// wait releases mu, blocks until the next broadcast (or timeout), and re-locks.
func (e *Engine) wait(d time.Duration) error {
	w := e.wake
	e.mu.Unlock()
	defer e.mu.Lock()
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-w:
	case <-t.C:
	case <-e.ctx.Done():
		return errCancelled
	}
	return nil
}

// ---- link lifecycle ---------------------------------------------------------

// Attach starts using a (new) link and picks up where transfers left off.
func (e *Engine) Attach(l *peer.Link) {
	for _, ch := range l.Data {
		ch.SetBufferedAmountLowThreshold(lowWater)
		ch.OnBufferedAmountLow(func() {
			e.mu.Lock()
			e.broadcast()
			e.mu.Unlock()
		})
	}

	e.mu.Lock()
	e.link = l
	e.sendControlLocked(map[string]any{"t": "hello", "kind": e.Kind, "name": e.Name})
	for _, o := range e.out {
		switch o.info.Status {
		case Waiting:
			if len(e.queue) > 0 && e.queue[0] == o {
				e.sendOfferLocked(o)
			}
		case Paused, Saving, Transferring:
			e.sendControlLocked(map[string]any{"t": "probe", "id": o.info.ID})
		}
	}
	e.broadcast()
	e.mu.Unlock()

	// Listen only now that e.link is set, so that early messages get answers.
	for _, ch := range l.Data {
		l.OnMessage(ch, func(m webrtc.DataChannelMessage) { e.onChunk(m.Data) })
	}
	l.OnMessage(l.Control, func(m webrtc.DataChannelMessage) {
		var c control
		if json.Unmarshal(m.Data, &c) == nil {
			e.onControl(l, c)
		}
	})
	go e.processQueue()
}

// Detach stops using the current link (it died); active transfers pause.
func (e *Engine) Detach() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.link = nil
	for _, o := range e.out {
		if o.info.Status == Transferring || o.info.Status == Saving {
			e.pause(o.info)
		}
	}
	for _, in := range e.in {
		if in.info.Status == Transferring {
			e.pause(in.info)
		}
	}
	e.broadcast()
}

// Close cancels everything and removes partial downloads.
func (e *Engine) Close() {
	e.mu.Lock()
	for _, o := range e.out {
		o.cancelled = true
	}
	for _, in := range e.in {
		if !in.info.Status.Final() {
			e.abortIncoming(in)
		}
	}
	e.link = nil
	e.broadcast()
	e.mu.Unlock()
	e.cancel()
}

// ---- public API -------------------------------------------------------------

// Send queues files; they go one at a time to use the full link.
func (e *Engine) Send(files []File) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, f := range files {
		st, err := os.Stat(f.Path)
		if err != nil {
			return err
		}
		if !st.Mode().IsRegular() {
			return fmt.Errorf("%s: not a regular file", f.Path)
		}
		info := &Info{
			ID:        randomID(),
			Direction: "send",
			Name:      f.Name,
			Size:      st.Size(),
			Mime:      mime.TypeByExtension(filepath.Ext(f.Name)),
			Status:    Waiting,
			Path:      f.Path,
		}
		o := &outgoing{info: info}
		e.out[info.ID] = o
		e.queue = append(e.queue, o)
		e.emit(info, true)
	}
	go e.processQueue()
	return nil
}

// Snapshot returns all transfers.
func (e *Engine) Snapshot() []Info {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []Info
	for _, o := range e.out {
		out = append(out, *o.info)
	}
	for _, in := range e.in {
		out = append(out, *in.info)
	}
	return out
}

// Pending reports whether any transfer is still in progress.
func (e *Engine) Pending() bool {
	for _, i := range e.Snapshot() {
		if !i.Status.Final() && i.Status != Offered {
			return true
		}
	}
	return false
}

// ---- sending ------------------------------------------------------------------

func (e *Engine) sendOfferLocked(o *outgoing) {
	if e.link == nil {
		return
	}
	if o.chunk == 0 {
		o.chunk = min(maxChunk, e.link.MaxMessageSize()) - header
	}
	i := o.info
	e.sendControlLocked(map[string]any{"t": "offer", "id": i.ID, "name": i.Name, "size": i.Size, "mime": i.Mime, "chunk": o.chunk})
}

func (e *Engine) processQueue() {
	e.mu.Lock()
	if e.pumping || e.link == nil {
		e.mu.Unlock()
		return
	}
	e.pumping = true
	for len(e.queue) > 0 {
		o := e.queue[0]
		if !o.cancelled {
			if err := e.sendOne(o); err != nil && !errors.Is(err, errCancelled) && !o.cancelled {
				o.info.Status = Failed
				o.info.Error = err.Error()
				e.emit(o.info, true)
			}
		}
		e.queue = e.queue[1:]
	}
	e.pumping = false
	e.mu.Unlock()
}

// sendOne runs with mu held (released while waiting).
func (e *Engine) sendOne(o *outgoing) error {
	info := o.info
	e.sendOfferLocked(o)
	reply, err := e.next(o, "accept", "reject")
	if err != nil {
		return err
	}
	if reply.T == "reject" {
		info.Status = Rejected
		e.emit(info, true)
		return nil
	}
	info.Status = Transferring
	info.Started = time.Now()
	e.emit(info, true)

	ranges := [][2]int64{{0, ceilDiv(info.Size, int64(o.chunk))}}
	for {
		err := e.pump(o, ranges)
		if err == nil && info.Status == Transferring {
			info.Status = Saving
			e.emit(info, true)
		}
		if err != nil && !errors.Is(err, errLinkLost) {
			return err
		}
		msg, err := e.next(o, "done", "resume")
		if err != nil {
			return err
		}
		if msg.T == "done" {
			break
		}
		ranges = msg.Missing
		o.acked = msg.Bytes
		info.Bytes = msg.Bytes
		e.unpause(info)
		info.Status = Transferring
		e.emit(info, true)
	}
	info.Bytes = info.Size
	info.Status = Done
	info.Finished = time.Now()
	e.emit(info, true)
	return nil
}

func (e *Engine) next(o *outgoing, kinds ...string) (control, error) {
	for {
		if o.cancelled {
			return control{}, errCancelled
		}
		for i, m := range o.mail {
			for _, k := range kinds {
				if m.T == k {
					o.mail = append(o.mail[:i], o.mail[i+1:]...)
					return m, nil
				}
			}
		}
		if err := e.wait(time.Minute); err != nil {
			return control{}, err
		}
	}
}

func (e *Engine) pump(o *outgoing, ranges [][2]int64) error {
	link := e.link
	if link == nil {
		return errLinkLost
	}
	f, err := os.Open(o.info.Path)
	if err != nil {
		return err
	}
	defer f.Close()
	chunk := int64(o.chunk)
	id := o.info.ID
	ackBase := o.acked
	var sent int64
	var lastProgress time.Time

	for _, r := range ranges {
		for idx := r[0]; idx < r[1]; idx++ {
			// Flow control: don't run too far ahead of what the receiver has written.
			for sent-(o.acked-ackBase) > flowWindow {
				if err := e.check(o, link); err != nil {
					return err
				}
				if err := e.wait(time.Second); err != nil {
					return err
				}
			}
			ch, err := e.writableChannel(o, link)
			if err != nil {
				return err
			}
			n := min(chunk, o.info.Size-idx*chunk)
			buf := make([]byte, header+n)
			binary.BigEndian.PutUint32(buf[0:4], id)
			binary.BigEndian.PutUint32(buf[4:8], uint32(idx))
			// Read without the lock so control messages keep flowing.
			e.mu.Unlock()
			_, rerr := f.ReadAt(buf[header:], idx*chunk)
			serr := error(nil)
			if rerr == nil {
				serr = ch.Send(buf)
			}
			e.mu.Lock()
			if rerr != nil {
				return fmt.Errorf("read %s: %w", o.info.Path, rerr)
			}
			if serr != nil {
				return errLinkLost
			}
			sent += n
			if now := time.Now(); now.Sub(lastProgress) > updateInterval {
				lastProgress = now
				o.info.Bytes = max(o.acked, min(o.info.Size, ackBase+sent-buffered(link)))
				e.emit(o.info, false)
			}
		}
	}
	return nil
}

func (e *Engine) check(o *outgoing, link *peer.Link) error {
	if o.cancelled {
		return errCancelled
	}
	if e.link != link {
		return errLinkLost
	}
	return nil
}

func (e *Engine) writableChannel(o *outgoing, link *peer.Link) (*webrtc.DataChannel, error) {
	for {
		if err := e.check(o, link); err != nil {
			return nil, err
		}
		var best *webrtc.DataChannel
		for _, ch := range link.Data {
			if ch.ReadyState() != webrtc.DataChannelStateOpen {
				return nil, errLinkLost
			}
			if ch.BufferedAmount() < highWater && (best == nil || ch.BufferedAmount() < best.BufferedAmount()) {
				best = ch
			}
		}
		if best != nil {
			return best, nil
		}
		if err := e.wait(500 * time.Millisecond); err != nil {
			return nil, err
		}
	}
}

func buffered(l *peer.Link) int64 {
	var t int64
	for _, ch := range l.Data {
		t += int64(ch.BufferedAmount())
	}
	return t
}

// ---- receiving ----------------------------------------------------------------

func (e *Engine) onChunk(buf []byte) {
	if len(buf) < header {
		return
	}
	id := binary.BigEndian.Uint32(buf[0:4])
	idx := int64(binary.BigEndian.Uint32(buf[4:8]))
	e.mu.Lock()
	in := e.in[id]
	if in == nil || in.f == nil || in.info.Status != Transferring || idx >= in.count || in.state[idx] != 0 {
		e.mu.Unlock()
		return
	}
	in.state[idx] = 1
	f := in.f
	e.mu.Unlock()

	data := buf[header:]
	_, err := f.WriteAt(data, idx*in.chunk)

	e.mu.Lock()
	defer e.mu.Unlock()
	if in.info.Status.Final() {
		return
	}
	if err != nil {
		e.failIncoming(in, "could not write to disk: "+err.Error())
		return
	}
	in.state[idx] = 2
	in.written++
	in.info.Bytes += int64(len(data))
	if in.written == in.count {
		e.finishIncoming(in)
		return
	}
	e.scheduleAck(in)
	e.emit(in.info, false)
}

func (e *Engine) scheduleAck(in *incoming) {
	if in.info.Bytes-in.lastAck >= ackBytes {
		e.sendAck(in)
		return
	}
	if in.ackTimer == nil {
		in.ackTimer = time.AfterFunc(ackInterval, func() {
			e.mu.Lock()
			defer e.mu.Unlock()
			if in.ackTimer != nil && !in.info.Status.Final() {
				e.sendAck(in)
			}
		})
	}
}

func (e *Engine) sendAck(in *incoming) {
	if in.ackTimer != nil {
		in.ackTimer.Stop()
		in.ackTimer = nil
	}
	in.lastAck = in.info.Bytes
	e.sendControlLocked(map[string]any{"t": "ack", "id": in.info.ID, "bytes": in.info.Bytes})
}

func (e *Engine) missing(in *incoming) [][2]int64 {
	out := [][2]int64{}
	for i := int64(0); i < int64(len(in.state)); i++ {
		if in.state[i] != 0 {
			continue
		}
		start := i
		for i < int64(len(in.state)) && in.state[i] == 0 {
			i++
		}
		out = append(out, [2]int64{start, i})
	}
	return out
}

func (e *Engine) finishIncoming(in *incoming) {
	if in.ackTimer != nil {
		in.ackTimer.Stop()
		in.ackTimer = nil
	}
	e.unpause(in.info)
	in.info.Status = Saving
	e.emit(in.info, true)
	err := in.f.Sync()
	if cerr := in.f.Close(); err == nil {
		err = cerr
	}
	in.f = nil
	if err == nil {
		var final string
		final, err = claim(in.info.Path)
		if err == nil {
			err = os.Rename(in.part, final)
			in.info.Path = final
		}
	}
	if err != nil {
		e.failIncoming(in, "could not save file: "+err.Error())
		return
	}
	in.info.Status = Done
	in.info.Finished = time.Now()
	e.sendControlLocked(map[string]any{"t": "done", "id": in.info.ID})
	e.emit(in.info, true)
}

func (e *Engine) failIncoming(in *incoming, msg string) {
	if in.info.Status.Final() {
		return
	}
	e.abortIncoming(in)
	in.info.Status = Failed
	in.info.Error = msg
	e.sendControlLocked(map[string]any{"t": "cancel", "id": in.info.ID})
	e.emit(in.info, true)
}

func (e *Engine) abortIncoming(in *incoming) {
	if in.ackTimer != nil {
		in.ackTimer.Stop()
		in.ackTimer = nil
	}
	if in.f != nil {
		in.f.Close()
		in.f = nil
	}
	if in.part != "" {
		os.Remove(in.part)
	}
	in.info.Status = Cancelled
	e.emit(in.info, true)
}

func (e *Engine) accept(in *incoming, dest string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	part := dest + ".sendfast-part"
	f, err := os.OpenFile(part, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	in.f = f
	in.part = part
	in.info.Path = dest
	in.state = make([]byte, in.count)
	in.info.Status = Transferring
	in.info.Started = time.Now()
	return nil
}

// ---- control ------------------------------------------------------------------

func (e *Engine) onControl(from *peer.Link, m control) {
	if m.T == "hello" {
		e.OnHello(m.Kind, m.Name)
		return
	}
	if m.T == "offer" {
		e.onOffer(m)
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	switch m.T {
	case "probe":
		in := e.in[m.ID]
		switch {
		case in == nil || in.info.Status == Failed || in.info.Status == Cancelled || in.info.Status == Rejected:
			e.sendControlLocked(map[string]any{"t": "cancel", "id": m.ID})
		case in.info.Status == Done:
			e.sendControlLocked(map[string]any{"t": "done", "id": m.ID})
		case in.state != nil && in.info.Status != Saving:
			e.unpause(in.info)
			in.info.Status = Transferring
			e.sendControlLocked(map[string]any{"t": "resume", "id": m.ID, "missing": e.missing(in), "bytes": in.info.Bytes})
			e.emit(in.info, true)
		}
	case "ack":
		if o := e.out[m.ID]; o != nil {
			o.acked = max(o.acked, m.Bytes)
			if o.acked > o.info.Bytes {
				o.info.Bytes = o.acked
				e.emit(o.info, false)
			}
			e.broadcast()
		}
	case "accept", "reject", "resume", "done":
		if o := e.out[m.ID]; o != nil {
			o.mail = append(o.mail, m)
			e.broadcast()
		}
	case "cancel":
		if o := e.out[m.ID]; o != nil && !o.info.Status.Final() {
			o.cancelled = true
			o.info.Status = Cancelled
			e.emit(o.info, true)
			e.broadcast()
		}
		if in := e.in[m.ID]; in != nil && !in.info.Status.Final() {
			e.abortIncoming(in)
		}
	}
}

func (e *Engine) onOffer(m control) {
	e.mu.Lock()
	if known := e.in[m.ID]; known != nil {
		// Re-sent after a reconnect: our answer may have been lost, repeat it.
		if known.state != nil {
			e.sendControlLocked(map[string]any{"t": "accept", "id": m.ID})
		} else if known.info.Status == Rejected {
			e.sendControlLocked(map[string]any{"t": "reject", "id": m.ID})
		}
		e.mu.Unlock()
		return
	}
	chunk := int64(max(1, m.Chunk))
	if m.Size < 0 {
		e.mu.Unlock()
		return
	}
	info := &Info{ID: m.ID, Direction: "receive", Name: m.Name, Size: m.Size, Mime: m.Mime, Status: Offered}
	in := &incoming{info: info, chunk: chunk, count: ceilDiv(m.Size, chunk)}
	e.in[m.ID] = in
	e.emit(info, true)
	decide := e.Decide
	snapshot := *info
	e.mu.Unlock()

	d := Decision{}
	if decide != nil {
		d = decide(snapshot)
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if info.Status != Offered {
		return
	}
	if !d.Accept {
		info.Status = Rejected
		e.sendControlLocked(map[string]any{"t": "reject", "id": m.ID})
		e.emit(info, true)
		return
	}
	if err := e.accept(in, d.Path); err != nil {
		info.Status = Rejected
		info.Error = err.Error()
		e.sendControlLocked(map[string]any{"t": "reject", "id": m.ID})
		e.emit(info, true)
		return
	}
	e.sendControlLocked(map[string]any{"t": "accept", "id": m.ID})
	e.emit(info, true)
	if in.count == 0 {
		e.finishIncoming(in)
	}
}

func (e *Engine) sendControlLocked(m map[string]any) {
	if e.link == nil || e.link.Control.ReadyState() != webrtc.DataChannelStateOpen {
		return
	}
	b, _ := json.Marshal(m)
	_ = e.link.Control.SendText(string(b))
}

func (e *Engine) pause(i *Info) {
	i.Status = Paused
	i.pausedAt = time.Now()
	e.emit(i, true)
}

func (e *Engine) unpause(i *Info) {
	if i.pausedAt.IsZero() {
		return
	}
	i.pausedDur += time.Since(i.pausedAt)
	i.pausedAt = time.Time{}
	i.Resumes++
}

func (e *Engine) emit(i *Info, force bool) {
	now := time.Now()
	if !force && now.Sub(e.lastEmit[i.ID]) < updateInterval {
		return
	}
	e.lastEmit[i.ID] = now
	select {
	case e.updates <- *i:
	default:
		if force { // a state change must not be lost; progress ticks may be
			go func(snap Info) { e.updates <- snap }(*i)
		}
	}
}

// claim returns a path that doesn't exist yet: p, or "name (1).ext", ...
func claim(p string) (string, error) {
	ext := filepath.Ext(p)
	base := p[:len(p)-len(ext)]
	for n := 0; n < 10000; n++ {
		c := p
		if n > 0 {
			c = fmt.Sprintf("%s (%d)%s", base, n, ext)
		}
		if _, err := os.Lstat(c); errors.Is(err, os.ErrNotExist) {
			return c, nil
		}
	}
	return "", fmt.Errorf("too many files named %s", filepath.Base(p))
}

func ceilDiv(a, b int64) int64 {
	if a <= 0 {
		return 0
	}
	return (a + b - 1) / b
}

func randomID() uint32 {
	for {
		if v := rand.Uint32(); v != 0 {
			return v
		}
	}
}
