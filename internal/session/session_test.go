package session

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/files"
	"github.com/Siddhant-Kashyap/sendfast-cli/internal/testserver"
	"github.com/Siddhant-Kashyap/sendfast-cli/internal/transfer"
)

func TestSendAndReceive(t *testing.T) {
	srv := testserver.New(t)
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
