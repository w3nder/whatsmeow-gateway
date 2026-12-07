package call_test

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/w3nder/whatsmeow-gateway/internal/call"
)

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func newLoggedManager(t *testing.T) (*call.Manager, *syncBuf) {
	t.Helper()
	logs := &syncBuf{}
	m := call.NewManager(&memPublisher{}, newMemStore(),
		func(channelID string) call.Identity {
			return call.Identity{PhoneNumberID: channelID, TenantID: "t1"}
		},
		nil, nil,
		call.Options{TmpDir: t.TempDir(), Record: true, Now: time.Now},
		slog.New(slog.NewTextHandler(logs, nil)),
	)
	t.Cleanup(func() { m.WaitForRecordings(10 * time.Second) })
	return m, logs
}

func TestContactToAppFullQueueDropsOldestAndCounts(t *testing.T) {
	m, logs := newLoggedManager(t)
	caller := &fakeCaller{}
	m.Attach("chan-a", caller)
	lc := &fakeCall{id: "C1"}
	caller.fireIncoming(lc)

	stream, detach, _ := m.AttachStream("chan-a", "C1")
	defer detach()

	for i := 0; i < 60; i++ {
		lc.feedAudio([]float32{float32(i)})
	}

	first := <-stream.Audio()
	if first[0] != 10 {
		t.Errorf("oldest kept frame = %v, want 10 (the 10 oldest dropped)", first[0])
	}
	if !strings.Contains(logs.String(), "dropped_total=1") {
		t.Errorf("missing first-drop warning in log: %s", logs.String())
	}

	lc.fireEnd("hangup")
	waitLog(t, logs, "dropped_contact_to_app=10")
}

func TestReattachKeepsTheDropTotal(t *testing.T) {
	m, logs := newLoggedManager(t)
	caller := &fakeCaller{}
	m.Attach("chan-a", caller)
	lc := &fakeCall{id: "C1"}
	caller.fireIncoming(lc)

	_, _, _ = m.AttachStream("chan-a", "C1")
	for i := 0; i < 55; i++ {
		lc.feedAudio([]float32{1})
	}
	_, detach, _ := m.AttachStream("chan-a", "C1")
	defer detach()
	for i := 0; i < 55; i++ {
		lc.feedAudio([]float32{1})
	}

	lc.fireEnd("hangup")
	waitLog(t, logs, "dropped_contact_to_app=10")
}

func TestAppToContactFullQueueCountsDrops(t *testing.T) {
	m, logs := newLoggedManager(t)
	caller := &fakeCaller{}
	m.Attach("chan-a", caller)
	lc := &fakeCall{id: "C1"}
	caller.fireIncoming(lc)

	stream, detach, _ := m.AttachStream("chan-a", "C1")
	defer detach()

	for i := 0; i < 60; i++ {
		if err := stream.WriteAudio([]byte{1, 0}); err != nil {
			t.Fatal(err)
		}
	}

	lc.fireEnd("hangup")
	waitLog(t, logs, "dropped_app_to_contact=10")
}

func waitLog(t *testing.T, logs *syncBuf, want string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(logs.String(), want) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("log does not contain %q:\n%s", want, logs.String())
}
