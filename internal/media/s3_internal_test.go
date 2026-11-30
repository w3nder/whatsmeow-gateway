package media

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/smithy-go"
)

type s3Reply struct {
	status int
	code   string
}

type fakeS3 struct {
	mu      sync.Mutex
	replies []s3Reply
	bodies  []string
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.bodies = append(f.bodies, string(body))
	reply := s3Reply{status: http.StatusOK}
	if len(f.replies) > 0 {
		reply, f.replies = f.replies[0], f.replies[1:]
	}
	f.mu.Unlock()

	if reply.status == http.StatusOK {
		w.WriteHeader(http.StatusOK)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(reply.status)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>simulated</Message></Error>`, reply.code)
}

func (f *fakeS3) attempts() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.bodies...)
}

func newFakeS3Store(t *testing.T, replies ...s3Reply) (*S3Store, *fakeS3) {
	t.Helper()
	fake := &fakeS3{replies: replies}
	ts := httptest.NewServer(fake)
	t.Cleanup(ts.Close)

	noWait := retry.BackoffDelayerFunc(func(int, error) (time.Duration, error) { return 0, nil })
	store, err := newS3Store(context.Background(), S3Config{
		Bucket:          "sender-wa",
		Region:          "sa-saopaulo-1",
		Endpoint:        ts.URL,
		AccessKeyID:     "key",
		SecretAccessKey: "secret",
	}, noWait)
	if err != nil {
		t.Fatalf("newS3Store: %v", err)
	}
	return store, fake
}

func TestPutTreatsAConcurrentUpdateOfTheSameKeyAsRetryable(t *testing.T) {
	store, fake := newFakeS3Store(t, s3Reply{status: http.StatusConflict, code: codeConcurrentObjectUpdate})

	if err := store.Put(context.Background(), "inbound-media/tenant/3EB0", "image/jpeg", []byte("jpeg")); err != nil {
		t.Fatalf("a concurrent update of the same key must end stored, got %v", err)
	}
	if got := fake.attempts(); len(got) != 2 || got[1] != "jpeg" {
		t.Fatalf("the object must be written again with the same bytes, got %q", got)
	}
}

func TestPutRetriesTransientFailuresUntilTheObjectIsStored(t *testing.T) {
	store, fake := newFakeS3Store(t,
		s3Reply{status: http.StatusServiceUnavailable, code: "ServiceUnavailable"},
		s3Reply{status: http.StatusTooManyRequests, code: "SlowDown"},
		s3Reply{status: http.StatusInternalServerError, code: "InternalError"},
	)

	if err := store.Put(context.Background(), "inbound-media/tenant/3EB1", "audio/ogg", []byte("ogg")); err != nil {
		t.Fatalf("transient failures must be retried, got %v", err)
	}
	if got := len(fake.attempts()); got != 4 {
		t.Fatalf("expected 4 attempts, got %d", got)
	}
}

func TestPutStreamRetriesWithTheWholeBody(t *testing.T) {
	store, fake := newFakeS3Store(t, s3Reply{status: http.StatusConflict, code: codeConcurrentObjectUpdate})

	if err := store.PutStream(context.Background(), "calls/rec", "audio/ogg", bytes.NewReader([]byte("gravacao"))); err != nil {
		t.Fatalf("PutStream: %v", err)
	}
	if got := fake.attempts(); len(got) != 2 || got[1] != "gravacao" {
		t.Fatalf("the retry must resend the whole body, got %q", got)
	}
}

func TestPutGivesUpOnAPermanentFailureWithoutRetrying(t *testing.T) {
	store, fake := newFakeS3Store(t, s3Reply{status: http.StatusForbidden, code: "AccessDenied"})

	err := store.Put(context.Background(), "inbound-media/tenant/3EB2", "image/png", []byte("png"))
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "AccessDenied" {
		t.Fatalf("expected the AccessDenied api error, got %v", err)
	}
	if got := len(fake.attempts()); got != 1 {
		t.Fatalf("a permanent failure must not be retried, got %d attempts", got)
	}
}

func TestPutStopsAfterTheMaximumAttempts(t *testing.T) {
	replies := make([]s3Reply, maxAttempts+1)
	for i := range replies {
		replies[i] = s3Reply{status: http.StatusServiceUnavailable, code: "ServiceUnavailable"}
	}
	store, fake := newFakeS3Store(t, replies...)

	if err := store.Put(context.Background(), "inbound-media/tenant/3EB3", "image/png", []byte("png")); err == nil {
		t.Fatal("expected an error once every attempt failed")
	}
	if got := len(fake.attempts()); got != maxAttempts {
		t.Fatalf("expected %d attempts, got %d", maxAttempts, got)
	}
}
