package amqp

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	rabbitmq "github.com/rabbitmq/amqp091-go"
)

type fakeConfirmed struct {
	failures int
	closed   bool
	calls    int
	keys     []string
	bodies   [][]byte
}

func (f *fakeConfirmed) PublishConfirmed(_ context.Context, routingKey string, msg rabbitmq.Publishing) error {
	f.calls++
	if f.calls <= f.failures {
		return errors.New("broker refused the message")
	}
	f.keys = append(f.keys, routingKey)
	f.bodies = append(f.bodies, msg.Body)
	return nil
}

func (f *fakeConfirmed) IsClosed() bool { return f.closed }

func (f *fakeConfirmed) Close() error {
	f.closed = true
	return nil
}

func withoutConfirmBackoff(t *testing.T) {
	t.Helper()
	old := confirmBackoff
	confirmBackoff = 0
	t.Cleanup(func() { confirmBackoff = old })
}

func TestPublishInboundRetriesUntilTheBrokerConfirms(t *testing.T) {
	withoutConfirmBackoff(t)
	ch := &fakeConfirmed{failures: 2}
	p := &Publisher{confirmed: ch}

	if err := p.PublishInbound(context.Background(), map[string]string{"providerMessageId": "3EB0"}); err != nil {
		t.Fatalf("PublishInbound: %v", err)
	}
	if ch.calls != 3 || len(ch.keys) != 1 || ch.keys[0] != InboundRoutingKey {
		t.Fatalf("expected two refusals then one confirmed publish, got %d calls and %v", ch.calls, ch.keys)
	}
	var got map[string]string
	if err := json.Unmarshal(ch.bodies[0], &got); err != nil || got["providerMessageId"] != "3EB0" {
		t.Fatalf("unexpected body %s: %v", ch.bodies[0], err)
	}
}

func TestPublishGroupInboundReopensAClosedChannel(t *testing.T) {
	withoutConfirmBackoff(t)
	dead := &fakeConfirmed{closed: true}
	fresh := &fakeConfirmed{}
	p := &Publisher{confirmed: dead, open: func() (confirmedChannel, error) { return fresh, nil }}

	if err := p.PublishGroupInbound(context.Background(), map[string]string{}); err != nil {
		t.Fatalf("PublishGroupInbound: %v", err)
	}
	if dead.calls != 0 || len(fresh.keys) != 1 || fresh.keys[0] != GroupInboundRoutingKey {
		t.Fatalf("the publish must go through a reopened channel, got dead=%d fresh=%v", dead.calls, fresh.keys)
	}
	if p.confirmed != fresh {
		t.Fatal("the reopened channel must replace the closed one")
	}
}

func TestPublishInboundFailsAfterEveryAttemptIsRefused(t *testing.T) {
	withoutConfirmBackoff(t)
	ch := &fakeConfirmed{failures: confirmAttempts}
	p := &Publisher{confirmed: ch}

	if err := p.PublishInbound(context.Background(), map[string]string{}); err == nil {
		t.Fatal("expected an error once every attempt was refused")
	}
	if ch.calls != confirmAttempts {
		t.Fatalf("expected %d attempts, got %d", confirmAttempts, ch.calls)
	}
}

func TestPublishInboundKeepsTryingWhenReopeningFails(t *testing.T) {
	withoutConfirmBackoff(t)
	fresh := &fakeConfirmed{}
	opens := 0
	p := &Publisher{confirmed: &fakeConfirmed{closed: true}, open: func() (confirmedChannel, error) {
		opens++
		if opens == 1 {
			return nil, errors.New("connection blocked")
		}
		return fresh, nil
	}}

	if err := p.PublishInbound(context.Background(), map[string]string{}); err != nil {
		t.Fatalf("PublishInbound: %v", err)
	}
	if opens != 2 || len(fresh.keys) != 1 {
		t.Fatalf("expected a second reopen to deliver the message, got %d opens and %v", opens, fresh.keys)
	}
}
