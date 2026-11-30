package gateway

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/w3nder/whatsmeow-gateway/internal/mapper"
)

type flakyDownloader struct {
	failures int
	calls    int
}

func (d *flakyDownloader) Download(context.Context, whatsmeow.DownloadableMessage) ([]byte, error) {
	d.calls++
	if d.calls <= d.failures {
		return nil, errors.New("media conn refresh failed")
	}
	return []byte("jpeg"), nil
}

type memoryStore struct{ keys []string }

func (s *memoryStore) Put(_ context.Context, key, _ string, _ []byte) error {
	s.keys = append(s.keys, key)
	return nil
}

type recordingPublisher struct {
	failures  int
	calls     int
	published []mapper.InboundEvent
}

func (p *recordingPublisher) publish(_ string, inbound mapper.InboundEvent) error {
	p.calls++
	if p.calls <= p.failures {
		return errors.New("amqp channel closed")
	}
	p.published = append(p.published, inbound)
	return nil
}

func imageEvent() *events.Message {
	return &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:   types.NewJID("5511999999999", types.DefaultUserServer),
				Sender: types.NewJID("5511999999999", types.DefaultUserServer),
			},
			ID:        "3EB0783DAB88480483639B",
			Timestamp: time.Unix(1764511140, 0),
		},
		Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Mimetype: proto.String("image/jpeg"), Caption: proto.String("comprovante")}},
	}
}

func newRecovery(attempts int, dl *flakyDownloader, store *memoryStore, pub *recordingPublisher) mediaRecovery {
	return mediaRecovery{
		delays: make([]time.Duration, attempts),
		build: func(channelID string, evt *events.Message) (mapper.InboundEvent, error) {
			return mapper.BuildInbound(context.Background(), mapper.InboundDeps{
				Downloader: dl,
				Media:      store,
				ChannelID:  channelID,
				TenantID:   "tenant-1",
			}, evt)
		},
		publish: pub.publish,
		logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func TestMediaRecoveryPublishesTheEventWithTheKeyOnceTheMediaIsStored(t *testing.T) {
	dl, store, pub := &flakyDownloader{failures: 2}, &memoryStore{}, &recordingPublisher{}

	newRecovery(5, dl, store, pub).run("chan-a", imageEvent())

	if dl.calls != 3 {
		t.Fatalf("expected the download to stop once it worked, got %d calls", dl.calls)
	}
	if len(pub.published) != 1 {
		t.Fatalf("expected one republished event, got %d", len(pub.published))
	}
	got := pub.published[0]
	if got.ProviderMessageID != "3EB0783DAB88480483639B" || got.Type != "image" || got.Media == nil {
		t.Fatalf("unexpected republished event: %+v", got)
	}
	if got.Media.Key != "inbound-media/tenant-1/3EB0783DAB88480483639B" || got.Media.Caption != "comprovante" {
		t.Fatalf("the republished event must carry the stored key and caption, got %+v", got.Media)
	}
}

func TestMediaRecoveryRetriesWhenTheRepublishFails(t *testing.T) {
	dl, store, pub := &flakyDownloader{}, &memoryStore{}, &recordingPublisher{failures: 1}

	newRecovery(3, dl, store, pub).run("chan-a", imageEvent())

	if pub.calls != 2 || len(pub.published) != 1 || pub.published[0].Media.Key == "" {
		t.Fatalf("a failed republish must be tried again, got %d calls and %+v", pub.calls, pub.published)
	}
}

func TestMediaRecoveryNeverPublishesAnEventStillMissingTheMedia(t *testing.T) {
	dl, store, pub := &flakyDownloader{failures: 10}, &memoryStore{}, &recordingPublisher{}

	newRecovery(4, dl, store, pub).run("chan-a", imageEvent())

	if dl.calls != 4 {
		t.Fatalf("expected one download per scheduled attempt, got %d", dl.calls)
	}
	if pub.calls != 0 || len(store.keys) != 0 {
		t.Fatalf("nothing must be republished or stored while the media keeps failing, got %d publishes and %v", pub.calls, store.keys)
	}
}
