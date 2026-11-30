package gateway

import (
	"context"
	"errors"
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
	err       error
	published []mapper.InboundEvent
}

func (p *recordingPublisher) publish(_ string, inbound mapper.InboundEvent) error {
	if p.err != nil {
		return p.err
	}
	p.published = append(p.published, inbound)
	return nil
}

func imageEvent() *events.Message {
	return &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:     types.NewJID("120363025246125486", types.GroupServer),
				Sender:   types.NewJID("5511999999999", types.DefaultUserServer),
				IsGroup:  true,
				IsFromMe: false,
			},
			ID:        "3EB0783DAB88480483639B",
			PushName:  "Maria",
			Timestamp: time.Unix(1764511140, 0).UTC(),
		},
		Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{
			Mimetype:   proto.String("image/jpeg"),
			Caption:    proto.String("comprovante"),
			DirectPath: proto.String("/v/t62.7118-24/old"),
			MediaKey:   []byte("0123456789abcdef0123456789abcdef"),
		}},
	}
}

func newRecovery(dl *flakyDownloader, pub *recordingPublisher) inboundRecovery {
	return inboundRecovery{
		build: func(channelID string, evt *events.Message) (mapper.InboundEvent, error) {
			return mapper.BuildInbound(context.Background(), mapper.InboundDeps{
				Downloader: dl,
				Media:      &memoryStore{},
				ChannelID:  channelID,
				TenantID:   "tenant-1",
			}, evt)
		},
		publish: pub.publish,
	}
}

func TestRecoveryPublishesTheMessageWithoutMediaWhenItWasNeverDelivered(t *testing.T) {
	pub := &recordingPublisher{}

	delivered, err := newRecovery(&flakyDownloader{failures: 1}, pub).attempt("chan-a", imageEvent(), false)

	if !delivered || err == nil {
		t.Fatalf("the message must be delivered and the media still reported as missing, got delivered=%v err=%v", delivered, err)
	}
	if len(pub.published) != 1 || pub.published[0].Media == nil || pub.published[0].Media.Key != "" || pub.published[0].Media.Caption != "comprovante" {
		t.Fatalf("expected the message published without a key, got %+v", pub.published)
	}
}

func TestRecoveryDoesNotRepublishADeliveredMessageWhileTheMediaFails(t *testing.T) {
	pub := &recordingPublisher{}

	delivered, err := newRecovery(&flakyDownloader{failures: 1}, pub).attempt("chan-a", imageEvent(), true)

	if !delivered || err == nil || len(pub.published) != 0 {
		t.Fatalf("expected no publish and a media error, got delivered=%v err=%v published=%d", delivered, err, len(pub.published))
	}
}

func TestRecoveryPublishesTheKeyOnceTheMediaIsStored(t *testing.T) {
	pub := &recordingPublisher{}

	delivered, err := newRecovery(&flakyDownloader{}, pub).attempt("chan-a", imageEvent(), true)

	if !delivered || err != nil {
		t.Fatalf("expected the recovery to finish, got delivered=%v err=%v", delivered, err)
	}
	if len(pub.published) != 1 || pub.published[0].Media.Key != "inbound-media/tenant-1/3EB0783DAB88480483639B" {
		t.Fatalf("expected the event republished with the stored key, got %+v", pub.published)
	}
}

func TestRecoveryKeepsAMessageThatCouldNotBePublished(t *testing.T) {
	pub := &recordingPublisher{err: errors.New("broker refused the message")}

	delivered, err := newRecovery(&flakyDownloader{}, pub).attempt("chan-a", imageEvent(), false)

	if delivered || err == nil {
		t.Fatalf("a refused publish must stay undelivered, got delivered=%v err=%v", delivered, err)
	}
}

func TestRecoveryFinishesAMessageThatNoLongerProducesAnEvent(t *testing.T) {
	recovery := inboundRecovery{
		build: func(string, *events.Message) (mapper.InboundEvent, error) { return mapper.InboundEvent{}, mapper.ErrSkip },
	}

	if _, err := recovery.attempt("chan-a", imageEvent(), false); err != nil {
		t.Fatalf("a skipped message has nothing left to deliver, got %v", err)
	}
}

func TestNextPendingDelayGivesUpOnMediaOnlyAfterTheWholeSchedule(t *testing.T) {
	for attempts := 0; attempts < len(pendingMediaDelays)-1; attempts++ {
		delay, ok := nextPendingDelay(attempts, true)
		if !ok || delay != pendingMediaDelays[attempts+1] {
			t.Fatalf("attempt %d: expected %v, got %v ok=%v", attempts, pendingMediaDelays[attempts+1], delay, ok)
		}
	}
	if _, ok := nextPendingDelay(len(pendingMediaDelays)-1, true); ok {
		t.Fatal("the media retries must end after the last scheduled attempt")
	}
}

func TestNextPendingDelayNeverGivesUpOnAnUndeliveredMessage(t *testing.T) {
	for _, attempts := range []int{0, len(pendingMediaDelays), 1000} {
		delay, ok := nextPendingDelay(attempts, false)
		if !ok || delay > pendingPublishRetryCap {
			t.Fatalf("attempt %d: an undelivered message must be retried within %v, got %v ok=%v", attempts, pendingPublishRetryCap, delay, ok)
		}
	}
}

func TestPendingInboundSurvivesEncoding(t *testing.T) {
	evt := imageEvent()

	p, err := encodePending("chan-a", "tenant-1", evt, true)
	if err != nil {
		t.Fatalf("encodePending: %v", err)
	}
	if p.ChannelID != "chan-a" || p.TenantID != "tenant-1" || p.MessageID != evt.Info.ID || !p.Delivered {
		t.Fatalf("unexpected pending row: %+v", p)
	}
	got, err := decodePending(p)
	if err != nil {
		t.Fatalf("decodePending: %v", err)
	}
	if got.Info.ID != evt.Info.ID || got.Info.Chat != evt.Info.Chat || got.Info.Sender != evt.Info.Sender ||
		!got.Info.IsGroup || got.Info.PushName != "Maria" || !got.Info.Timestamp.Equal(evt.Info.Timestamp) {
		t.Fatalf("message info changed on the way: %+v", got.Info)
	}
	if !proto.Equal(got.Message, evt.Message) {
		t.Fatalf("message changed on the way: %v", got.Message)
	}
}
