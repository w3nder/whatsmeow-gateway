package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/gcmutil"
	"go.mau.fi/whatsmeow/util/hkdfutil"
	"google.golang.org/protobuf/proto"

	"github.com/w3nder/whatsmeow-gateway/internal/session"
)

type reuploadClient struct {
	session.WAClient
	downloadErr error
	answer      func(info *types.MessageInfo, mediaKey []byte)
	receipts    int
	pathUsed    string
}

func (c *reuploadClient) Download(context.Context, whatsmeow.DownloadableMessage) ([]byte, error) {
	if c.downloadErr != nil {
		return nil, c.downloadErr
	}
	return []byte("cdn"), nil
}

func (c *reuploadClient) DownloadMediaWithPath(_ context.Context, directPath string, _, _, _ []byte, mediaType whatsmeow.MediaType) ([]byte, error) {
	if mediaType != whatsmeow.MediaImage {
		return nil, errors.New("wrong media type")
	}
	c.pathUsed = directPath
	return []byte("reuploaded"), nil
}

func (c *reuploadClient) SendMediaRetryReceipt(_ context.Context, info *types.MessageInfo, mediaKey []byte) error {
	c.receipts++
	if c.answer != nil {
		go c.answer(info, mediaKey)
	}
	return nil
}

func phoneAnswer(t *testing.T, retries *mediaRetries, result waMmsRetry.MediaRetryNotification_ResultType, path string) func(*types.MessageInfo, []byte) {
	return func(info *types.MessageInfo, mediaKey []byte) {
		plaintext, err := proto.Marshal(&waMmsRetry.MediaRetryNotification{
			StanzaID:   proto.String(info.ID),
			DirectPath: proto.String(path),
			Result:     result.Enum(),
		})
		if err != nil {
			t.Errorf("marshal notification: %v", err)
			return
		}
		iv := []byte("0123456789ab")
		key := hkdfutil.SHA256(mediaKey, nil, []byte("WhatsApp Media Retry Notification"), 32)
		ciphertext, err := gcmutil.Encrypt(key, iv, plaintext, []byte(info.ID))
		if err != nil {
			t.Errorf("encrypt notification: %v", err)
			return
		}
		retries.deliver("chan-a", &events.MediaRetry{MessageID: info.ID, Ciphertext: ciphertext, IV: iv, Timestamp: time.Now()})
	}
}

func newReuploader(client *reuploadClient, retries *mediaRetries) reuploadingDownloader {
	return reuploadingDownloader{client: client, channelID: "chan-a", info: imageEvent().Info, retries: retries}
}

func TestReuploadAsksThePhoneWhenTheCDNNoLongerHasTheMedia(t *testing.T) {
	retries := newMediaRetries()
	client := &reuploadClient{downloadErr: whatsmeow.ErrMediaDownloadFailedWith404}
	client.answer = phoneAnswer(t, retries, waMmsRetry.MediaRetryNotification_SUCCESS, "/v/t62.7118-24/new")

	data, err := newReuploader(client, retries).Download(context.Background(), imageEvent().Message.GetImageMessage())

	if err != nil || string(data) != "reuploaded" {
		t.Fatalf("expected the reuploaded media, got %q %v", data, err)
	}
	if client.receipts != 1 || client.pathUsed != "/v/t62.7118-24/new" {
		t.Fatalf("expected one retry receipt and the new path, got %d %q", client.receipts, client.pathUsed)
	}
}

func TestReuploadReportsAPhoneThatNoLongerHasTheMedia(t *testing.T) {
	retries := newMediaRetries()
	client := &reuploadClient{downloadErr: whatsmeow.ErrMediaDownloadFailedWith410}
	client.answer = phoneAnswer(t, retries, waMmsRetry.MediaRetryNotification_NOT_FOUND, "")

	if _, err := newReuploader(client, retries).Download(context.Background(), imageEvent().Message.GetImageMessage()); err == nil {
		t.Fatal("expected an error when the phone no longer has the media")
	}
	if client.pathUsed != "" {
		t.Fatalf("nothing must be downloaded without a new path, got %q", client.pathUsed)
	}
}

func TestReuploadIsNotAskedForOtherDownloadFailures(t *testing.T) {
	client := &reuploadClient{downloadErr: errors.New("websocket not connected")}

	if _, err := newReuploader(client, newMediaRetries()).Download(context.Background(), imageEvent().Message.GetImageMessage()); err == nil {
		t.Fatal("expected the download error")
	}
	if client.receipts != 0 {
		t.Fatalf("only media gone from the CDN asks the phone, got %d receipts", client.receipts)
	}
}

func TestReuploadGivesUpWhenThePhoneNeverAnswers(t *testing.T) {
	client := &reuploadClient{downloadErr: whatsmeow.ErrMediaDownloadFailedWith403}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	if _, err := newReuploader(client, newMediaRetries()).Download(ctx, imageEvent().Message.GetImageMessage()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the wait to end with the context, got %v", err)
	}
}

func TestMediaRetryForAnotherChannelIsIgnored(t *testing.T) {
	retries := newMediaRetries()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := retries.await(ctx, "chan-a", "3EB0", func() error {
		retries.deliver("chan-b", &events.MediaRetry{MessageID: "3EB0"})
		return nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a media retry from another channel must not answer, got %v", err)
	}
}
