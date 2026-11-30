package gateway

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"github.com/w3nder/whatsmeow-gateway/internal/session"
)

const mediaReuploadTimeout = time.Minute

type mediaRetryKey struct {
	channelID string
	messageID types.MessageID
}

type mediaRetries struct {
	mu      sync.Mutex
	waiting map[mediaRetryKey]chan *events.MediaRetry
}

func newMediaRetries() *mediaRetries {
	return &mediaRetries{waiting: make(map[mediaRetryKey]chan *events.MediaRetry)}
}

func (m *mediaRetries) deliver(channelID string, evt *events.MediaRetry) {
	m.mu.Lock()
	ch, ok := m.waiting[mediaRetryKey{channelID, evt.MessageID}]
	m.mu.Unlock()
	if ok {
		select {
		case ch <- evt:
		default:
		}
	}
}

func (m *mediaRetries) await(ctx context.Context, channelID string, messageID types.MessageID, request func() error) (*events.MediaRetry, error) {
	key := mediaRetryKey{channelID, messageID}
	ch := make(chan *events.MediaRetry, 1)
	m.mu.Lock()
	m.waiting[key] = ch
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.waiting, key)
		m.mu.Unlock()
	}()

	if err := request(); err != nil {
		return nil, err
	}
	select {
	case evt := <-ch:
		return evt, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type reuploadingDownloader struct {
	client    session.WAClient
	channelID string
	info      types.MessageInfo
	retries   *mediaRetries
}

func (d reuploadingDownloader) Download(ctx context.Context, msg whatsmeow.DownloadableMessage) ([]byte, error) {
	data, err := d.client.Download(ctx, msg)
	if !expiredOnCDN(err) {
		return data, err
	}
	path, err := d.reuploadedPath(ctx, msg.GetMediaKey())
	if err != nil {
		return nil, fmt.Errorf("gateway: ask the phone to upload the media again: %w", err)
	}
	return d.client.DownloadMediaWithPath(ctx, path, msg.GetFileEncSHA256(), msg.GetFileSHA256(), msg.GetMediaKey(), whatsmeow.GetMediaType(msg))
}

func (d reuploadingDownloader) reuploadedPath(ctx context.Context, mediaKey []byte) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, mediaReuploadTimeout)
	defer cancel()

	evt, err := d.retries.await(ctx, d.channelID, d.info.ID, func() error {
		return d.client.SendMediaRetryReceipt(ctx, &d.info, mediaKey)
	})
	if err != nil {
		return "", err
	}
	notif, err := whatsmeow.DecryptMediaRetryNotification(evt, mediaKey)
	if err != nil {
		return "", err
	}
	if notif.GetResult() != waMmsRetry.MediaRetryNotification_SUCCESS {
		return "", fmt.Errorf("the phone answered %s", notif.GetResult())
	}
	return notif.GetDirectPath(), nil
}

func expiredOnCDN(err error) bool {
	return errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith403) ||
		errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404) ||
		errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410)
}
