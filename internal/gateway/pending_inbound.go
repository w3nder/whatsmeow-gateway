package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/w3nder/whatsmeow-gateway/internal/mapper"
	"github.com/w3nder/whatsmeow-gateway/internal/registry"
)

const (
	pendingPollInterval    = 5 * time.Second
	pendingLease           = 15 * time.Minute
	pendingBatch           = 20
	pendingPublishRetryCap = time.Minute
	liveInboundGrace       = time.Minute
)

type pendingInboundStore interface {
	SavePendingInbound(ctx context.Context, p registry.PendingInbound, retryAt time.Time) error
	ClaimPendingInbound(ctx context.Context, channelIDs []string, lease time.Duration, limit int) ([]registry.PendingInbound, error)
	RetryPendingInbound(ctx context.Context, channelID, messageID string, delivered bool, retryAt time.Time) error
	DeletePendingInbound(ctx context.Context, channelID, messageID string) error
}

var errNotPublished = errors.New("gateway: inbound event not published")

var pendingMediaDelays = []time.Duration{
	5 * time.Second,
	30 * time.Second,
	2 * time.Minute,
	10 * time.Minute,
	30 * time.Minute,
	time.Hour,
	3 * time.Hour,
	6 * time.Hour,
}

func encodePending(channelID, tenantID string, evt *events.Message) (registry.PendingInbound, error) {
	info, err := json.Marshal(evt.Info)
	if err != nil {
		return registry.PendingInbound{}, fmt.Errorf("gateway: encode message info: %w", err)
	}
	message, err := proto.Marshal(evt.Message)
	if err != nil {
		return registry.PendingInbound{}, fmt.Errorf("gateway: encode message: %w", err)
	}
	return registry.PendingInbound{
		ChannelID: channelID,
		MessageID: evt.Info.ID,
		TenantID:  tenantID,
		Info:      info,
		Message:   message,
	}, nil
}

func decodePending(p registry.PendingInbound) (*events.Message, error) {
	evt := &events.Message{Message: &waE2E.Message{}}
	if err := json.Unmarshal(p.Info, &evt.Info); err != nil {
		return nil, fmt.Errorf("gateway: decode message info: %w", err)
	}
	if err := proto.Unmarshal(p.Message, evt.Message); err != nil {
		return nil, fmt.Errorf("gateway: decode message: %w", err)
	}
	return evt, nil
}

func nextPendingDelay(attempts int, err error) (time.Duration, bool) {
	if errors.Is(err, errNotPublished) {
		return min(pendingMediaDelays[min(attempts, len(pendingMediaDelays)-1)], pendingPublishRetryCap), true
	}
	if attempts >= len(pendingMediaDelays) {
		return 0, false
	}
	return pendingMediaDelays[attempts], true
}

type inboundRecovery struct {
	build   func(channelID string, evt *events.Message) (mapper.InboundEvent, error)
	publish func(channelID string, inbound mapper.InboundEvent) error
}

func (r inboundRecovery) attempt(channelID string, evt *events.Message, delivered bool) (bool, error) {
	inbound, err := r.build(channelID, evt)
	if errors.Is(err, mapper.ErrSkip) {
		return delivered, nil
	}
	if err != nil {
		return delivered, err
	}
	mediaErr := inbound.MediaFailure()
	if mediaErr != nil && delivered {
		return true, mediaErr
	}
	if err := r.publish(channelID, inbound); err != nil {
		return delivered, fmt.Errorf("%w: %w", errNotPublished, err)
	}
	return true, mediaErr
}

func (g *gateway) runPendingInbound(ctx context.Context) {
	ticker := time.NewTicker(pendingPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.drainPendingInbound(ctx)
		}
	}
}

func (g *gateway) drainPendingInbound(ctx context.Context) {
	channels := g.manager.Channels()
	if len(channels) == 0 {
		return
	}
	claimed, err := g.pending.ClaimPendingInbound(ctx, channels, pendingLease, pendingBatch)
	if err != nil {
		g.logger.Error("gateway: claim pending inbound", "error", err)
		return
	}
	var retries sync.WaitGroup
	for _, p := range claimed {
		retries.Go(func() { g.retryPendingInbound(p) })
	}
	retries.Wait()
}

func (g *gateway) retryPendingInbound(p registry.PendingInbound) {
	logger := g.logger.With("channel_id", p.ChannelID, "message_id", p.MessageID, "attempt", p.Attempts+1)
	if g.tenantFor(p.ChannelID) != p.TenantID {
		logger.Warn("gateway: pending inbound dropped, the channel belongs to another tenant now")
		g.finishPendingInbound(p)
		return
	}
	evt, err := decodePending(p)
	if err != nil {
		logger.Error("gateway: pending inbound dropped, it cannot be decoded", "error", err)
		g.finishPendingInbound(p)
		return
	}

	g.settlePendingInbound(p, evt, g.rebuildInbound)
}

func (g *gateway) settlePendingInbound(p registry.PendingInbound, evt *events.Message, build func(channelID string, evt *events.Message) (mapper.InboundEvent, error)) {
	logger := g.logger.With("channel_id", p.ChannelID, "message_id", p.MessageID, "attempt", p.Attempts+1)
	recovery := inboundRecovery{build: build, publish: g.publishInbound}
	delivered, err := recovery.attempt(p.ChannelID, evt, p.Delivered)
	if err == nil {
		g.finishPendingInbound(p)
		return
	}

	delay, ok := nextPendingDelay(p.Attempts, err)
	if !ok {
		logger.Error("gateway: inbound event given up after every retry", "delivered", delivered, "error", err)
		g.finishPendingInbound(p)
		return
	}
	logger.Warn("gateway: inbound event kept to retry", "delivered", delivered, "retry_in", delay, "error", err)
	if err := g.pending.RetryPendingInbound(g.workCtx, p.ChannelID, p.MessageID, delivered, time.Now().Add(delay)); err != nil {
		logger.Error("gateway: reschedule pending inbound", "error", err)
	}
}

func (g *gateway) finishPendingInbound(p registry.PendingInbound) {
	if err := g.pending.DeletePendingInbound(g.workCtx, p.ChannelID, p.MessageID); err != nil {
		g.logger.Error("gateway: delete pending inbound", "channel_id", p.ChannelID, "message_id", p.MessageID, "error", err)
	}
}

func (g *gateway) rebuildInbound(channelID string, evt *events.Message) (mapper.InboundEvent, error) {
	client, err := g.waClientFor(channelID)
	if err != nil {
		return mapper.InboundEvent{}, fmt.Errorf("gateway: resolve client for pending inbound: %w", err)
	}
	return g.buildInbound(channelID, evt, client, reuploadingDownloader{
		client:    client,
		channelID: channelID,
		info:      evt.Info,
		retries:   g.mediaRetries,
	})
}
