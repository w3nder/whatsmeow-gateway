package gateway

import (
	"log/slog"
	"time"

	"go.mau.fi/whatsmeow/types/events"

	"github.com/w3nder/whatsmeow-gateway/internal/mapper"
)

var inboundMediaRetryDelays = []time.Duration{
	5 * time.Second,
	30 * time.Second,
	2 * time.Minute,
	10 * time.Minute,
	30 * time.Minute,
	time.Hour,
}

type mediaRecovery struct {
	delays  []time.Duration
	build   func(channelID string, evt *events.Message) (mapper.InboundEvent, error)
	publish func(channelID string, inbound mapper.InboundEvent) error
	logger  *slog.Logger
}

func (r mediaRecovery) run(channelID string, evt *events.Message) {
	for attempt, delay := range r.delays {
		time.Sleep(delay)
		err := r.attempt(channelID, evt)
		if err == nil {
			r.logger.Info("gateway: inbound media recovered", "channel_id", channelID, "message_id", evt.Info.ID, "attempt", attempt+1)
			return
		}
		r.logger.Warn("gateway: inbound media retry failed", "channel_id", channelID, "message_id", evt.Info.ID, "attempt", attempt+1, "error", err)
	}
	r.logger.Error("gateway: inbound media lost after every retry", "channel_id", channelID, "message_id", evt.Info.ID, "attempts", len(r.delays))
}

func (r mediaRecovery) attempt(channelID string, evt *events.Message) error {
	inbound, err := r.build(channelID, evt)
	if err != nil {
		return err
	}
	if err := inbound.MediaFailure(); err != nil {
		return err
	}
	return r.publish(channelID, inbound)
}
