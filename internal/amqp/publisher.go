package amqp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	rabbitmq "github.com/rabbitmq/amqp091-go"

	"github.com/w3nder/whatsmeow-gateway/internal/avatar"
)

type ChannelQREvent struct {
	TenantID    string `json:"tenantId"`
	UserID      string `json:"userId"`
	ChannelID   string `json:"channelId"`
	QR          string `json:"qr,omitempty"`
	PairingCode string `json:"pairingCode,omitempty"`
}

type ChannelStatusEvent struct {
	TenantID       string          `json:"tenantId"`
	UserID         string          `json:"userId,omitempty"`
	ChannelID      string          `json:"channelId"`
	Status         string          `json:"status"`
	Reason         string          `json:"reason,omitempty"`
	PhoneNumber    string          `json:"phoneNumber,omitempty"`
	LID            string          `json:"lid,omitempty"`
	DisplayName    string          `json:"displayName,omitempty"`
	ProfilePicture *avatar.Picture `json:"profilePicture,omitempty"`
}

const confirmAttempts = 5

var confirmBackoff = 200 * time.Millisecond

type confirmedChannel interface {
	PublishConfirmed(ctx context.Context, routingKey string, msg rabbitmq.Publishing) error
	IsClosed() bool
	Close() error
}

type rabbitConfirmed struct {
	*rabbitmq.Channel
}

func (c rabbitConfirmed) PublishConfirmed(ctx context.Context, routingKey string, msg rabbitmq.Publishing) error {
	confirm, err := c.PublishWithDeferredConfirmWithContext(ctx, EventsExchange, routingKey, false, false, msg)
	if err != nil {
		return err
	}
	acked, err := confirm.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("wait confirm: %w", err)
	}
	if !acked {
		return errors.New("broker refused the message")
	}
	return nil
}

type Publisher struct {
	channel *rabbitmq.Channel

	mu        sync.Mutex
	confirmed confirmedChannel
	open      func() (confirmedChannel, error)
}

func NewPublisher(conn *rabbitmq.Connection) (*Publisher, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("amqp: open publisher channel: %w", err)
	}
	if err := assertEventsExchange(ch); err != nil {
		_ = ch.Close()
		return nil, err
	}
	open := func() (confirmedChannel, error) { return openConfirmed(conn) }
	confirmed, err := open()
	if err != nil {
		_ = ch.Close()
		return nil, err
	}
	return &Publisher{channel: ch, confirmed: confirmed, open: open}, nil
}

func openConfirmed(conn *rabbitmq.Connection) (confirmedChannel, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("amqp: open confirmed publisher channel: %w", err)
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("amqp: enable confirms on the publisher: %w", err)
	}
	return rabbitConfirmed{ch}, nil
}

func (p *Publisher) PublishInbound(ctx context.Context, evt any) error {
	return p.publishConfirmed(ctx, InboundRoutingKey, evt)
}

func (p *Publisher) PublishStatus(ctx context.Context, evt any) error {
	return p.publish(ctx, StatusRoutingKey, evt)
}

func (p *Publisher) PublishGroupInbound(ctx context.Context, evt any) error {
	return p.publishConfirmed(ctx, GroupInboundRoutingKey, evt)
}

func (p *Publisher) PublishGroupStatus(ctx context.Context, evt any) error {
	return p.publish(ctx, GroupStatusRoutingKey, evt)
}

func (p *Publisher) PublishCall(ctx context.Context, evt any) error {
	return p.publish(ctx, CallRoutingKey, evt)
}

func (p *Publisher) PublishChannelQR(ctx context.Context, evt ChannelQREvent) error {
	return p.publish(ctx, ChannelQRRoutingKey, evt)
}

func (p *Publisher) PublishChannelStatus(ctx context.Context, evt ChannelStatusEvent) error {
	return p.publish(ctx, ChannelStatusRoutingKey, evt)
}

func (p *Publisher) PublishGroupAction(ctx context.Context, evt GroupActionEvent) error {
	return p.publish(ctx, GroupActionRoutingKey, evt)
}

func (p *Publisher) PublishGroupParticipants(ctx context.Context, evt GroupParticipantsEvent) error {
	if evt.Participants == nil {
		evt.Participants = []GroupParticipant{}
	}
	return p.publish(ctx, GroupParticipantsRoutingKey, evt)
}

func (p *Publisher) PublishHistoryBatch(ctx context.Context, batch HistoryBatch) error {
	batch.Kind = HistoryBatchKind
	batch.Source = HistorySourceGateway
	return p.publishConfirmed(ctx, HistoryRoutingKey, batch)
}

func (p *Publisher) PublishHistoryDone(ctx context.Context, done HistoryDone) error {
	done.Kind = HistoryDoneKind
	done.Source = HistorySourceGateway
	return p.publishConfirmed(ctx, HistoryRoutingKey, done)
}

func (p *Publisher) publishConfirmed(ctx context.Context, routingKey string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("amqp: marshal %s payload: %w", routingKey, err)
	}
	msg := rabbitmq.Publishing{
		ContentType:  "application/json",
		DeliveryMode: rabbitmq.Persistent,
		Body:         body,
	}

	var lastErr error
	for attempt := range confirmAttempts {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return fmt.Errorf("amqp: publish %s: %w", routingKey, errors.Join(lastErr, ctx.Err()))
			case <-time.After(confirmBackoff << (attempt - 1)):
			}
		}
		ch, err := p.confirmedChannel()
		if err == nil {
			err = ch.PublishConfirmed(ctx, routingKey, msg)
		}
		if err == nil {
			return nil
		}
		lastErr = err
	}
	return fmt.Errorf("amqp: publish %s after %d attempts: %w", routingKey, confirmAttempts, lastErr)
}

func (p *Publisher) confirmedChannel() (confirmedChannel, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.confirmed.IsClosed() {
		return p.confirmed, nil
	}
	ch, err := p.open()
	if err != nil {
		return nil, err
	}
	p.confirmed = ch
	return ch, nil
}

func (p *Publisher) publish(ctx context.Context, routingKey string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("amqp: marshal %s payload: %w", routingKey, err)
	}
	err = p.channel.PublishWithContext(ctx, EventsExchange, routingKey, false, false, rabbitmq.Publishing{
		ContentType:  "application/json",
		DeliveryMode: rabbitmq.Persistent,
		Body:         body,
	})
	if err != nil {
		return fmt.Errorf("amqp: publish %s: %w", routingKey, err)
	}
	return nil
}

func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return errors.Join(p.confirmed.Close(), p.channel.Close())
}
