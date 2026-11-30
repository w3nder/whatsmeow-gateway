package registry

import (
	"context"
	"fmt"
	"time"
)

const createPendingInboundTableSQL = `CREATE TABLE IF NOT EXISTS gateway_pending_inbound (
	channel_id text NOT NULL,
	message_id text NOT NULL,
	tenant_id text NOT NULL,
	info bytea NOT NULL,
	message bytea NOT NULL,
	delivered boolean NOT NULL,
	attempts integer NOT NULL DEFAULT 0,
	next_attempt_at timestamptz NOT NULL,
	created_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (channel_id, message_id)
)`

type PendingInbound struct {
	ChannelID string
	MessageID string
	TenantID  string
	Info      []byte
	Message   []byte
	Delivered bool
	Attempts  int
}

func (s *Store) SavePendingInbound(ctx context.Context, p PendingInbound, retryAt time.Time) error {
	if _, err := s.pool.Exec(ctx,
		`INSERT INTO gateway_pending_inbound (channel_id, message_id, tenant_id, info, message, delivered, next_attempt_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)
		 ON CONFLICT (channel_id, message_id) DO UPDATE SET
		 tenant_id = EXCLUDED.tenant_id, info = EXCLUDED.info, message = EXCLUDED.message,
		 delivered = gateway_pending_inbound.delivered OR EXCLUDED.delivered`,
		p.ChannelID, p.MessageID, p.TenantID, p.Info, p.Message, p.Delivered, retryAt,
	); err != nil {
		return fmt.Errorf("registry: save pending inbound %s/%s: %w", p.ChannelID, p.MessageID, err)
	}
	return nil
}

func (s *Store) ClaimPendingInbound(ctx context.Context, channelIDs []string, lease time.Duration, limit int) ([]PendingInbound, error) {
	rows, err := s.pool.Query(ctx,
		`UPDATE gateway_pending_inbound p SET next_attempt_at = now() + make_interval(secs => $2)
		 FROM (
			SELECT channel_id, message_id FROM gateway_pending_inbound
			WHERE channel_id = ANY($1) AND next_attempt_at <= now()
			ORDER BY next_attempt_at
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		 ) due
		 WHERE p.channel_id = due.channel_id AND p.message_id = due.message_id
		 RETURNING p.channel_id, p.message_id, p.tenant_id, p.info, p.message, p.delivered, p.attempts`,
		channelIDs, lease.Seconds(), limit,
	)
	if err != nil {
		return nil, fmt.Errorf("registry: claim pending inbound: %w", err)
	}
	defer rows.Close()

	var claimed []PendingInbound
	for rows.Next() {
		var p PendingInbound
		if err := rows.Scan(&p.ChannelID, &p.MessageID, &p.TenantID, &p.Info, &p.Message, &p.Delivered, &p.Attempts); err != nil {
			return nil, fmt.Errorf("registry: scan pending inbound: %w", err)
		}
		claimed = append(claimed, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("registry: iterate pending inbound: %w", err)
	}
	return claimed, nil
}

func (s *Store) RetryPendingInbound(ctx context.Context, channelID, messageID string, delivered bool, retryAt time.Time) error {
	if _, err := s.pool.Exec(ctx,
		`UPDATE gateway_pending_inbound SET attempts = attempts + 1, delivered = $3, next_attempt_at = $4
		 WHERE channel_id = $1 AND message_id = $2`,
		channelID, messageID, delivered, retryAt,
	); err != nil {
		return fmt.Errorf("registry: retry pending inbound %s/%s: %w", channelID, messageID, err)
	}
	return nil
}

func (s *Store) DeletePendingInbound(ctx context.Context, channelID, messageID string) error {
	if _, err := s.pool.Exec(ctx,
		`DELETE FROM gateway_pending_inbound WHERE channel_id = $1 AND message_id = $2`,
		channelID, messageID,
	); err != nil {
		return fmt.Errorf("registry: delete pending inbound %s/%s: %w", channelID, messageID, err)
	}
	return nil
}
