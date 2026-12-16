package gateway

import (
	"errors"
	"fmt"
	"testing"

	"go.mau.fi/whatsmeow"

	"github.com/w3nder/whatsmeow-gateway/internal/mapper"
	"github.com/w3nder/whatsmeow-gateway/internal/session"
)

func TestSendFailureCodeClassifiesByTypedError(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"no session", session.ErrNoSession, "session_missing"},
		{"no session with channel", fmt.Errorf("%w: channel-1", session.ErrNoSession), "session_missing"},
		{"not paired wrapped by ensure connected", fmt.Errorf("gateway: ensure connected c: %w", fmt.Errorf("gateway: channel c is not paired: %w", fmt.Errorf("%w: c", session.ErrNoSession))), "session_missing"},
		{"socket down", session.ErrSocketDown, "session_down"},
		{"socket down with wait", fmt.Errorf("%w after 10s, auto-reconnect still running", session.ErrSocketDown), "session_down"},
		{"socket down wrapped", fmt.Errorf("gateway: ensure connected c: %w", fmt.Errorf("%w after 10s", session.ErrSocketDown)), "session_down"},
		{"recipient not on whatsapp", whatsmeow.ErrRecipientNotOnWhatsApp, "recipient_not_on_whatsapp"},
		{"server without lid", fmt.Errorf("%w: no LID found for 5511900000000@s.whatsapp.net from server", whatsmeow.ErrRecipientNotOnWhatsApp), "recipient_not_on_whatsapp"},
		{"recipient not on whatsapp wrapped by send", fmt.Errorf("gateway: send m: %w", fmt.Errorf("%w: no LID found", whatsmeow.ErrRecipientNotOnWhatsApp)), "recipient_not_on_whatsapp"},
		{"text that only mentions the recipient", errors.New("recipient is not on WhatsApp"), "gateway_send_error"},
		{"whatsapp rejected", errors.New("boom: whatsapp rejected the message"), "gateway_send_error"},
		{"text that only mentions the session", errors.New("session: channel has no live session"), "gateway_send_error"},
		{"text that only mentions the socket", errors.New("session: socket still down after 10s"), "gateway_send_error"},
		{"wrapped generic", fmt.Errorf("gateway: send m: %w", errors.New("timeout")), "gateway_send_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sendFailureCode(tc.err, "text"); got != tc.want {
				t.Fatalf("sendFailureCode(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}

func TestSessionErrorTextsStayUnchangedForTheBackendFallback(t *testing.T) {
	if got, want := fmt.Errorf("%w: c", session.ErrNoSession).Error(), "session: channel has no live session: c"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if got, want := fmt.Errorf("%w after %s, auto-reconnect still running", session.ErrSocketDown, "10s").Error(), "session: socket still down after 10s, auto-reconnect still running"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestSendFailureCodeInteractiveRejected(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		want    string
		cmdType string
	}{
		{"list id repeated", fmt.Errorf("gateway: build outbound m: %w", fmt.Errorf("%w: list row ids must be unique", mapper.ErrInteractiveInvalid)), "interactive_rejected", "list"},
		{"buttons over limit", fmt.Errorf("gateway: build outbound m: %w", fmt.Errorf("%w: buttons cannot exceed 3", mapper.ErrInteractiveInvalid)), "interactive_rejected", "buttons"},
		{"server 479 on list", fmt.Errorf("gateway: send m: %w", fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, 479)), "interactive_rejected", "list"},
		{"server 479 on buttons", fmt.Errorf("gateway: send m: %w", fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, 479)), "interactive_rejected", "buttons"},
		{"server 503 on list stays generic", fmt.Errorf("gateway: send m: %w", fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, 503)), "gateway_send_error", "list"},
		{"server error on text stays generic", fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, 479), "gateway_send_error", "text"},
		{"timeout on list stays generic", fmt.Errorf("gateway: send m: %w", errors.New("timeout")), "gateway_send_error", "list"},
		{"479 text without typed error on list", errors.New("server returned error 479"), "gateway_send_error", "list"},
		{"socket down on list keeps session code", fmt.Errorf("%w after 10s", session.ErrSocketDown), "session_down", "list"},
		{"no session on list keeps session code", session.ErrNoSession, "session_missing", "list"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sendFailureCode(tc.err, tc.cmdType); got != tc.want {
				t.Fatalf("sendFailureCode(%v, %q) = %q, want %q", tc.err, tc.cmdType, got, tc.want)
			}
		})
	}
}
