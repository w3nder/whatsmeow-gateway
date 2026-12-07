package gateway

import (
	"context"
	"fmt"

	"github.com/w3nder/whatsmeow-gateway/internal/call"
	"github.com/w3nder/whatsmeow-gateway/internal/sipbridge"
)

type sipChannels struct {
	g *gateway
}

func (s sipChannels) Number(channelID string) (string, bool) {
	client, err := s.g.waClientFor(channelID)
	if err != nil {
		return "", false
	}
	jid := client.DeviceJID()
	if jid == nil || jid.User == "" {
		return "", false
	}
	return jid.User, true
}

func (s sipChannels) Lines() map[string]string {
	lines := make(map[string]string)
	for _, channelID := range s.g.manager.Channels() {
		settings := s.g.settings.For(channelID)
		if !settings.SIPTrunk || !settings.ReceiveCalls {
			continue
		}
		client, err := s.g.waClientFor(channelID)
		if err != nil || !client.IsConnected() || !client.IsLoggedIn() {
			continue
		}
		if number, ok := s.Number(channelID); ok {
			lines[number] = channelID
		}
	}
	return lines
}

func (s sipChannels) Dial(ctx context.Context, number, target string, bind func(*call.Tracked)) (*call.Tracked, error) {
	channelID, ok := s.channelFor(number)
	if !ok {
		return nil, sipbridge.ErrChannelUnavailable
	}
	if err := s.g.ensureChannelConnected(ctx, channelID); err != nil {
		return nil, fmt.Errorf("%w: %v", sipbridge.ErrChannelUnavailable, err)
	}
	client, err := s.g.waClientFor(channelID)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", sipbridge.ErrChannelUnavailable, err)
	}
	caller := client.Calls()
	if caller == nil {
		return nil, sipbridge.ErrChannelUnavailable
	}
	found, err := client.IsOnWhatsApp(ctx, []string{"+" + target})
	if err != nil {
		return nil, fmt.Errorf("%w: %v", sipbridge.ErrChannelUnavailable, err)
	}
	if len(found) == 0 || !found[0].IsIn {
		return nil, sipbridge.ErrNotOnWhatsApp
	}
	return s.g.calls.DialSIP(ctx, channelID, caller, found[0].JID.String(), bind)
}

func (s sipChannels) channelFor(number string) (string, bool) {
	for _, channelID := range s.g.manager.Channels() {
		if !s.g.settings.For(channelID).SIPTrunk {
			continue
		}
		if own, ok := s.Number(channelID); ok && own == number {
			return channelID, true
		}
	}
	return "", false
}

type sipCalls struct {
	calls *call.Manager
}

func (s sipCalls) AttachAudio(channelID, callID string) (sipbridge.AudioStream, func(), bool) {
	stream, detach, ok := s.calls.AttachStream(channelID, callID)
	if !ok {
		return nil, detach, false
	}
	return stream, detach, true
}

func (g *gateway) refreshSIP() {
	if g.sip != nil {
		g.sip.Refresh()
	}
}

func (g *gateway) startSIPBridge(ctx context.Context, cfg *sipbridge.Config) error {
	if cfg == nil {
		return nil
	}
	bridge, err := sipbridge.New(*cfg, sipCalls{calls: g.calls}, sipChannels{g: g}, g.logger)
	if err != nil {
		return err
	}
	g.calls.UseSIP(bridge)
	g.sip = bridge
	go func() {
		if err := bridge.Run(ctx); err != nil {
			g.logger.Error("gateway: SIP bridge stopped", "error", err)
		}
	}()
	return nil
}
