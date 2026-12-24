package test

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	rabbitmq "github.com/rabbitmq/amqp091-go"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"

	gatewayamqp "github.com/w3nder/whatsmeow-gateway/internal/amqp"
	"github.com/w3nder/whatsmeow-gateway/internal/dedupe"
	"github.com/w3nder/whatsmeow-gateway/internal/mapper"
)

func TestGatewaySendHandlerForwardsInteractiveNodesToWAClient(t *testing.T) {
	const messageID = "msg-interactive-buttons-1"
	expectedProviderID := dedupe.DeterministicProviderID(messageID)

	fake := newFakeWAClient()
	fake.sendResp = whatsmeow.SendResponse{ID: expectedProviderID, Timestamp: time.Now().Truncate(time.Second)}

	probeCh, deliveries, _, cancel, runErrCh := setupStatusRoundtripGateway(t, fake, "channel-interactive-buttons-1")

	sendCmd := gatewayamqp.GatewaySendCommand{
		TenantID:  "tenant-interactive-buttons-1",
		ChannelID: "channel-interactive-buttons-1",
		MessageID: messageID,
		To:        "15551234567@s.whatsapp.net",
		Type:      "buttons",
		Interactive: &gatewayamqp.InteractivePayload{
			Body:    "escolha uma opcao",
			Buttons: []gatewayamqp.InteractiveButton{{Text: "sim"}},
		},
	}
	sendBody, err := json.Marshal(sendCmd)
	if err != nil {
		t.Fatalf("failed to marshal send command: %v", err)
	}

	publishCtx, publishCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer publishCancel()
	if err := probeCh.PublishWithContext(publishCtx, gatewayamqp.GatewaySendExchange, "0", false, false, rabbitmq.Publishing{
		ContentType: "application/json",
		Body:        sendBody,
	}); err != nil {
		t.Fatalf("failed to publish send command: %v", err)
	}

	delivery := waitForDelivery(t, deliveries, gatewayamqp.StatusRoutingKey, 10*time.Second)
	var evt mapper.StatusEvent
	if err := json.Unmarshal(delivery.Body, &evt); err != nil {
		t.Fatalf("failed to unmarshal whatsapp.status.v1 event: %v", err)
	}
	if evt.Status != "sent" {
		t.Fatalf("expected status=sent, got %+v", evt)
	}
	if evt.ProviderMessageID != expectedProviderID {
		t.Fatalf("expected providerMessageId=%s, got %+v", expectedProviderID, evt)
	}

	if fake.sendCallCount() != 1 {
		t.Fatalf("expected WAClient.SendMessage called exactly once, got %d", fake.sendCallCount())
	}
	if len(fake.lastNodes) == 0 {
		t.Fatal("expected the buttons send to carry its binary nodes through to WAClient.SendMessage, got none")
	}
	if fake.lastNodes[0].Tag != "biz" {
		t.Fatalf("expected the outer node tag to be biz, got %q", fake.lastNodes[0].Tag)
	}

	shutdownStatusRoundtripGateway(t, cancel, runErrCh)
}

func TestGatewaySendHandlerMentionsTheWholeGroup(t *testing.T) {
	const channelID = "channel-mention-all"
	group := types.NewJID("120363000000000001", types.GroupServer)
	info := &types.GroupInfo{JID: group}
	info.Participants = []types.GroupParticipant{{JID: types.NewJID("77", types.HiddenUserServer)}, {JID: types.NewJID("88", types.HiddenUserServer)}}
	fake := newFakeWAClient()
	fake.groups = map[string]*types.GroupInfo{group.String(): info}
	fake.sendResp = whatsmeow.SendResponse{ID: "sent", Timestamp: time.Now()}

	probeCh, deliveries, _, cancel, runErrCh := setupStatusRoundtripGateway(t, fake, channelID)
	defer shutdownStatusRoundtripGateway(t, cancel, runErrCh)

	send := func(messageID, to string) mapper.StatusEvent {
		body, _ := json.Marshal(gatewayamqp.GatewaySendCommand{TenantID: "t", ChannelID: channelID, MessageID: messageID, To: to, Type: "text", Text: "Aviso", MentionAll: true})
		ctx, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		if err := probeCh.PublishWithContext(ctx, gatewayamqp.GatewaySendExchange, "0", false, false, rabbitmq.Publishing{ContentType: "application/json", Body: body}); err != nil {
			t.Fatalf("publish: %v", err)
		}
		var evt mapper.StatusEvent
		if err := json.Unmarshal(waitForDelivery(t, deliveries, gatewayamqp.StatusRoutingKey, 10*time.Second).Body, &evt); err != nil {
			t.Fatalf("status: %v", err)
		}
		return evt
	}

	if evt := send("mention-all-1", group.String()); evt.Status != "sent" {
		t.Fatalf("status %+v", evt)
	}
	fake.mu.Lock()
	mentioned := fake.lastMsg.GetExtendedTextMessage().GetContextInfo().GetMentionedJID()
	fake.mu.Unlock()
	if !slices.Equal(mentioned, []string{"77@lid", "88@lid"}) {
		t.Fatalf("mentioned %v", mentioned)
	}

	if evt := send("mention-all-2", "120363000000000099@g.us"); evt.Status != "failed" {
		t.Fatalf("an unknown group must fail, never go out without the mentions: %+v", evt)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.sendCalls != 1 {
		t.Fatalf("send calls %d, want 1", fake.sendCalls)
	}
}
