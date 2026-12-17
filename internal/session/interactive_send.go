package session

import (
	"context"
	"fmt"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// Os mesmos valores internos do whatsmeow (request.go, retry.go e tctoken.go).
const (
	interactiveSendTimeout = 75 * time.Second
	maxSentInteractive     = 256
	privacyTokenBucket     = int64(7 * 24 * 60 * 60)
)

// interactiveSender monta e envia o stanza de lista/botões em conversa individual.
//
// Client.SendMessage não serve aqui: ele acrescenta um segundo <biz> ao reconhecer
// ListMessage/ButtonsMessage, e o reenvio dele descarta os nossos nós.
type interactiveSender struct {
	client *whatsmeow.Client

	// mu serializa todos os envios do canal. A trava do whatsmeow é privada, e dois envios
	// simultâneos para o mesmo contato corrompem a sessão Signal.
	mu sync.Mutex

	sentMu    sync.Mutex
	sent      map[types.MessageID]sentInteractive
	sentOrder []types.MessageID
}

// sentInteractive é o que um reenvio precisa repetir além do conteúdo da mensagem.
type sentInteractive struct {
	nodes     []waBinary.Node
	stanza    any
	mediaType string
	at        time.Time
}

func newInteractiveSender(client *whatsmeow.Client) *interactiveSender {
	s := &interactiveSender{client: client, sent: make(map[types.MessageID]sentInteractive)}
	client.PreRetryCallback = s.handleRetry
	return s
}

func isDirectChat(to types.JID) bool {
	return to.Server == types.DefaultUserServer || to.Server == types.HiddenUserServer
}

func (s *interactiveSender) send(ctx context.Context, to types.JID, msg *waE2E.Message, id types.MessageID, nodes []waBinary.Node) (whatsmeow.SendResponse, error) {
	resp := whatsmeow.SendResponse{ID: id}
	internals := s.client.DangerousInternals()
	if internals.GetOwnID().IsEmpty() {
		return resp, whatsmeow.ErrNotLoggedIn
	}
	if id == "" {
		id = s.client.GenerateMessageID()
		resp.ID = id
	}
	to, phone, err := s.resolveRecipient(ctx, to)
	if err != nil {
		return resp, err
	}
	ownLID := internals.GetOwnLID()
	resp.Chat, resp.Sender = to, ownLID

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := internals.AddRecentMessage(ctx, to, id, msg, nil); err != nil {
		return resp, err
	}
	stanza, err := s.buildStanza(ctx, to, phone, []types.JID{to, ownLID.ToNonAD()}, msg, id, nodes)
	if err != nil {
		return resp, err
	}
	s.appendPrivacyToken(ctx, to, stanza)
	s.remember(id, sentInteractive{nodes: nodes, stanza: stanza.Attrs["type"], mediaType: mediaTypeOf(msg), at: time.Now()})

	ack, err := s.sendAndWait(ctx, id, *stanza)
	if err != nil {
		return resp, err
	}
	s.renewPrivacyToken(ctx, to)
	return parseSendAck(resp, ack)
}

// resolveRecipient troca o telefone pelo LID, como o Client.SendMessage faz.
func (s *interactiveSender) resolveRecipient(ctx context.Context, to types.JID) (lid, phone types.JID, err error) {
	if to.Server == types.HiddenUserServer {
		phone, err = s.client.Store.LIDs.GetPNForLID(ctx, to)
		if err != nil {
			s.client.Log.Warnf("Failed to get peer recipient PN for %s: %v", to, err)
		}
		return to, phone, nil
	}
	lid, err = s.client.Store.LIDs.GetLIDForPN(ctx, to)
	if err != nil {
		return types.EmptyJID, types.EmptyJID, fmt.Errorf("session: get LID for %s: %w", to, err)
	}
	if lid.IsEmpty() {
		info, err := s.client.GetUserInfo(ctx, []types.JID{to})
		if err != nil {
			return types.EmptyJID, types.EmptyJID, fmt.Errorf("session: get user info for %s: %w", to, err)
		}
		if lid = info[to].LID; lid.IsEmpty() {
			return types.EmptyJID, types.EmptyJID, fmt.Errorf("%w: no LID found for %s from server", whatsmeow.ErrRecipientNotOnWhatsApp, to)
		}
	}
	return lid, to, nil
}

func (s *interactiveSender) buildStanza(ctx context.Context, to, phone types.JID, participants []types.JID, msg *waE2E.Message, id types.MessageID, nodes []waBinary.Node) (*waBinary.Node, error) {
	plaintext, err := proto.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("session: encode interactive message: %w", err)
	}
	ownDevicesPlaintext, err := proto.Marshal(&waE2E.Message{
		DeviceSentMessage:  &waE2E.DeviceSentMessage{DestinationJID: proto.String(to.String()), Message: msg},
		MessageContextInfo: msg.MessageContextInfo,
	})
	if err != nil {
		return nil, fmt.Errorf("session: encode interactive message for own devices: %w", err)
	}
	stanza, err := prepareStanza(s.client.DangerousInternals().PrepareMessageNode, ctx, to, id, msg, participants, plaintext, ownDevicesPlaintext)
	if err != nil {
		return nil, err
	}
	if !phone.IsEmpty() {
		stanza.Attrs["peer_recipient_pn"] = phone
	}
	stanza.Content = replaceBiz(stanza.GetChildren(), nodes)
	return stanza, nil
}

// prepareStanza chama PrepareMessageNode com o último parâmetro zerado: o tipo dele não é
// exportado, e só a inferência do genérico consegue nomeá-lo.
func prepareStanza[E any](
	prepare func(context.Context, types.JID, types.MessageID, *waE2E.Message, []types.JID, []byte, []byte, *whatsmeow.MessageDebugTimings, E) (*waBinary.Node, []types.JID, error),
	ctx context.Context, to types.JID, id types.MessageID, msg *waE2E.Message, participants []types.JID, plaintext, ownDevicesPlaintext []byte,
) (*waBinary.Node, error) {
	var extra E
	stanza, _, err := prepare(ctx, to, id, msg, participants, plaintext, ownDevicesPlaintext, &whatsmeow.MessageDebugTimings{}, extra)
	return stanza, err
}

func replaceBiz(children, nodes []waBinary.Node) []waBinary.Node {
	kept := slices.DeleteFunc(slices.Clone(children), func(n waBinary.Node) bool { return n.Tag == "biz" })
	return append(kept, nodes...)
}

func mediaTypeOf(msg *waE2E.Message) string {
	if msg.GetListMessage() != nil {
		return "list"
	}
	return ""
}

func (s *interactiveSender) appendPrivacyToken(ctx context.Context, to types.JID, stanza *waBinary.Node) {
	internals := s.client.DangerousInternals()
	token, err := internals.EnsureTCToken(ctx, to)
	if err != nil {
		s.client.Log.Warnf("Failed to get privacy token for %s: %v", to, err)
	}
	if len(token) > 0 {
		stanza.Content = append(stanza.GetChildren(), waBinary.Node{Tag: "tctoken", Content: token})
	} else if token = internals.GenerateCsToken(ctx, to); len(token) > 0 {
		stanza.Content = append(stanza.GetChildren(), waBinary.Node{Tag: "cstoken", Content: token})
	}
}

func (s *interactiveSender) renewPrivacyToken(ctx context.Context, to types.JID) {
	internals := s.client.DangerousInternals()
	owner := internals.ResolveTCTokenStorageLID(ctx, to)
	last, now := internals.GetTCTokenSenderTS(owner), time.Now()
	if last.IsZero() || now.Unix()/privacyTokenBucket > last.Unix()/privacyTokenBucket {
		go internals.IssuePrivacyTokenAndSave(owner, now)
	}
}

func (s *interactiveSender) sendAndWait(ctx context.Context, id types.MessageID, stanza waBinary.Node) (*waBinary.Node, error) {
	internals := s.client.DangerousInternals()
	waiter := internals.WaitResponse(id)
	data, err := internals.SendNodeAndGetData(ctx, stanza)
	if err != nil {
		internals.CancelResponse(id, waiter)
		return nil, fmt.Errorf("session: send interactive message: %w", err)
	}

	timeout := time.NewTimer(interactiveSendTimeout)
	defer timeout.Stop()
	select {
	case ack := <-waiter:
		if ack.Tag == "xmlstreamend" || ack.Tag == "stream:error" {
			return internals.RetryFrame(ctx, "message send", id, data, ack, 0)
		}
		return ack, nil
	case <-timeout.C:
		internals.CancelResponse(id, waiter)
		return nil, whatsmeow.ErrMessageTimedOut
	case <-ctx.Done():
		internals.CancelResponse(id, waiter)
		return nil, ctx.Err()
	}
}

func parseSendAck(resp whatsmeow.SendResponse, ack *waBinary.Node) (whatsmeow.SendResponse, error) {
	attrs := ack.AttrGetter()
	resp.Timestamp = attrs.UnixTime("t")
	if code := attrs.OptionalInt("error"); code != 0 {
		return resp, fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, code)
	}
	return resp, nil
}

func (s *interactiveSender) remember(id types.MessageID, sent sentInteractive) {
	s.sentMu.Lock()
	defer s.sentMu.Unlock()
	if _, known := s.sent[id]; !known {
		s.sentOrder = append(s.sentOrder, id)
	}
	s.sent[id] = sent
	if len(s.sentOrder) > maxSentInteractive {
		delete(s.sent, s.sentOrder[0])
		s.sentOrder = s.sentOrder[1:]
	}
}

func (s *interactiveSender) recall(id types.MessageID) (sentInteractive, bool) {
	s.sentMu.Lock()
	defer s.sentMu.Unlock()
	sent, ok := s.sent[id]
	return sent, ok
}

// handleRetry assume o reenvio de lista/botões, que o whatsmeow faria sem o nosso <biz>.
// Devolver true deixa o reenvio padrão seguir.
func (s *interactiveSender) handleRetry(receipt *events.Receipt, id types.MessageID, retryCount int, msg *waE2E.Message) bool {
	sent, ok := s.recall(id)
	if !ok || receipt.IsGroup || receipt.IsFromMe {
		return true
	}
	// Fora da goroutine do recibo: esperar a trava ali seguraria os demais eventos do canal.
	go func() {
		defer func() {
			if r := recover(); r != nil {
				s.client.Log.Errorf("Interactive retry panicked: %v\n%s", r, debug.Stack())
			}
		}()
		ctx, cancel := context.WithTimeout(s.client.BackgroundEventCtx, interactiveSendTimeout)
		defer cancel()
		if err := s.resend(ctx, receipt.Sender, id, retryCount, msg, sent); err != nil {
			s.client.Log.Errorf("Failed to resend interactive message %s to %s: %v", id, receipt.Sender, err)
		}
	}()
	return false
}

func (s *interactiveSender) resend(ctx context.Context, device types.JID, id types.MessageID, retryCount int, msg *waE2E.Message, sent sentInteractive) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	stanza, err := s.buildRetryStanza(ctx, device, id, retryCount, msg, sent)
	if err != nil {
		return err
	}
	return s.client.DangerousInternals().SendNode(ctx, *stanza)
}

func (s *interactiveSender) buildRetryStanza(ctx context.Context, device types.JID, id types.MessageID, retryCount int, msg *waE2E.Message, sent sentInteractive) (*waBinary.Node, error) {
	internals := s.client.DangerousInternals()
	plaintext, err := proto.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("session: encode interactive retry: %w", err)
	}

	identity := device
	if device.Server == types.DefaultUserServer {
		lid, err := s.client.Store.LIDs.GetLIDForPN(ctx, device)
		if err != nil {
			s.client.Log.Warnf("Failed to get LID for %s: %v", device, err)
		} else if !lid.IsEmpty() {
			internals.MigrateSessionStore(ctx, device, lid)
			identity = lid
		}
	}

	// O callback não recebe as chaves que vêm no recibo, então buscamos no servidor quando
	// não há sessão ou quando a sessão atual já falhou uma vez.
	hasSession, err := s.client.Store.ContainsSession(ctx, identity.SignalAddress())
	if err != nil {
		return nil, fmt.Errorf("session: check signal session: %w", err)
	}
	var bundle *prekey.Bundle
	if !hasSession || retryCount > 1 {
		bundle = internals.FetchPreKeysNoError(ctx, []types.JID{device})[device]
	}

	encAttrs := waBinary.Attrs{}
	if sent.mediaType != "" {
		encAttrs["mediatype"] = sent.mediaType
	}
	enc, includeIdentity, err := internals.EncryptMessageForDevice(ctx, plaintext, identity, bundle, encAttrs, nil)
	if err != nil {
		return nil, fmt.Errorf("session: encrypt interactive retry: %w", err)
	}
	enc.Attrs["count"] = retryCount

	content := []waBinary.Node{*enc}
	if includeIdentity {
		content = append(content, internals.MakeDeviceIdentityNode())
	}
	return &waBinary.Node{
		Tag: "message",
		Attrs: waBinary.Attrs{
			"to":            device,
			"type":          sent.stanza,
			"id":            id,
			"t":             sent.at.Unix(),
			"device_fanout": false,
		},
		Content: append(content, sent.nodes...),
	}, nil
}
