package session

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.mau.fi/libsignal/ecc"
	"go.mau.fi/libsignal/keys/identity"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/util/optional"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/keys"
	"google.golang.org/protobuf/proto"
)

// memoryStore guarda só o que a criptografia Signal usa; o resto herda do NoopStore.
type memoryStore struct {
	*store.NoopStore
	sessions map[string][]byte
}

func (m *memoryStore) GetSession(_ context.Context, addr string) ([]byte, error) {
	return m.sessions[addr], nil
}
func (m *memoryStore) HasSession(_ context.Context, addr string) (bool, error) {
	return m.sessions[addr] != nil, nil
}
func (m *memoryStore) GetManySessions(_ context.Context, addrs []string) (map[string][]byte, error) {
	out := make(map[string][]byte, len(addrs))
	for _, addr := range addrs {
		out[addr] = m.sessions[addr]
	}
	return out, nil
}
func (m *memoryStore) PutSession(_ context.Context, addr string, session []byte) error {
	m.sessions[addr] = session
	return nil
}
func (m *memoryStore) PutManySessions(_ context.Context, sessions map[string][]byte) error {
	for addr, session := range sessions {
		m.sessions[addr] = session
	}
	return nil
}
func (m *memoryStore) PutIdentity(context.Context, string, [32]byte) error { return nil }
func (m *memoryStore) IsTrustedIdentity(context.Context, string, [32]byte) (bool, error) {
	return true, nil
}
func (m *memoryStore) GetManyLIDsForPNs(context.Context, []types.JID) (map[types.JID]types.JID, error) {
	return nil, nil
}

// O whatsmeow não consulta o servidor pela lista de aparelhos de um bot, o que permite
// montar o stanza completo sem rede.
var testPeer = types.NewJID("123456", types.BotServer)

func newTestSender(t *testing.T) *interactiveSender {
	t.Helper()
	own := types.NewADJID("5511900000000", 0, 2)
	mem := &memoryStore{NoopStore: &store.NoopStore{}, sessions: map[string][]byte{}}
	device := &store.Device{
		ID: &own, LID: types.NewJID("999", types.HiddenUserServer),
		IdentityKey: keys.NewKeyPair(), RegistrationID: 1, Account: &waAdv.ADVSignedDeviceIdentity{},
		Identities: mem, Sessions: mem, LIDs: mem,
	}
	s := newInteractiveSender(whatsmeow.NewClient(device, nil))

	peerIdentity, preKey := keys.NewKeyPair(), keys.NewPreKey(1)
	signed := peerIdentity.CreateSignedPreKey(2)
	bundle := prekey.NewBundle(7, 0, optional.NewOptionalUint32(preKey.KeyID), signed.KeyID,
		ecc.NewDjbECPublicKey(*preKey.Pub), ecc.NewDjbECPublicKey(*signed.Pub), *signed.Signature,
		identity.NewKey(ecc.NewDjbECPublicKey(*peerIdentity.Pub)))
	if _, _, err := s.client.DangerousInternals().EncryptMessageForDevice(t.Context(), []byte("x"), testPeer, bundle, nil, nil); err != nil {
		t.Fatal(err)
	}
	return s
}

func hostedBiz() []waBinary.Node {
	return []waBinary.Node{{Tag: "biz", Attrs: waBinary.Attrs{"host_storage": "2"}}}
}

func childrenByTag(n *waBinary.Node, tag string) []waBinary.Node { return n.GetChildrenByTag(tag) }

func TestInteractiveStanzaCarriesOnlyOurBizAndTheRightMediaType(t *testing.T) {
	for _, tc := range []struct {
		name, stanzaType string
		mediaType        any
		msg              *waE2E.Message
	}{
		{"list", "media", "list", &waE2E.Message{ListMessage: &waE2E.ListMessage{Description: proto.String("oi")}}},
		{"buttons", "text", nil, &waE2E.Message{ButtonsMessage: &waE2E.ButtonsMessage{ContentText: proto.String("oi")}}},
		{"url buttons", "text", nil, &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestSender(t)
			phone := types.NewJID("5511999998888", types.DefaultUserServer)
			stanza, err := s.buildStanza(t.Context(), testPeer, phone, []types.JID{testPeer}, tc.msg, "MSG1", hostedBiz())
			if err != nil {
				t.Fatal(err)
			}
			if stanza.Attrs["type"] != tc.stanzaType || stanza.Attrs["id"] != "MSG1" || stanza.Attrs["peer_recipient_pn"] != phone {
				t.Fatalf("attrs = %+v", stanza.Attrs)
			}
			biz := childrenByTag(stanza, "biz")
			if len(biz) != 1 || biz[0].Attrs["host_storage"] != "2" {
				t.Fatalf("biz = %+v", biz)
			}
			enc := stanza.GetChildByTag("participants", "to", "enc")
			if enc.Tag != "enc" || enc.Attrs["mediatype"] != tc.mediaType {
				t.Fatalf("enc attrs = %+v, want mediatype %v", enc.Attrs, tc.mediaType)
			}
			if len(childrenByTag(stanza, "device-identity")) != 1 {
				t.Fatal("a primeira mensagem de uma sessão precisa levar device-identity")
			}
		})
	}
}

func TestInteractiveRetryRepeatsTheBizAndMediaType(t *testing.T) {
	s := newTestSender(t)
	at := time.Unix(1_700_000_000, 0)
	msg := &waE2E.Message{ListMessage: &waE2E.ListMessage{Description: proto.String("oi")}}
	stanza, err := s.buildRetryStanza(t.Context(), testPeer, "MSG1", 1, msg, sentInteractive{nodes: hostedBiz(), stanza: "media", mediaType: "list", at: at})
	if err != nil {
		t.Fatal(err)
	}
	if stanza.Attrs["to"] != testPeer || stanza.Attrs["id"] != "MSG1" || stanza.Attrs["type"] != "media" || stanza.Attrs["t"] != at.Unix() || stanza.Attrs["device_fanout"] != false {
		t.Fatalf("attrs = %+v", stanza.Attrs)
	}
	enc := stanza.GetChildByTag("enc")
	if enc.Attrs["mediatype"] != "list" || enc.Attrs["count"] != 1 {
		t.Fatalf("enc attrs = %+v", enc.Attrs)
	}
	if biz := childrenByTag(stanza, "biz"); len(biz) != 1 || biz[0].Attrs["host_storage"] != "2" {
		t.Fatalf("biz = %+v", biz)
	}
	if _, err := waBinary.Marshal(*stanza); err != nil {
		t.Fatalf("stanza não serializa: %v", err)
	}
}

func TestRetryCallbackTakesOverOnlyDirectInteractiveMessages(t *testing.T) {
	s := newTestSender(t)
	s.remember("LIST", sentInteractive{nodes: hostedBiz()})
	if s.client.PreRetryCallback == nil {
		t.Fatal("o callback de reenvio não foi instalado")
	}
	direct := types.MessageSource{Chat: testPeer, Sender: testPeer}
	group, own := direct, direct
	group.IsGroup, own.IsFromMe = true, true

	for _, tc := range []struct {
		name   string
		source types.MessageSource
		id     string
		want   bool
	}{
		{"texto comum", direct, "TEXT", true},
		{"grupo", group, "LIST", true},
		{"aparelho próprio", own, "LIST", true},
		{"lista em conversa individual", direct, "LIST", false},
	} {
		if got := s.client.PreRetryCallback(&events.Receipt{MessageSource: tc.source}, tc.id, 1, &waE2E.Message{}); got != tc.want {
			t.Errorf("%s: reenvio padrão = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestSendAckErrorKeepsTheFormatTheGatewayClassifies(t *testing.T) {
	_, err := parseSendAck(whatsmeow.SendResponse{}, &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"t": "1700000000", "error": "479"}})
	if !errors.Is(err, whatsmeow.ErrServerReturnedError) || err.Error() != fmt.Sprintf("%v 479", whatsmeow.ErrServerReturnedError) {
		t.Fatalf("err = %v", err)
	}
	resp, err := parseSendAck(whatsmeow.SendResponse{ID: "MSG1"}, &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"t": "1700000000"}})
	if err != nil || resp.ID != "MSG1" || resp.Timestamp.Unix() != 1_700_000_000 {
		t.Fatalf("resp = %+v, err = %v", resp, err)
	}
}

func TestSentInteractiveMemoryIsBounded(t *testing.T) {
	s := newTestSender(t)
	for i := range maxSentInteractive + 1 {
		s.remember(fmt.Sprint(i), sentInteractive{})
	}
	if _, ok := s.recall("0"); ok || len(s.sent) != maxSentInteractive {
		t.Fatalf("esperava descartar o mais antigo, há %d", len(s.sent))
	}
	if _, ok := s.recall(fmt.Sprint(maxSentInteractive)); !ok {
		t.Fatal("o mais recente sumiu")
	}
}
