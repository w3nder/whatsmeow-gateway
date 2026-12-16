package session

import (
	"testing"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"google.golang.org/protobuf/proto"
)

// O último parâmetro de GetMessageContent é de tipo não exportado; o genérico o infere.
func stanzaContent[E any](f func(waBinary.Node, *waE2E.Message, waBinary.Attrs, bool, E) []waBinary.Node, msg *waE2E.Message) []waBinary.Node {
	var extra E
	return f(waBinary.Node{Tag: "enc"}, msg, waBinary.Attrs{"type": "text"}, false, extra)
}

func TestWithoutAutomaticBizKeepsTheContentAndStopsWhatsmeowsOwnBizNode(t *testing.T) {
	internals := whatsmeow.NewClient(&store.Device{}, nil).DangerousInternals()

	for name, msg := range map[string]*waE2E.Message{
		"list": {
			ListMessage:        &waE2E.ListMessage{Description: proto.String("oi"), ListType: waE2E.ListMessage_SINGLE_SELECT.Enum()},
			MessageContextInfo: &waE2E.MessageContextInfo{MessageSecret: []byte("segredo")},
		},
		"buttons": {ButtonsMessage: &waE2E.ButtonsMessage{ContentText: proto.String("oi")}},
	} {
		t.Run(name, func(t *testing.T) {
			if got := countBiz(stanzaContent(internals.GetMessageContent, msg)); got != 1 {
				t.Fatalf("whatsmeow mudou: esperava 1 <biz> automático, veio %d; withoutAutomaticBiz ainda é necessário?", got)
			}

			opaque, err := withoutAutomaticBiz(msg)
			if err != nil {
				t.Fatal(err)
			}
			if got := countBiz(stanzaContent(internals.GetMessageContent, opaque)); got != 0 {
				t.Fatalf("whatsmeow ainda acrescenta %d <biz>", got)
			}

			raw, err := proto.Marshal(opaque)
			if err != nil {
				t.Fatal(err)
			}
			var received waE2E.Message
			if err := proto.Unmarshal(raw, &received); err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(&received, msg) {
				t.Fatalf("destinatário receberia %+v, want %+v", &received, msg)
			}
		})
	}
}

func TestWithoutAutomaticBizLeavesOtherMessagesAlone(t *testing.T) {
	msg := &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{}}
	got, err := withoutAutomaticBiz(msg)
	if err != nil || got != msg {
		t.Fatalf("got %+v, %v", got, err)
	}
}

func countBiz(nodes []waBinary.Node) int {
	n := 0
	for _, node := range nodes {
		if node.Tag == "biz" {
			n++
		}
	}
	return n
}
