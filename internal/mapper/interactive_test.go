package mapper

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"

	"github.com/w3nder/whatsmeow-gateway/internal/amqp"
)

func TestBuildButtonsMarksEachButtonWithItsNativeFlowName(t *testing.T) {
	msg, nodes, err := BuildButtons(InteractivePayload{
		Body:   "Como posso ajudar?",
		Footer: "Atendimento",
		Buttons: []InteractiveButton{
			{ID: "b1", Text: "Quero saber mais"},
			{Text: "Ver catálogo", URL: "https://exemplo.com/cat"},
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	im := msg.GetInteractiveMessage()
	if im.GetBody().GetText() != "Como posso ajudar?" {
		t.Fatalf("body = %q", im.GetBody().GetText())
	}
	if im.GetFooter().GetText() != "Atendimento" {
		t.Fatalf("footer = %q", im.GetFooter().GetText())
	}

	buttons := im.GetNativeFlowMessage().GetButtons()
	if len(buttons) != 2 {
		t.Fatalf("expected 2 buttons, got %d", len(buttons))
	}
	if buttons[0].GetName() != "quick_reply" {
		t.Fatalf("button 0 name = %q", buttons[0].GetName())
	}
	if buttons[1].GetName() != "cta_url" {
		t.Fatalf("button 1 name = %q", buttons[1].GetName())
	}
	if !strings.Contains(buttons[1].GetButtonParamsJSON(), "https://exemplo.com/cat") {
		t.Fatalf("cta_url params = %q", buttons[1].GetButtonParamsJSON())
	}

	if len(nodes) != 1 {
		t.Fatalf("expected exactly one top-level node, got %+v", nodes)
	}
	biz := nodes[0]
	if biz.Tag != "biz" {
		t.Fatalf("outer tag = %q", biz.Tag)
	}
	bizContent, ok := biz.Content.([]waBinary.Node)
	if !ok || len(bizContent) != 1 {
		t.Fatalf("biz content = %+v", biz.Content)
	}
	interactive := bizContent[0]
	if interactive.Tag != "interactive" {
		t.Fatalf("interactive tag = %q", interactive.Tag)
	}
	if interactive.Attrs["type"] != "native_flow" || interactive.Attrs["v"] != "1" {
		t.Fatalf("interactive attrs = %+v", interactive.Attrs)
	}
	interactiveContent, ok := interactive.Content.([]waBinary.Node)
	if !ok || len(interactiveContent) != 1 {
		t.Fatalf("interactive content = %+v", interactive.Content)
	}
	nativeFlow := interactiveContent[0]
	if nativeFlow.Tag != "native_flow" {
		t.Fatalf("native_flow tag = %q", nativeFlow.Tag)
	}
	if nativeFlow.Attrs["v"] != "9" || nativeFlow.Attrs["name"] != "mixed" {
		t.Fatalf("native_flow attrs = %+v", nativeFlow.Attrs)
	}
}

func TestBuildButtonsRefusesAnEmptyOrOversizedSet(t *testing.T) {
	if _, _, err := BuildButtons(InteractivePayload{Body: "oi"}, nil); err == nil {
		t.Fatal("expected an error with no buttons")
	}
	four := []InteractiveButton{{Text: "a"}, {Text: "b"}, {Text: "c"}, {Text: "d"}}
	if _, _, err := BuildButtons(InteractivePayload{Body: "oi", Buttons: four}, nil); err == nil {
		t.Fatalf("expected an error above %d buttons", maxButtons)
	}
}

func TestBuildButtonsRefusesABodylessMessage(t *testing.T) {
	if _, _, err := BuildButtons(InteractivePayload{Buttons: []InteractiveButton{{Text: "a"}}}, nil); err == nil {
		t.Fatal("expected an error with no body")
	}
}

func TestBuildButtonsFallsBackToTheDisplayTextWhenAButtonHasNoID(t *testing.T) {
	msg, _, err := BuildButtons(InteractivePayload{
		Body:    "Confirma?",
		Buttons: []InteractiveButton{{Text: "Sim"}, {Text: "Não"}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	buttons := msg.GetButtonsMessage().GetButtons()
	if len(buttons) != 2 || buttons[0].GetButtonID() != "Sim" || buttons[1].GetButtonID() != "Não" {
		t.Fatalf("buttons = %+v", buttons)
	}
}

func TestBuildListKeepsSectionsAndRowsInOrder(t *testing.T) {
	msg, nodes, err := BuildList(InteractivePayload{
		Body:       "Escolha um horário",
		Footer:     "Atendimento",
		ButtonText: "Ver horários",
		Sections: []amqp.InteractiveSection{
			{Title: "Manhã", Rows: []amqp.InteractiveRow{{ID: "m1", Title: "09:00"}, {ID: "m2", Title: "10:00", Description: "última vaga"}}},
			{Title: "Tarde", Rows: []amqp.InteractiveRow{{ID: "t1", Title: "14:00"}}},
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	list := msg.GetListMessage()
	if list == nil {
		t.Fatalf("a lista deve ir como ListMessage sem wrapper, got %+v", msg)
	}
	if list.GetDescription() != "Escolha um horário" || list.GetFooterText() != "Atendimento" || list.GetButtonText() != "Ver horários" {
		t.Fatalf("list = %+v", list)
	}
	if list.GetListType() != waE2E.ListMessage_SINGLE_SELECT {
		t.Fatalf("listType = %v", list.GetListType())
	}
	sections := list.GetSections()
	if len(sections) != 2 || sections[0].GetTitle() != "Manhã" || sections[1].GetTitle() != "Tarde" {
		t.Fatalf("sections = %+v", sections)
	}
	rows := sections[0].GetRows()
	if len(rows) != 2 || rows[0].GetTitle() != "09:00" || rows[0].GetRowID() != "m1" || rows[0].Description != nil || rows[1].GetDescription() != "última vaga" {
		t.Fatalf("rows = %+v", rows)
	}

	listNode := hostedBizChild(t, nodes)
	if listNode.Tag != "list" || listNode.Attrs["type"] != "product_list" || listNode.Attrs["v"] != "2" {
		t.Fatalf("list node = %+v", listNode)
	}
}

func hostedBizChild(t *testing.T, nodes []waBinary.Node) waBinary.Node {
	t.Helper()
	if len(nodes) != 1 || nodes[0].Tag != "biz" {
		t.Fatalf("expected a single biz node, got %+v", nodes)
	}
	attrs := nodes[0].Attrs
	if attrs["actual_actors"] != "2" || attrs["host_storage"] != "2" {
		t.Fatalf("biz attrs = %+v", attrs)
	}
	ts, _ := attrs["privacy_mode_ts"].(string)
	if sec, err := strconv.ParseInt(ts, 10, 64); err != nil || time.Since(time.Unix(sec, 0)).Abs() > time.Minute {
		t.Fatalf("privacy_mode_ts = %v", attrs["privacy_mode_ts"])
	}
	content, _ := nodes[0].Content.([]waBinary.Node)
	if len(content) != 2 || content[1].Tag != "quality_control" || content[1].Attrs["source_type"] != "third_party" {
		t.Fatalf("biz content = %+v", nodes[0].Content)
	}
	return content[0]
}

func TestBuildButtonsSendsReplyOnlyButtonsAsButtonsMessage(t *testing.T) {
	msg, nodes, err := BuildButtons(InteractivePayload{
		Body:    "Confirma?",
		Footer:  "Atendimento",
		Buttons: []InteractiveButton{{ID: "s", Text: "Sim"}, {Text: "Não"}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	bm := msg.GetButtonsMessage()
	if bm.GetContentText() != "Confirma?" || bm.GetFooterText() != "Atendimento" || bm.GetHeaderType() != waE2E.ButtonsMessage_EMPTY {
		t.Fatalf("buttons message = %+v", msg)
	}
	buttons := bm.GetButtons()
	if len(buttons) != 2 || buttons[0].GetButtonID() != "s" || buttons[0].GetButtonText().GetDisplayText() != "Sim" || buttons[0].GetType() != waE2E.ButtonsMessage_Button_RESPONSE {
		t.Fatalf("buttons = %+v", buttons)
	}

	interactive := hostedBizChild(t, nodes)
	flow, _ := interactive.Content.([]waBinary.Node)
	if interactive.Tag != "interactive" || len(flow) != 1 || flow[0].Attrs["v"] != "9" || flow[0].Attrs["name"] != "mixed" {
		t.Fatalf("interactive node = %+v", interactive)
	}
}

func TestBuildListWithFourToTenOptionsKeepsUniqueIDs(t *testing.T) {
	for _, n := range []int{4, 5, 10} {
		rows := make([]amqp.InteractiveRow, n)
		for i := range rows {
			rows[i] = amqp.InteractiveRow{ID: fmt.Sprintf("o%d", i), Title: fmt.Sprintf("Opção %d", i)}
		}
		msg, _, err := BuildList(InteractivePayload{
			Body: "Qual o mais forte?", ButtonText: "Ver opções",
			Sections: []amqp.InteractiveSection{{Rows: rows}},
		}, nil)
		if err != nil {
			t.Fatalf("%d opções: %v", n, err)
		}
		if got := len(msg.GetListMessage().GetSections()[0].GetRows()); got != n {
			t.Fatalf("%d opções: %d linhas na lista", n, got)
		}
	}
}

func TestBuildListRefusesRepeatedRowIDs(t *testing.T) {
	if _, _, err := BuildList(InteractivePayload{
		Body: "oi", ButtonText: "abrir",
		Sections: []amqp.InteractiveSection{{Rows: []amqp.InteractiveRow{{ID: "a", Title: "1"}, {ID: "a", Title: "2"}}}},
	}, nil); err == nil {
		t.Fatal("ids repetidos fazem o WhatsApp recusar a lista")
	}
}

func TestBuildListRefusesMoreRowsThanWhatsappAccepts(t *testing.T) {
	rows := make([]amqp.InteractiveRow, maxListRows+1)
	for i := range rows {
		rows[i] = amqp.InteractiveRow{Title: "linha"}
	}
	if _, _, err := BuildList(InteractivePayload{
		Body:       "oi",
		ButtonText: "abrir",
		Sections:   []amqp.InteractiveSection{{Rows: rows}},
	}, nil); err == nil {
		t.Fatalf("expected an error above %d rows", maxListRows)
	}
}

func TestBuildListCountsRowsAcrossAllSections(t *testing.T) {
	firstSectionRows := make([]amqp.InteractiveRow, maxListRows)
	for i := range firstSectionRows {
		firstSectionRows[i] = amqp.InteractiveRow{Title: "linha"}
	}
	if _, _, err := BuildList(InteractivePayload{
		Body:       "oi",
		ButtonText: "abrir",
		Sections: []amqp.InteractiveSection{
			{Title: "A", Rows: firstSectionRows},
			{Title: "B", Rows: []amqp.InteractiveRow{{Title: "extra"}}},
		},
	}, nil); err == nil {
		t.Fatalf("expected an error when the sum across sections exceeds %d rows, each section individually staying under the limit", maxListRows)
	}
}

func TestBuildListRefusesAnEmptyListOrAMissingButtonText(t *testing.T) {
	if _, _, err := BuildList(InteractivePayload{Body: "oi", ButtonText: "abrir"}, nil); err == nil {
		t.Fatal("expected an error with no sections")
	}
	if _, _, err := BuildList(InteractivePayload{
		Body:     "oi",
		Sections: []amqp.InteractiveSection{{Rows: []amqp.InteractiveRow{{Title: "a"}}}},
	}, nil); err == nil {
		t.Fatal("expected an error with no button text")
	}
}

func TestBuildListRefusesABodylessMessage(t *testing.T) {
	if _, _, err := BuildList(InteractivePayload{
		ButtonText: "abrir",
		Sections:   []amqp.InteractiveSection{{Rows: []amqp.InteractiveRow{{Title: "a"}}}},
	}, nil); err == nil {
		t.Fatal("expected an error with no body")
	}
}
