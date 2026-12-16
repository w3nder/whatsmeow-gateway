package mapper

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	waBinary "go.mau.fi/whatsmeow/binary"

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

	buttons := msg.GetInteractiveMessage().GetNativeFlowMessage().GetButtons()
	if len(buttons) != 2 {
		t.Fatalf("expected 2 buttons, got %d", len(buttons))
	}
	if !strings.Contains(buttons[0].GetButtonParamsJSON(), `"id":"Sim"`) {
		t.Fatalf("button 0 params = %q", buttons[0].GetButtonParamsJSON())
	}
	if !strings.Contains(buttons[1].GetButtonParamsJSON(), `"id":"Não"`) {
		t.Fatalf("button 1 params = %q", buttons[1].GetButtonParamsJSON())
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

	if msg.GetDocumentWithCaptionMessage() != nil || msg.GetListMessage() != nil {
		t.Fatal("o formato antigo (ListMessage em DocumentWithCaptionMessage) é recusado pelo WhatsApp com o erro 479")
	}
	im := msg.GetInteractiveMessage()
	if im == nil || im.GetBody().GetText() != "Escolha um horário" || im.GetFooter().GetText() != "Atendimento" {
		t.Fatalf("interactive = %+v", im)
	}
	buttons := im.GetNativeFlowMessage().GetButtons()
	if len(buttons) != 1 || buttons[0].GetName() != "single_select" {
		t.Fatalf("buttons = %+v", buttons)
	}
	var params struct {
		Title    string `json:"title"`
		Sections []struct {
			Title string `json:"title"`
			Rows  []struct {
				Title       string `json:"title"`
				Description string `json:"description"`
				ID          string `json:"id"`
			} `json:"rows"`
		} `json:"sections"`
	}
	if err := json.Unmarshal([]byte(buttons[0].GetButtonParamsJSON()), &params); err != nil {
		t.Fatal(err)
	}
	if params.Title != "Ver horários" {
		t.Fatalf("title = %q", params.Title)
	}
	if len(params.Sections) != 2 || params.Sections[0].Title != "Manhã" || params.Sections[1].Title != "Tarde" {
		t.Fatalf("sections = %+v", params.Sections)
	}
	rows := params.Sections[0].Rows
	if len(rows) != 2 || rows[0].Title != "09:00" || rows[0].ID != "m1" || rows[1].Description != "última vaga" {
		t.Fatalf("rows = %+v", rows)
	}

	if len(nodes) == 0 || nodes[0].Tag != "biz" {
		t.Fatalf("expected the biz node, got %+v", nodes)
	}
	bizContent, ok := nodes[0].Content.([]waBinary.Node)
	if !ok || len(bizContent) != 1 || bizContent[0].Tag != "interactive" {
		t.Fatalf("biz content = %+v", nodes[0].Content)
	}
	if bizContent[0].Attrs["type"] != "native_flow" {
		t.Fatalf("interactive attrs = %+v", bizContent[0].Attrs)
	}
	nf, ok := bizContent[0].Content.([]waBinary.Node)
	if !ok || len(nf) != 1 || nf[0].Tag != "native_flow" || nf[0].Attrs["name"] != "single_select" {
		t.Fatalf("native_flow node = %+v", bizContent[0].Content)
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
		if got := strings.Count(msg.GetInteractiveMessage().GetNativeFlowMessage().GetButtons()[0].GetButtonParamsJSON(), `"id":`); got != n {
			t.Fatalf("%d opções: %d ids no payload", n, got)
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
