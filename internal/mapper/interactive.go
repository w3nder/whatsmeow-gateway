package mapper

import (
	"encoding/json"
	"errors"
	"fmt"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"

	"github.com/w3nder/whatsmeow-gateway/internal/amqp"
)

// ErrInteractiveInvalid marca payload de lista/botões que o WhatsApp não aceitaria
// (sem corpo, sem opção, opções demais, id repetido). O gateway o traduz em
// interactive_rejected, nunca pelo texto do erro.
var ErrInteractiveInvalid = errors.New("mapper: interactive payload invalid")

type InteractiveButton = amqp.InteractiveButton

type InteractivePayload = amqp.InteractivePayload

const (
	maxButtons        = 3
	maxButtonTitleLen = 20
	maxBodyLen        = 1024
	maxFooterLen      = 60
	maxListRows       = 10
	maxListTitleLen   = 24
	maxListDescLen    = 72
)

func BuildButtons(p InteractivePayload, ctxInfo *waE2E.ContextInfo) (*waE2E.Message, []waBinary.Node, error) {
	if p.Body == "" {
		return nil, nil, fmt.Errorf("%w: buttons message requires a body", ErrInteractiveInvalid)
	}
	if len(p.Buttons) == 0 {
		return nil, nil, fmt.Errorf("%w: buttons message requires at least one button", ErrInteractiveInvalid)
	}
	if len(p.Buttons) > maxButtons {
		return nil, nil, fmt.Errorf("%w: buttons cannot exceed %d, got %d", ErrInteractiveInvalid, maxButtons, len(p.Buttons))
	}

	nfButtons := make([]*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton, 0, len(p.Buttons))
	for _, button := range p.Buttons {
		name, paramsJSON, err := buildNativeFlowButtonParams(button)
		if err != nil {
			return nil, nil, fmt.Errorf("mapper: encode button params: %w", err)
		}
		nfButtons = append(nfButtons, &waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{
			Name:             proto.String(name),
			ButtonParamsJSON: proto.String(string(paramsJSON)),
		})
	}

	interactiveMessage := &waE2E.InteractiveMessage{
		Body: &waE2E.InteractiveMessage_Body{
			Text: proto.String(truncateRunes(p.Body, maxBodyLen)),
		},
		ContextInfo: ctxInfo,
		InteractiveMessage: &waE2E.InteractiveMessage_NativeFlowMessage_{
			NativeFlowMessage: &waE2E.InteractiveMessage_NativeFlowMessage{
				Buttons:           nfButtons,
				MessageParamsJSON: proto.String(""),
			},
		},
	}
	if p.Footer != "" {
		interactiveMessage.Footer = &waE2E.InteractiveMessage_Footer{
			Text: proto.String(truncateRunes(p.Footer, maxFooterLen)),
		}
	}

	message := &waE2E.Message{InteractiveMessage: interactiveMessage}

	nodes := []waBinary.Node{
		{
			Tag: "biz",
			Content: []waBinary.Node{
				{
					Tag:   "interactive",
					Attrs: waBinary.Attrs{"type": "native_flow", "v": "1"},
					Content: []waBinary.Node{
						{Tag: "native_flow", Attrs: waBinary.Attrs{"v": "9", "name": "mixed"}},
					},
				},
			},
		},
	}

	return message, nodes, nil
}

func BuildList(p InteractivePayload, ctxInfo *waE2E.ContextInfo) (*waE2E.Message, []waBinary.Node, error) {
	if p.Body == "" {
		return nil, nil, fmt.Errorf("%w: list message requires a body", ErrInteractiveInvalid)
	}
	if p.ButtonText == "" {
		return nil, nil, fmt.Errorf("%w: list message requires a button text", ErrInteractiveInvalid)
	}
	if len(p.Sections) == 0 {
		return nil, nil, fmt.Errorf("%w: list message requires at least one section", ErrInteractiveInvalid)
	}

	type listRow struct {
		Header      string `json:"header"`
		Title       string `json:"title"`
		Description string `json:"description"`
		ID          string `json:"id"`
	}
	type listSection struct {
		Title string    `json:"title"`
		Rows  []listRow `json:"rows"`
	}

	sections := make([]listSection, 0, len(p.Sections))
	totalRows := 0
	seenIDs := map[string]bool{}
	for _, section := range p.Sections {
		rows := make([]listRow, 0, len(section.Rows))
		for _, row := range section.Rows {
			totalRows++
			if totalRows > maxListRows {
				return nil, nil, fmt.Errorf("%w: list rows cannot exceed %d", ErrInteractiveInvalid, maxListRows)
			}

			rowID := row.ID
			if rowID == "" {
				rowID = row.Title
			}
			if seenIDs[rowID] {
				return nil, nil, fmt.Errorf("%w: list row ids must be unique, %q repeats", ErrInteractiveInvalid, rowID)
			}
			seenIDs[rowID] = true
			rows = append(rows, listRow{
				Title:       truncateRunes(row.Title, maxListTitleLen),
				Description: truncateRunes(row.Description, maxListDescLen),
				ID:          rowID,
			})
		}
		if len(rows) == 0 {
			continue
		}
		sections = append(sections, listSection{Title: truncateRunes(section.Title, maxListTitleLen), Rows: rows})
	}

	if len(sections) == 0 {
		return nil, nil, fmt.Errorf("%w: list message requires at least one row", ErrInteractiveInvalid)
	}

	// A lista viaja como InteractiveMessage/native_flow "single_select" (mesmo
	// envelope dos botões, que o WhatsApp aceita). O formato antigo
	// (ListMessage dentro de DocumentWithCaptionMessage + biz/list product_list)
	// era recusado pelo servidor com o erro 479.
	paramsJSON, err := json.Marshal(struct {
		Title    string        `json:"title"`
		Sections []listSection `json:"sections"`
	}{truncateRunes(p.ButtonText, maxButtonTitleLen), sections})
	if err != nil {
		return nil, nil, fmt.Errorf("mapper: encode list params: %w", err)
	}

	interactiveMessage := &waE2E.InteractiveMessage{
		Body: &waE2E.InteractiveMessage_Body{
			Text: proto.String(truncateRunes(p.Body, maxBodyLen)),
		},
		ContextInfo: ctxInfo,
		InteractiveMessage: &waE2E.InteractiveMessage_NativeFlowMessage_{
			NativeFlowMessage: &waE2E.InteractiveMessage_NativeFlowMessage{
				Buttons: []*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{{
					Name:             proto.String("single_select"),
					ButtonParamsJSON: proto.String(string(paramsJSON)),
				}},
				MessageParamsJSON: proto.String(""),
			},
		},
	}
	if p.Footer != "" {
		interactiveMessage.Footer = &waE2E.InteractiveMessage_Footer{
			Text: proto.String(truncateRunes(p.Footer, maxFooterLen)),
		}
	}

	nodes := []waBinary.Node{
		{
			Tag: "biz",
			Content: []waBinary.Node{
				{
					Tag:   "interactive",
					Attrs: waBinary.Attrs{"type": "native_flow", "v": "1"},
					Content: []waBinary.Node{
						{Tag: "native_flow", Attrs: waBinary.Attrs{"v": "2", "name": "single_select"}},
					},
				},
			},
		},
	}

	return &waE2E.Message{InteractiveMessage: interactiveMessage}, nodes, nil
}

func buildNativeFlowButtonParams(button InteractiveButton) (string, []byte, error) {
	displayText := truncateRunes(button.Text, maxButtonTitleLen)

	if button.URL != "" {
		paramsJSON, err := json.Marshal(struct {
			DisplayText string `json:"display_text"`
			URL         string `json:"url"`
			MerchantURL string `json:"merchant_url"`
		}{displayText, button.URL, button.URL})
		return "cta_url", paramsJSON, err
	}

	buttonID := button.ID
	if buttonID == "" {
		buttonID = button.Text
	}
	paramsJSON, err := json.Marshal(struct {
		DisplayText string `json:"display_text"`
		ID          string `json:"id"`
	}{displayText, buttonID})
	return "quick_reply", paramsJSON, err
}

func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}
