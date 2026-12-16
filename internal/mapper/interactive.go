package mapper

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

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

	if !hasURLButton(p.Buttons) {
		return buildReplyButtons(p, ctxInfo)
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
				MessageVersion:    proto.Int32(1),
			},
		},
	}
	if p.Footer != "" {
		interactiveMessage.Footer = &waE2E.InteractiveMessage_Footer{
			Text: proto.String(truncateRunes(p.Footer, maxFooterLen)),
		}
	}

	message := &waE2E.Message{InteractiveMessage: interactiveMessage}

	nodes := []waBinary.Node{{Tag: "biz", Content: []waBinary.Node{mixedNativeFlowNode()}}}

	return message, nodes, nil
}

// buildReplyButtons usa ButtonsMessage, o formato que os apps de celular exibem
// quando o <biz> é de empresa hospedada (Baileys #3102).
func buildReplyButtons(p InteractivePayload, ctxInfo *waE2E.ContextInfo) (*waE2E.Message, []waBinary.Node, error) {
	buttons := make([]*waE2E.ButtonsMessage_Button, 0, len(p.Buttons))
	for _, button := range p.Buttons {
		buttonID := button.ID
		if buttonID == "" {
			buttonID = button.Text
		}
		buttons = append(buttons, &waE2E.ButtonsMessage_Button{
			ButtonID:   proto.String(buttonID),
			ButtonText: &waE2E.ButtonsMessage_Button_ButtonText{DisplayText: proto.String(truncateRunes(button.Text, maxButtonTitleLen))},
			Type:       waE2E.ButtonsMessage_Button_RESPONSE.Enum(),
		})
	}

	buttonsMessage := &waE2E.ButtonsMessage{
		ContentText: proto.String(truncateRunes(p.Body, maxBodyLen)),
		ContextInfo: ctxInfo,
		Buttons:     buttons,
		HeaderType:  waE2E.ButtonsMessage_EMPTY.Enum(),
	}
	if p.Footer != "" {
		buttonsMessage.FooterText = proto.String(truncateRunes(p.Footer, maxFooterLen))
	}

	return &waE2E.Message{ButtonsMessage: buttonsMessage}, hostedBizNodes(mixedNativeFlowNode()), nil
}

func hasURLButton(buttons []InteractiveButton) bool {
	for _, button := range buttons {
		if button.URL != "" {
			return true
		}
	}
	return false
}

func mixedNativeFlowNode() waBinary.Node {
	return waBinary.Node{
		Tag:     "interactive",
		Attrs:   waBinary.Attrs{"type": "native_flow", "v": "1"},
		Content: []waBinary.Node{{Tag: "native_flow", Attrs: waBinary.Attrs{"v": "9", "name": "mixed"}}},
	}
}

// hostedBizNodes marca o envio como de empresa hospedada na Meta, a única forma em
// que os apps de celular exibem lista e botões de resposta. O destinatário vê o aviso
// "esta empresa usa um serviço seguro da Meta" na conversa.
func hostedBizNodes(child waBinary.Node) []waBinary.Node {
	return []waBinary.Node{{
		Tag: "biz",
		Attrs: waBinary.Attrs{
			"actual_actors":   "2",
			"host_storage":    "2",
			"privacy_mode_ts": strconv.FormatInt(time.Now().Unix(), 10),
		},
		Content: []waBinary.Node{
			child,
			{Tag: "quality_control", Attrs: waBinary.Attrs{"source_type": "third_party"}},
		},
	}}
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

	sections := make([]*waE2E.ListMessage_Section, 0, len(p.Sections))
	totalRows := 0
	seenIDs := map[string]bool{}
	for _, section := range p.Sections {
		rows := make([]*waE2E.ListMessage_Row, 0, len(section.Rows))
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
			waRow := &waE2E.ListMessage_Row{
				RowID: proto.String(rowID),
				Title: proto.String(truncateRunes(row.Title, maxListTitleLen)),
			}
			if row.Description != "" {
				waRow.Description = proto.String(truncateRunes(row.Description, maxListDescLen))
			}
			rows = append(rows, waRow)
		}
		if len(rows) == 0 {
			continue
		}
		waSection := &waE2E.ListMessage_Section{Rows: rows}
		if section.Title != "" {
			waSection.Title = proto.String(truncateRunes(section.Title, maxListTitleLen))
		}
		sections = append(sections, waSection)
	}

	if len(sections) == 0 {
		return nil, nil, fmt.Errorf("%w: list message requires at least one row", ErrInteractiveInvalid)
	}

	listMessage := &waE2E.ListMessage{
		Description: proto.String(truncateRunes(p.Body, maxBodyLen)),
		ButtonText:  proto.String(truncateRunes(p.ButtonText, maxButtonTitleLen)),
		ListType:    waE2E.ListMessage_SINGLE_SELECT.Enum(),
		Sections:    sections,
		ContextInfo: ctxInfo,
	}
	if p.Footer != "" {
		listMessage.FooterText = proto.String(truncateRunes(p.Footer, maxFooterLen))
	}

	nodes := hostedBizNodes(waBinary.Node{Tag: "list", Attrs: waBinary.Attrs{"type": "product_list", "v": "2"}})
	return &waE2E.Message{ListMessage: listMessage}, nodes, nil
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
