package mapper

import (
	"context"
	"encoding/base64"
	"fmt"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/w3nder/whatsmeow-gateway/internal/amqp"
)

type Uploader interface {
	Upload(ctx context.Context, data []byte, mt whatsmeow.MediaType) (whatsmeow.UploadResponse, error)
}

type MessageBuilder interface {
	Uploader
	LIDForPN(ctx context.Context, pn types.JID) (types.JID, bool, error)
	BuildEdit(chat types.JID, id types.MessageID, newContent *waE2E.Message) *waE2E.Message
	BuildRevoke(chat, sender types.JID, id types.MessageID) *waE2E.Message
	BuildReaction(chat, sender types.JID, id types.MessageID, reaction string) *waE2E.Message
}

type MediaFetcher func(ctx context.Context, url string) ([]byte, error)

func BuildOutbound(ctx context.Context, cli MessageBuilder, cmd amqp.GatewaySendCommand, fetch MediaFetcher) (types.JID, *waE2E.Message, []waBinary.Node, error) {
	to, err := types.ParseJID(cmd.To)
	if err != nil {
		return types.JID{}, nil, nil, fmt.Errorf("mapper: parse recipient jid %q: %w", cmd.To, err)
	}
	if to.User == "" {
		return types.JID{}, nil, nil, fmt.Errorf("mapper: invalid recipient jid %q", cmd.To)
	}

	switch cmd.Kind {
	case "edit", "revoke", "reaction":
		return buildAction(ctx, cli, cmd, to)
	}

	msg, nodes, err := buildByType(ctx, cli, cmd, fetch)
	if err != nil {
		return types.JID{}, nil, nil, err
	}
	if cmd.Forwarded {
		msg = markForwarded(msg)
	}
	return to, msg, nodes, nil
}

func buildAction(ctx context.Context, cli MessageBuilder, cmd amqp.GatewaySendCommand, to types.JID) (types.JID, *waE2E.Message, []waBinary.Node, error) {
	if cmd.TargetProviderMessageID == "" {
		return types.JID{}, nil, nil, fmt.Errorf("mapper: %s requires targetProviderMessageId", cmd.Kind)
	}
	chat, err := actionChat(ctx, cli, to)
	if err != nil {
		return types.JID{}, nil, nil, err
	}
	target := types.MessageID(cmd.TargetProviderMessageID)

	switch cmd.Kind {
	case "edit":
		return chat, cli.BuildEdit(chat, target, &waE2E.Message{Conversation: proto.String(cmd.Text)}), nil, nil
	case "revoke":
		author, err := revokedAuthor(cmd)
		if err != nil {
			return types.JID{}, nil, nil, err
		}
		return chat, cli.BuildRevoke(chat, author, target), nil, nil
	default:
		sender, err := reactionSender(cmd, chat)
		if err != nil {
			return types.JID{}, nil, nil, err
		}
		return chat, cli.BuildReaction(chat, sender, target, cmd.Emoji), nil, nil
	}
}

func actionChat(ctx context.Context, cli MessageBuilder, to types.JID) (types.JID, error) {
	if to.Server != types.DefaultUserServer {
		return to, nil
	}
	lid, found, err := cli.LIDForPN(ctx, to)
	if err != nil {
		return types.JID{}, fmt.Errorf("mapper: resolve lid for %s: %w", to, err)
	}
	if !found {
		return to, nil
	}
	return lid, nil
}

func reactionSender(cmd amqp.GatewaySendCommand, chat types.JID) (types.JID, error) {
	if cmd.TargetFromMe {
		return types.EmptyJID, nil
	}
	if cmd.TargetParticipantJID == "" {
		return chat, nil
	}
	return targetParticipant(cmd)
}

func revokedAuthor(cmd amqp.GatewaySendCommand) (types.JID, error) {
	if cmd.TargetParticipantJID == "" {
		return types.EmptyJID, nil
	}
	return targetParticipant(cmd)
}

func targetParticipant(cmd amqp.GatewaySendCommand) (types.JID, error) {
	participant, err := types.ParseJID(cmd.TargetParticipantJID)
	if err != nil {
		return types.JID{}, fmt.Errorf("mapper: parse %s participant jid %q: %w", cmd.Kind, cmd.TargetParticipantJID, err)
	}
	return participant, nil
}

func buildByType(ctx context.Context, up Uploader, cmd amqp.GatewaySendCommand, fetch MediaFetcher) (*waE2E.Message, []waBinary.Node, error) {
	switch cmd.Type {
	case "text":
		return buildText(cmd), nil, nil
	case "image", "sticker":
		msg, err := buildMedia(ctx, up, fetch, cmd, whatsmeow.MediaImage)
		return msg, nil, err
	case "video":
		msg, err := buildMedia(ctx, up, fetch, cmd, whatsmeow.MediaVideo)
		return msg, nil, err
	case "audio":
		msg, err := buildMedia(ctx, up, fetch, cmd, whatsmeow.MediaAudio)
		return msg, nil, err
	case "document":
		msg, err := buildMedia(ctx, up, fetch, cmd, whatsmeow.MediaDocument)
		return msg, nil, err
	case "location":
		msg, err := buildLocation(cmd)
		return msg, nil, err
	case "contacts":
		msg, err := buildContacts(cmd)
		return msg, nil, err
	case "buttons":
		if cmd.Interactive == nil {
			return nil, nil, fmt.Errorf("%w: type %q requires an interactive payload", ErrInteractiveInvalid, cmd.Type)
		}
		return BuildButtons(*cmd.Interactive, contextInfoFor(cmd))
	case "list":
		if cmd.Interactive == nil {
			return nil, nil, fmt.Errorf("%w: type %q requires an interactive payload", ErrInteractiveInvalid, cmd.Type)
		}
		return BuildList(*cmd.Interactive, contextInfoFor(cmd))
	default:
		return nil, nil, fmt.Errorf("mapper: unsupported message type %q", cmd.Type)
	}
}

func mergeForwarded(ci *waE2E.ContextInfo) *waE2E.ContextInfo {
	if ci == nil {
		ci = &waE2E.ContextInfo{}
	}
	ci.IsForwarded = proto.Bool(true)
	ci.ForwardingScore = proto.Uint32(1)
	return ci
}

func markForwarded(msg *waE2E.Message) *waE2E.Message {
	switch {
	case msg.Conversation != nil:
		return &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: msg.Conversation, ContextInfo: mergeForwarded(nil)}}
	case msg.ExtendedTextMessage != nil:
		msg.ExtendedTextMessage.ContextInfo = mergeForwarded(msg.ExtendedTextMessage.GetContextInfo())
	case msg.ImageMessage != nil:
		msg.ImageMessage.ContextInfo = mergeForwarded(msg.ImageMessage.GetContextInfo())
	case msg.VideoMessage != nil:
		msg.VideoMessage.ContextInfo = mergeForwarded(msg.VideoMessage.GetContextInfo())
	case msg.AudioMessage != nil:
		msg.AudioMessage.ContextInfo = mergeForwarded(msg.AudioMessage.GetContextInfo())
	case msg.DocumentMessage != nil:
		msg.DocumentMessage.ContextInfo = mergeForwarded(msg.DocumentMessage.GetContextInfo())
	}
	return msg
}

func buildText(cmd amqp.GatewaySendCommand) *waE2E.Message {
	ctxInfo := contextInfoFor(cmd)
	if ctxInfo == nil {
		return &waE2E.Message{Conversation: proto.String(cmd.Text)}
	}
	return &waE2E.Message{
		ExtendedTextMessage: &waE2E.ExtendedTextMessage{
			Text:        proto.String(cmd.Text),
			ContextInfo: ctxInfo,
		},
	}
}

func contextInfoFor(cmd amqp.GatewaySendCommand) *waE2E.ContextInfo {
	if cmd.ReplyTo == nil && len(cmd.Mentions) == 0 {
		return nil
	}
	ctxInfo := &waE2E.ContextInfo{}
	if cmd.ReplyTo != nil {
		ctxInfo.StanzaID = proto.String(cmd.ReplyTo.ProviderMessageID)
		if participant := quotedParticipant(cmd); participant != "" {
			ctxInfo.Participant = proto.String(participant)
		}
		if cmd.ReplyTo.Text != "" {
			ctxInfo.QuotedMessage = &waE2E.Message{Conversation: proto.String(cmd.ReplyTo.Text)}
		}
	}
	if len(cmd.Mentions) > 0 {
		ctxInfo.MentionedJID = cmd.Mentions
	}
	return ctxInfo
}

func quotedParticipant(cmd amqp.GatewaySendCommand) string {
	if cmd.ReplyTo.ParticipantJID != "" {
		return cmd.ReplyTo.ParticipantJID
	}
	if cmd.ReplyTo.FromMe {
		return ""
	}
	if jid, err := types.ParseJID(cmd.To); err == nil && jid.Server != types.GroupServer {
		return cmd.To
	}
	return ""
}

const stickerSidePx = 512

func buildMedia(ctx context.Context, up Uploader, fetch MediaFetcher, cmd amqp.GatewaySendCommand, mt whatsmeow.MediaType) (*waE2E.Message, error) {
	if cmd.Media == nil {
		return nil, fmt.Errorf("mapper: type %q requires media", cmd.Type)
	}

	data, err := fetch(ctx, cmd.Media.URL)
	if err != nil {
		return nil, fmt.Errorf("mapper: fetch media: %w", err)
	}

	resp, err := up.Upload(ctx, data, mt)
	if err != nil {
		return nil, fmt.Errorf("mapper: upload media: %w", err)
	}

	ctxInfo := contextInfoFor(cmd)

	switch cmd.Type {
	case "image":
		return &waE2E.Message{
			ImageMessage: &waE2E.ImageMessage{
				URL:           proto.String(resp.URL),
				DirectPath:    proto.String(resp.DirectPath),
				MediaKey:      resp.MediaKey,
				Mimetype:      proto.String(cmd.Media.Mime),
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    proto.Uint64(resp.FileLength),
				Caption:       optionalString(cmd.Text),
				ContextInfo:   ctxInfo,
			},
		}, nil
	case "sticker":
		return &waE2E.Message{
			StickerMessage: &waE2E.StickerMessage{
				URL:           proto.String(resp.URL),
				DirectPath:    proto.String(resp.DirectPath),
				MediaKey:      resp.MediaKey,
				Mimetype:      proto.String(cmd.Media.Mime),
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    proto.Uint64(resp.FileLength),
				Width:         proto.Uint32(stickerSidePx),
				Height:        proto.Uint32(stickerSidePx),
				ContextInfo:   ctxInfo,
			},
		}, nil
	case "video":
		return &waE2E.Message{
			VideoMessage: &waE2E.VideoMessage{
				URL:           proto.String(resp.URL),
				DirectPath:    proto.String(resp.DirectPath),
				MediaKey:      resp.MediaKey,
				Mimetype:      proto.String(cmd.Media.Mime),
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    proto.Uint64(resp.FileLength),
				Caption:       optionalString(cmd.Text),
				GifPlayback:   proto.Bool(cmd.Media.GifPlayback),
				ContextInfo:   ctxInfo,
			},
		}, nil
	case "audio":
		audio := &waE2E.AudioMessage{
			URL:           proto.String(resp.URL),
			DirectPath:    proto.String(resp.DirectPath),
			MediaKey:      resp.MediaKey,
			Mimetype:      proto.String(cmd.Media.Mime),
			FileEncSHA256: resp.FileEncSHA256,
			FileSHA256:    resp.FileSHA256,
			FileLength:    proto.Uint64(resp.FileLength),
			ContextInfo:   ctxInfo,
		}
		if cmd.Media.Voice {
			audio.PTT = proto.Bool(true)
			if cmd.Media.DurationSeconds > 0 {
				audio.Seconds = proto.Uint32(cmd.Media.DurationSeconds)
			}
			if waveform, err := base64.StdEncoding.DecodeString(cmd.Media.Waveform); err == nil && len(waveform) == 64 {
				audio.Waveform = waveform
			}
		}
		return &waE2E.Message{AudioMessage: audio}, nil
	default:
		return &waE2E.Message{
			DocumentMessage: &waE2E.DocumentMessage{
				URL:           proto.String(resp.URL),
				DirectPath:    proto.String(resp.DirectPath),
				MediaKey:      resp.MediaKey,
				Mimetype:      proto.String(cmd.Media.Mime),
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    proto.Uint64(resp.FileLength),
				FileName:      optionalString(cmd.Media.Filename),
				Caption:       optionalString(cmd.Text),
				ContextInfo:   ctxInfo,
			},
		}, nil
	}
}

func buildLocation(cmd amqp.GatewaySendCommand) (*waE2E.Message, error) {
	if cmd.Location == nil {
		return nil, fmt.Errorf("mapper: type %q requires location", cmd.Type)
	}
	return &waE2E.Message{
		LocationMessage: &waE2E.LocationMessage{
			DegreesLatitude:  proto.Float64(cmd.Location.Lat),
			DegreesLongitude: proto.Float64(cmd.Location.Lng),
			Name:             optionalString(cmd.Location.Name),
			Address:          optionalString(cmd.Location.Address),
			ContextInfo:      contextInfoFor(cmd),
		},
	}, nil
}

func buildContacts(cmd amqp.GatewaySendCommand) (*waE2E.Message, error) {
	if len(cmd.Contacts) == 0 {
		return nil, fmt.Errorf("mapper: type %q requires at least one contact", cmd.Type)
	}

	if len(cmd.Contacts) == 1 {
		msg := contactMessage(cmd.Contacts[0])
		msg.ContextInfo = contextInfoFor(cmd)
		return &waE2E.Message{ContactMessage: msg}, nil
	}

	contacts := make([]*waE2E.ContactMessage, len(cmd.Contacts))
	for i, c := range cmd.Contacts {
		contacts[i] = contactMessage(c)
	}
	return &waE2E.Message{
		ContactsArrayMessage: &waE2E.ContactsArrayMessage{
			Contacts:    contacts,
			ContextInfo: contextInfoFor(cmd),
		},
	}, nil
}

func contactMessage(c amqp.ContactPayload) *waE2E.ContactMessage {
	return &waE2E.ContactMessage{
		DisplayName: proto.String(c.Name),
		Vcard:       proto.String(c.Vcard),
	}
}

func optionalString(s string) *string {
	if s == "" {
		return nil
	}
	return proto.String(s)
}
