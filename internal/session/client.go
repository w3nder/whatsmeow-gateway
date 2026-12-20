package session

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"

	"github.com/w3nder/whatsmeow-gateway/internal/call"
	"github.com/w3nder/whatsmeow-gateway/internal/deviceprops"
)

const MaxAutoReconnectDelay = 5 * time.Minute

const maxAutoReconnectErrors = int(MaxAutoReconnectDelay / (2 * time.Second))

type WAClient interface {
	QRChannel(ctx context.Context) (<-chan whatsmeow.QRChannelItem, error)
	PairPhone(ctx context.Context, phone string) (string, error)
	Connect() error
	IsLoggedIn() bool
	IsConnected() bool
	WaitForConnection(timeout time.Duration) bool
	DeviceJID() *types.JID
	DeviceLID() types.JID
	DisplayName() string
	SendMessage(ctx context.Context, to types.JID, msg *waE2E.Message, id types.MessageID, nodes []waBinary.Node) (whatsmeow.SendResponse, error)
	BuildEdit(chat types.JID, id types.MessageID, newContent *waE2E.Message) *waE2E.Message
	BuildRevoke(chat, sender types.JID, id types.MessageID) *waE2E.Message
	BuildReaction(chat, sender types.JID, id types.MessageID, reaction string) *waE2E.Message
	Upload(ctx context.Context, data []byte, mt whatsmeow.MediaType) (whatsmeow.UploadResponse, error)
	Download(ctx context.Context, msg whatsmeow.DownloadableMessage) ([]byte, error)
	DownloadMediaWithPath(ctx context.Context, directPath string, encFileHash, fileHash, mediaKey []byte, mediaType whatsmeow.MediaType) ([]byte, error)
	SendMediaRetryReceipt(ctx context.Context, info *types.MessageInfo, mediaKey []byte) error
	DownloadHistory(ctx context.Context, notif *waE2E.HistorySyncNotification) (*waHistorySync.HistorySync, error)
	ReleaseHistory(ctx context.Context, notif *waE2E.HistorySyncNotification) error
	ParseWebMessage(chat types.JID, msg *waWeb.WebMessageInfo) (*events.Message, error)
	TakeOverHistory()
	TakesOverHistory() bool
	PNForLID(ctx context.Context, lid types.JID) (types.JID, bool, error)
	LIDForPN(ctx context.Context, pn types.JID) (types.JID, bool, error)
	KnownLIDForPN(ctx context.Context, pn types.JID) (types.JID, bool, error)
	IsOnWhatsApp(ctx context.Context, phones []string) ([]types.IsOnWhatsAppResponse, error)
	DecryptSecretEncryptedMessage(ctx context.Context, evt *events.Message) (*waE2E.Message, error)
	DecryptPollVote(ctx context.Context, evt *events.Message) (*waE2E.PollVoteMessage, error)
	GetProfilePictureInfo(ctx context.Context, jid types.JID, params *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error)
	GetGroupInfo(ctx context.Context, jid types.JID) (*types.GroupInfo, error)
	CreateGroup(ctx context.Context, req whatsmeow.ReqCreateGroup) (*types.GroupInfo, error)
	GetGroupInviteLink(ctx context.Context, jid types.JID, reset bool) (string, error)
	SetGroupAnnounce(ctx context.Context, jid types.JID, announce bool) error
	SetGroupName(ctx context.Context, jid types.JID, name string) error
	SetGroupTopic(ctx context.Context, jid types.JID, previousID, topic string) error
	SetGroupPhoto(ctx context.Context, jid types.JID, jpeg []byte) (string, error)
	UpdateGroupParticipants(ctx context.Context, jid types.JID, participants []types.JID, change whatsmeow.ParticipantChange) ([]types.GroupParticipant, error)
	GetJoinedGroups(ctx context.Context) ([]*types.GroupInfo, error)
	LeaveGroup(ctx context.Context, jid types.JID) error
	AddEventHandler(handler func(any) bool) uint32
	Calls() call.Caller
	Disconnect()
	Logout(ctx context.Context) error
}

type waClient struct {
	client      *whatsmeow.Client
	caller      call.Caller
	interactive *interactiveSender
}

func NewWAClient(channelID string, device *store.Device, log waLog.Logger, slogger *slog.Logger) WAClient {
	client := whatsmeow.NewClient(device, log)
	ConfigureAutoReconnect(client)
	ConfigureDurableAck(client)

	w := &waClient{client: client, interactive: newInteractiveSender(client)}
	caller, err := newCallerAdapter(client)
	if err != nil {
		slogger.Error("session: voip hook unavailable, calls disabled", "channel_id", channelID, "error", err)
		return w
	}
	w.caller = caller
	return w
}

func ConfigureAutoReconnect(client *whatsmeow.Client) {
	client.EnableAutoReconnect = true
	client.InitialAutoReconnect = true
	client.AutoReconnectHook = func(error) bool {
		if client.AutoReconnectErrors > maxAutoReconnectErrors {
			client.AutoReconnectErrors = maxAutoReconnectErrors
		}
		return true
	}
}

func ConfigureDurableAck(client *whatsmeow.Client) {
	client.SynchronousAck = true
	client.EnableDecryptedEventBuffer = true
}

func TakeOverHistory(client *whatsmeow.Client) {
	client.ManualHistorySyncDownload = true
	client.GetClientPayload = deviceprops.HistoryPayload(client.Store)
}

func (w *waClient) QRChannel(ctx context.Context) (<-chan whatsmeow.QRChannelItem, error) {
	return w.client.GetQRChannel(ctx)
}

func (w *waClient) PairPhone(ctx context.Context, phone string) (string, error) {
	return w.client.PairPhone(ctx, phone, true, whatsmeow.PairClientChrome, "Chrome (Linux)")
}

func (w *waClient) Connect() error {
	return w.client.Connect()
}

func (w *waClient) IsLoggedIn() bool {
	return w.client.IsLoggedIn()
}

func (w *waClient) IsConnected() bool {
	return w.client.IsConnected()
}

func (w *waClient) WaitForConnection(timeout time.Duration) bool {
	return w.client.WaitForConnection(timeout)
}

func (w *waClient) DeviceJID() *types.JID {
	return w.client.Store.ID
}

func (w *waClient) DeviceLID() types.JID {
	return w.client.Store.GetLID()
}

func (w *waClient) DisplayName() string {
	return w.client.Store.PushName
}

func (w *waClient) SendMessage(ctx context.Context, to types.JID, msg *waE2E.Message, id types.MessageID, nodes []waBinary.Node) (whatsmeow.SendResponse, error) {
	if hasBizNode(nodes) {
		if isDirectChat(to) {
			return w.interactive.send(ctx, to, msg, id, nodes)
		}
		var err error
		if msg, err = withoutAutomaticBiz(msg); err != nil {
			return whatsmeow.SendResponse{}, err
		}
	}
	w.interactive.mu.Lock()
	defer w.interactive.mu.Unlock()
	return w.client.SendMessage(ctx, to, msg, sendExtra(id, nodes))
}

func hasBizNode(nodes []waBinary.Node) bool {
	return slices.ContainsFunc(nodes, func(n waBinary.Node) bool { return n.Tag == "biz" })
}

// withoutAutomaticBiz evita o segundo <biz> nos grupos, que seguem pelo Client.SendMessage.
// O conteúdo vai como campo protobuf desconhecido: o destinatário decodifica a mesma
// mensagem, mas o whatsmeow não reconhece o tipo e não acrescenta o <biz> dele.
//
// Conversas individuais usam interactiveSender, que também preserva mediatype e reenvio.
func withoutAutomaticBiz(msg *waE2E.Message) (*waE2E.Message, error) {
	if msg.GetListMessage() == nil && msg.GetButtonsMessage() == nil {
		return msg, nil
	}
	raw, err := proto.Marshal(&waE2E.Message{ListMessage: msg.ListMessage, ButtonsMessage: msg.ButtonsMessage})
	if err != nil {
		return nil, fmt.Errorf("session: encode interactive message: %w", err)
	}
	opaque := proto.Clone(msg).(*waE2E.Message)
	opaque.ListMessage = nil
	opaque.ButtonsMessage = nil
	opaque.ProtoReflect().SetUnknown(append(opaque.ProtoReflect().GetUnknown(), raw...))
	return opaque, nil
}

func sendExtra(id types.MessageID, nodes []waBinary.Node) whatsmeow.SendRequestExtra {
	extra := whatsmeow.SendRequestExtra{ID: id}
	if len(nodes) > 0 {
		extra.AdditionalNodes = &nodes
	}
	return extra
}

func (w *waClient) BuildEdit(chat types.JID, id types.MessageID, newContent *waE2E.Message) *waE2E.Message {
	return w.client.BuildEdit(chat, id, newContent)
}

func (w *waClient) BuildRevoke(chat, sender types.JID, id types.MessageID) *waE2E.Message {
	return w.client.BuildRevoke(chat, sender, id)
}

func (w *waClient) BuildReaction(chat, sender types.JID, id types.MessageID, reaction string) *waE2E.Message {
	return w.client.BuildReaction(chat, sender, id, reaction)
}

func (w *waClient) Upload(ctx context.Context, data []byte, mt whatsmeow.MediaType) (whatsmeow.UploadResponse, error) {
	return w.client.Upload(ctx, data, mt)
}

func (w *waClient) Download(ctx context.Context, msg whatsmeow.DownloadableMessage) ([]byte, error) {
	return w.client.Download(ctx, msg)
}

func (w *waClient) DownloadMediaWithPath(ctx context.Context, directPath string, encFileHash, fileHash, mediaKey []byte, mediaType whatsmeow.MediaType) ([]byte, error) {
	return w.client.DownloadMediaWithPath(ctx, directPath, encFileHash, fileHash, mediaKey, mediaType, "", false)
}

func (w *waClient) SendMediaRetryReceipt(ctx context.Context, info *types.MessageInfo, mediaKey []byte) error {
	return w.client.SendMediaRetryReceipt(ctx, info, mediaKey)
}

func (w *waClient) DownloadHistory(ctx context.Context, notif *waE2E.HistorySyncNotification) (*waHistorySync.HistorySync, error) {
	return w.client.DownloadHistorySync(ctx, notif, true)
}

func (w *waClient) ReleaseHistory(ctx context.Context, notif *waE2E.HistorySyncNotification) error {
	return w.client.DeleteMedia(ctx, whatsmeow.MediaHistory, notif.GetDirectPath(), notif.GetFileEncSHA256(), notif.GetEncHandle())
}

func (w *waClient) ParseWebMessage(chat types.JID, msg *waWeb.WebMessageInfo) (*events.Message, error) {
	return w.client.ParseWebMessage(chat, msg)
}

func (w *waClient) TakeOverHistory() {
	TakeOverHistory(w.client)
}

func (w *waClient) TakesOverHistory() bool {
	return w.client.ManualHistorySyncDownload
}

func (w *waClient) PNForLID(ctx context.Context, lid types.JID) (types.JID, bool, error) {
	pn, err := w.client.Store.LIDs.GetPNForLID(ctx, lid)
	if err != nil {
		return types.JID{}, false, err
	}
	return pn, !pn.IsEmpty(), nil
}

func (w *waClient) KnownLIDForPN(ctx context.Context, pn types.JID) (types.JID, bool, error) {
	lid, err := w.client.Store.LIDs.GetLIDForPN(ctx, pn)
	if err != nil {
		return types.JID{}, false, err
	}
	return lid, !lid.IsEmpty(), nil
}

func (w *waClient) IsOnWhatsApp(ctx context.Context, phones []string) ([]types.IsOnWhatsAppResponse, error) {
	return w.client.IsOnWhatsApp(ctx, phones)
}

func (w *waClient) LIDForPN(ctx context.Context, pn types.JID) (types.JID, bool, error) {
	lid, err := w.client.Store.LIDs.GetLIDForPN(ctx, pn)
	if err != nil {
		return types.JID{}, false, err
	}
	if !lid.IsEmpty() {
		return lid, true, nil
	}
	info, err := w.client.GetUserInfo(ctx, []types.JID{pn})
	if err != nil {
		return types.JID{}, false, err
	}
	lid = info[pn].LID
	return lid, !lid.IsEmpty(), nil
}

func (w *waClient) DecryptSecretEncryptedMessage(ctx context.Context, evt *events.Message) (*waE2E.Message, error) {
	return w.client.DecryptSecretEncryptedMessage(ctx, evt)
}

func (w *waClient) DecryptPollVote(ctx context.Context, evt *events.Message) (*waE2E.PollVoteMessage, error) {
	return w.client.DecryptPollVote(ctx, evt)
}

func (w *waClient) GetProfilePictureInfo(ctx context.Context, jid types.JID, params *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error) {
	return w.client.GetProfilePictureInfo(ctx, jid, params)
}

func (w *waClient) GetGroupInfo(ctx context.Context, jid types.JID) (*types.GroupInfo, error) {
	return w.client.GetGroupInfo(ctx, jid)
}

func (w *waClient) CreateGroup(ctx context.Context, req whatsmeow.ReqCreateGroup) (*types.GroupInfo, error) {
	return w.client.CreateGroup(ctx, req)
}

func (w *waClient) GetGroupInviteLink(ctx context.Context, jid types.JID, reset bool) (string, error) {
	return w.client.GetGroupInviteLink(ctx, jid, reset)
}

func (w *waClient) SetGroupAnnounce(ctx context.Context, jid types.JID, announce bool) error {
	return w.client.SetGroupAnnounce(ctx, jid, announce)
}

func (w *waClient) SetGroupName(ctx context.Context, jid types.JID, name string) error {
	return w.client.SetGroupName(ctx, jid, name)
}

func (w *waClient) SetGroupTopic(ctx context.Context, jid types.JID, previousID, topic string) error {
	return w.client.SetGroupTopic(ctx, jid, previousID, "", topic)
}

func (w *waClient) SetGroupPhoto(ctx context.Context, jid types.JID, jpeg []byte) (string, error) {
	return w.client.SetGroupPhoto(ctx, jid, jpeg)
}

func (w *waClient) UpdateGroupParticipants(ctx context.Context, jid types.JID, participants []types.JID, change whatsmeow.ParticipantChange) ([]types.GroupParticipant, error) {
	return w.client.UpdateGroupParticipants(ctx, jid, participants, change)
}

func (w *waClient) LeaveGroup(ctx context.Context, jid types.JID) error {
	return w.client.LeaveGroup(ctx, jid)
}

func (w *waClient) GetJoinedGroups(ctx context.Context) ([]*types.GroupInfo, error) {
	return w.client.GetJoinedGroups(ctx)
}

func (w *waClient) AddEventHandler(handler func(any) bool) uint32 {
	return w.client.AddEventHandlerWithSuccessStatus(handler)
}

func (w *waClient) Calls() call.Caller {
	return w.caller
}

func (w *waClient) Logout(ctx context.Context) error {
	return w.client.Logout(ctx)
}

func (w *waClient) Disconnect() {
	w.client.Disconnect()
}
