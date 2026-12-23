package gateway

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"

	"github.com/w3nder/whatsmeow-gateway/internal/amqp"
	"github.com/w3nder/whatsmeow-gateway/internal/avatar"
	"github.com/w3nder/whatsmeow-gateway/internal/call"
	"github.com/w3nder/whatsmeow-gateway/internal/channelsettings"
	"github.com/w3nder/whatsmeow-gateway/internal/dedupe"
	"github.com/w3nder/whatsmeow-gateway/internal/groupinfo"
	"github.com/w3nder/whatsmeow-gateway/internal/groups"
	"github.com/w3nder/whatsmeow-gateway/internal/history"
	"github.com/w3nder/whatsmeow-gateway/internal/mapper"
	"github.com/w3nder/whatsmeow-gateway/internal/ownership"
	"github.com/w3nder/whatsmeow-gateway/internal/registry"
	"github.com/w3nder/whatsmeow-gateway/internal/senderid"
	"github.com/w3nder/whatsmeow-gateway/internal/session"
	"github.com/w3nder/whatsmeow-gateway/internal/sipbridge"
	"github.com/w3nder/whatsmeow-gateway/internal/store"
)

type Deps struct {
	Rpc                  *amqp.RpcServer
	Consumer             *amqp.Consumer
	Publisher            *amqp.Publisher
	Manager              *session.Manager
	Ownership            *ownership.Store
	Dedupe               *dedupe.Store
	Registry             *registry.Store
	MediaStore           mapper.MediaStore
	InstanceID           string
	ShardLockTTL         time.Duration
	SendTimeout          time.Duration
	ShutdownDrainTimeout time.Duration
	RpcDrainTimeout      time.Duration
	CallOptions          call.Options
	OnCallManager        func(*call.Manager)
	SIP                  *sipbridge.Config
	Logger               *slog.Logger
}

type gateway struct {
	rpc                  *amqp.RpcServer
	consumer             *amqp.Consumer
	publisher            *amqp.Publisher
	manager              *session.Manager
	ownership            *ownership.Store
	dedupe               *dedupe.Store
	registry             *registry.Store
	mediaStore           mapper.MediaStore
	avatars              *avatar.Cache
	groups               *groupinfo.Cache
	pacer                *channelPacer
	calls                *call.Manager
	sip                  *sipbridge.Bridge
	settings             *channelsettings.Map
	importer             *history.Importer
	instanceID           string
	shardLockTTL         time.Duration
	sendTimeout          time.Duration
	shutdownDrainTimeout time.Duration
	rpcDrainTimeout      time.Duration
	logger               *slog.Logger

	workCtx  context.Context
	stopping atomic.Bool

	tenantMu        sync.RWMutex
	tenantByChannel map[string]string

	loggedOut sync.Map

	mediaRetries *mediaRetries
	lanes        *channelLanes
	pending      pendingInboundStore
}

const (
	reasonDeviceLoggedOut = "device_logged_out"
	reasonResumeFailed    = "resume_failed"
)

func Run(ctx context.Context, deps Deps) error {
	g := &gateway{
		rpc:                  deps.Rpc,
		consumer:             deps.Consumer,
		publisher:            deps.Publisher,
		manager:              deps.Manager,
		ownership:            deps.Ownership,
		dedupe:               deps.Dedupe,
		registry:             deps.Registry,
		mediaStore:           deps.MediaStore,
		avatars:              avatar.New(deps.MediaStore, fetchMediaURL, avatar.Options{}, deps.Logger),
		groups:               groupinfo.New(groupinfo.Options{}, deps.Logger),
		pacer:                newChannelPacer(),
		settings:             channelsettings.NewMap(),
		instanceID:           deps.InstanceID,
		shardLockTTL:         deps.ShardLockTTL,
		sendTimeout:          sendTimeout(deps.SendTimeout),
		shutdownDrainTimeout: deps.ShutdownDrainTimeout,
		rpcDrainTimeout:      rpcDrainTimeout(deps.RpcDrainTimeout),
		logger:               deps.Logger,
		workCtx:              context.WithoutCancel(ctx),
		tenantByChannel:      make(map[string]string),
		mediaRetries:         newMediaRetries(),
		lanes:                newChannelLanes(),
		pending:              deps.Registry,
	}
	importer, err := history.NewImporter(g.workCtx, deps.Registry, deps.Publisher, deps.MediaStore, history.DefaultLimits(), deps.Logger)
	if err != nil {
		return fmt.Errorf("gateway: history importer: %w", err)
	}
	g.importer = importer

	recordingStore, ok := deps.MediaStore.(call.RecordingStore)
	if !ok {
		return fmt.Errorf("gateway: media store does not support streaming uploads, which call recording requires")
	}

	callOptions := deps.CallOptions
	callOptions.Settings = g.settings
	callOptions.Replier = callAutoReplier{sender: deps.Manager, publisher: deps.Publisher, timeout: g.sendTimeout}

	g.calls = call.NewManager(
		callPublisher{deps.Publisher},
		recordingStore,
		g.callIdentity,
		g.callSenderResolver,
		g.callAvatars,
		callOptions,
		deps.Logger,
	)

	if deps.OnCallManager != nil {
		deps.OnCallManager(g.calls)
	}

	if err := g.startSIPBridge(ctx, deps.SIP); err != nil {
		return fmt.Errorf("gateway: SIP bridge: %w", err)
	}

	return g.run(ctx)
}

type callPublisher struct {
	publisher *amqp.Publisher
}

func (c callPublisher) PublishCall(ctx context.Context, evt call.Event) error {
	return c.publisher.PublishCall(ctx, evt)
}

func (c callPublisher) PublishInbound(ctx context.Context, evt call.InboundCallEvent) error {
	return c.publisher.PublishInbound(ctx, evt)
}

func (g *gateway) callIdentity(channelID string) call.Identity {
	return call.Identity{TenantID: g.tenantFor(channelID), PhoneNumberID: channelID}
}

func (g *gateway) callSenderResolver(channelID string) senderid.Resolver {
	client, err := g.waClientFor(channelID)
	if err != nil {
		return nil
	}
	return client
}

func (g *gateway) channelAvatars(channelID string) *channelAvatarSource {
	var lookup avatar.Lookup
	if client, err := g.waClientFor(channelID); err == nil {
		lookup = client
	}
	return &channelAvatarSource{
		cache:     g.avatars,
		lookup:    lookup,
		channelID: channelID,
		tenantID:  g.tenantFor(channelID),
	}
}

func (g *gateway) callAvatars(channelID string) call.AvatarSource {
	return g.channelAvatars(channelID)
}

type channelAvatarSource struct {
	cache     *avatar.Cache
	lookup    avatar.Lookup
	channelID string
	tenantID  string
}

func (s *channelAvatarSource) For(ctx context.Context, jid types.JID) *avatar.Picture {
	if s == nil {
		return nil
	}
	return s.cache.For(ctx, s.lookup, s.channelID, s.tenantID, jid)
}

func (g *gateway) channelGroups(channelID string) *channelGroupSource {
	var lookup groupinfo.Lookup
	if client, err := g.waClientFor(channelID); err == nil {
		lookup = client
	}
	return &channelGroupSource{
		cache:     g.groups,
		lookup:    lookup,
		channelID: channelID,
	}
}

type channelGroupSource struct {
	cache     *groupinfo.Cache
	lookup    groupinfo.Lookup
	channelID string
}

func (s *channelGroupSource) Name(ctx context.Context, jid types.JID) string {
	if s == nil {
		return ""
	}
	return s.cache.Name(ctx, s.lookup, s.channelID, jid)
}

const defaultSendTimeout = 30 * time.Second

func sendTimeout(d time.Duration) time.Duration {
	if d <= 0 {
		return defaultSendTimeout
	}
	return d
}

const defaultRpcDrainTimeout = 30 * time.Second

func rpcDrainTimeout(d time.Duration) time.Duration {
	if d <= 0 {
		return defaultRpcDrainTimeout
	}
	return d
}

func (g *gateway) run(ctx context.Context) error {
	if err := g.ownership.ClaimAll(ctx, g.instanceID, g.shardLockTTL); err != nil {
		return fmt.Errorf("gateway: claim shards: %w", err)
	}

	g.manager.OnEvent(g.handleSessionEvent)
	g.manager.OnUnlink(g.forgetUnlinkedDevice)

	g.resumeOwnedSessions(ctx)
	go g.runPendingInbound(ctx)

	if err := g.consumer.StartPair(ctx, g.PairHandler); err != nil {
		g.closeConsumerForFailedBoot()
		_ = g.ownership.ReleaseAll(g.workCtx, g.instanceID)
		return fmt.Errorf("gateway: start pair consumer: %w", err)
	}
	if err := g.consumer.StartSend(g.workCtx, g.SendHandler); err != nil {
		g.closeConsumerForFailedBoot()
		_ = g.ownership.ReleaseAll(g.workCtx, g.instanceID)
		return fmt.Errorf("gateway: start send consumer: %w", err)
	}
	if err := g.consumer.StartCall(g.workCtx, g.CallHandler); err != nil {
		g.closeConsumerForFailedBoot()
		_ = g.ownership.ReleaseAll(g.workCtx, g.instanceID)
		return fmt.Errorf("gateway: start call consumer: %w", err)
	}
	if err := g.consumer.StartSettings(g.workCtx, g.SettingsHandler); err != nil {
		g.closeConsumerForFailedBoot()
		_ = g.ownership.ReleaseAll(g.workCtx, g.instanceID)
		return fmt.Errorf("gateway: start settings consumer: %w", err)
	}
	groupCtx, cancelGroups := context.WithCancel(ctx)
	defer cancelGroups()
	if err := g.consumer.StartGroup(groupCtx, g.GroupHandler); err != nil {
		g.closeConsumerForFailedBoot()
		_ = g.ownership.ReleaseAll(g.workCtx, g.instanceID)
		return fmt.Errorf("gateway: start group consumer: %w", err)
	}
	if err := g.registerGroupRpc(g.workCtx); err != nil {
		g.closeConsumerForFailedBoot()
		_ = g.ownership.ReleaseAll(g.workCtx, g.instanceID)
		return fmt.Errorf("gateway: start group rpc: %w", err)
	}
	if err := g.registerContactRpc(g.workCtx); err != nil {
		g.closeConsumerForFailedBoot()
		_ = g.ownership.ReleaseAll(g.workCtx, g.instanceID)
		return fmt.Errorf("gateway: start contact rpc: %w", err)
	}

	g.logger.Info("gateway started", "instance_id", g.instanceID)

	var fatal error
	select {
	case <-ctx.Done():
		g.logger.Info("gateway stopping")
	case consumerErr := <-g.consumer.Failed():
		fatal = fmt.Errorf("gateway: amqp consumer died: %w", consumerErr)
		g.logger.Error("gateway: amqp consumer died, shutting down for restart", "error", consumerErr)
	case rpcErr := <-g.rpc.Failed():
		fatal = fmt.Errorf("gateway: rpc server died: %w", rpcErr)
		g.logger.Error("gateway: rpc server died, shutting down for restart", "error", rpcErr)
	}

	g.stopping.Store(true)
	cancelGroups()
	g.drainConsumers()
	g.importer.Close(g.shutdownDrainTimeout)

	g.calls.AbortAll(g.workCtx, "gateway_shutdown")
	g.calls.WaitForRecordings(g.shutdownDrainTimeout)
	g.calls.WaitForReplies(g.shutdownDrainTimeout)

	g.manager.DisconnectAll()

	if err := g.ownership.ReleaseAll(g.workCtx, g.instanceID); err != nil {
		g.logger.Error("gateway: release shards", "error", err)
		return fmt.Errorf("gateway: release shards: %w", err)
	}

	return fatal
}

func (g *gateway) resumeOwnedSessions(ctx context.Context) {
	shardCount := g.ownership.ShardCount()
	ownedShards := make([]int, shardCount)
	for i := range ownedShards {
		ownedShards[i] = i
	}

	sessions, err := g.registry.ForShards(ctx, ownedShards, func(channelID string) int {
		return ownership.Shard(channelID, shardCount)
	})
	if err != nil {
		g.logger.Error("gateway: list sessions to resume", "error", err)
		return
	}

	for _, cs := range sessions {
		jid, err := types.ParseJID(cs.JID)
		if err != nil {
			g.logger.Error("gateway: parse stored jid for resume", "channel_id", cs.ChannelID, "error", err)
			g.publishChannelFailure(ctx, cs.TenantID, "", cs.ChannelID, reasonResumeFailed)
			continue
		}

		g.setTenant(cs.ChannelID, cs.TenantID)
		g.settings.Set(cs.ChannelID, cs.Settings)

		if err := g.manager.Resume(ctx, cs.ChannelID, jid, cs.ImportingHistory); err != nil {
			g.logger.Error("gateway: resume session", "channel_id", cs.ChannelID, "error", err)
			g.publishChannelFailure(ctx, cs.TenantID, "", cs.ChannelID, reasonResumeFailed)
			continue
		}

		g.attachCalls(cs.ChannelID)
	}
}

func (g *gateway) closeConsumerForFailedBoot() {
	if err := errors.Join(g.consumer.Close(), g.rpc.Close()); err != nil {
		g.logger.Error("gateway: close consumer after failed boot", "error", err)
	}
}

func (g *gateway) drainConsumers() {
	var drains sync.WaitGroup
	drains.Add(2)
	go func() {
		defer drains.Done()
		g.drainWithin("consumer", g.shutdownDrainTimeout, g.consumer.Close)
	}()
	go func() {
		defer drains.Done()
		g.drainWithin("rpc", g.rpcDrainTimeout, g.rpc.Close)
	}()
	drains.Wait()
}

func (g *gateway) drainWithin(name string, timeout time.Duration, closeFn func() error) {
	done := make(chan error, 1)
	go func() { done <- closeFn() }()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			g.logger.Error("gateway: close "+name, "error", err)
		}
	case <-timer.C:
		g.logger.Error("gateway: "+name+" drain deadline exceeded, proceeding with shutdown", "timeout", timeout)
	}
}

func (g *gateway) PairHandler(ctx context.Context, cmd amqp.PairCommand, accept func()) error {
	g.setTenant(cmd.ChannelID, cmd.TenantID)
	g.loggedOut.Delete(cmd.ChannelID)

	if err := g.recordHistoryChoice(ctx, cmd); err != nil {
		g.publishChannelError(ctx, cmd.TenantID, cmd.UserID, cmd.ChannelID, err)
		return err
	}

	updates, err := g.pair(ctx, cmd)
	if err != nil {
		g.publishChannelError(ctx, cmd.TenantID, cmd.UserID, cmd.ChannelID, err)
		return fmt.Errorf("gateway: pair channel %s: %w", cmd.ChannelID, err)
	}
	accept()

	if err := g.followPairing(ctx, cmd, updates); err != nil {
		g.logger.Error("gateway: pairing session failed", "channel_id", cmd.ChannelID, "error", err)
	}
	return nil
}

func (g *gateway) pair(ctx context.Context, cmd amqp.PairCommand) (<-chan session.PairUpdate, error) {
	if cmd.PairsByCode() {
		return g.manager.PairByCode(ctx, cmd.ChannelID, cmd.PhoneNumber, cmd.ImportsHistory(), cmd.RelinkDevice)
	}
	return g.manager.Pair(ctx, cmd.ChannelID, cmd.ImportsHistory(), cmd.RelinkDevice)
}

func (g *gateway) followPairing(ctx context.Context, cmd amqp.PairCommand, updates <-chan session.PairUpdate) error {
	freshPairing := false
	for update := range updates {
		switch {
		case update.Err != nil:
			g.publishChannelFailure(ctx, cmd.TenantID, cmd.UserID, cmd.ChannelID, pairingFailureReason(update.Err, cmd.PairsByCode()))
			return fmt.Errorf("gateway: pair channel %s: %w", cmd.ChannelID, update.Err)
		case update.Connected:
			if err := g.persistSession(ctx, cmd.ChannelID, cmd.TenantID); err != nil {
				g.publishChannelFailure(ctx, cmd.TenantID, cmd.UserID, cmd.ChannelID, pairingFailedReason)
				return fmt.Errorf("gateway: persist session %s: %w", cmd.ChannelID, err)
			}
			if cmd.ImportsHistory() && !freshPairing {
				if err := g.endEmptyImport(ctx, cmd); err != nil {
					g.logger.Error("gateway: end the history import of a device that stays linked", "channel_id", cmd.ChannelID, "import_id", cmd.ImportID, "error", err)
				}
			}
			g.attachCalls(cmd.ChannelID)
			phone, displayName, picture := g.connectedIdentity(ctx, cmd.ChannelID)
			if err := g.publisher.PublishChannelStatus(ctx, amqp.ChannelStatusEvent{
				TenantID:       cmd.TenantID,
				UserID:         cmd.UserID,
				ChannelID:      cmd.ChannelID,
				Status:         "connected",
				PhoneNumber:    phone,
				DisplayName:    displayName,
				ProfilePicture: picture,
			}); err != nil {
				return fmt.Errorf("gateway: publish channel.status connected: %w", err)
			}
		case update.QR != "":
			freshPairing = true
			if err := g.publisher.PublishChannelQR(ctx, amqp.ChannelQREvent{
				TenantID:  cmd.TenantID,
				UserID:    cmd.UserID,
				ChannelID: cmd.ChannelID,
				QR:        update.QR,
			}); err != nil {
				return fmt.Errorf("gateway: publish channel.qr: %w", err)
			}
		case update.Code != "":
			freshPairing = true
			if err := g.publisher.PublishChannelQR(ctx, amqp.ChannelQREvent{
				TenantID:    cmd.TenantID,
				UserID:      cmd.UserID,
				ChannelID:   cmd.ChannelID,
				PairingCode: update.Code,
			}); err != nil {
				return fmt.Errorf("gateway: publish channel.qr pairing code: %w", err)
			}
		}
	}

	return nil
}

func (g *gateway) persistSession(ctx context.Context, channelID, tenantID string) error {
	client, err := g.waClientFor(channelID)
	if err != nil {
		return fmt.Errorf("resolve client: %w", err)
	}

	jid := client.DeviceJID()
	if jid == nil {
		err := fmt.Errorf("device jid is nil after pair success")
		g.logger.Error("gateway: persist session", "channel_id", channelID, "error", err)
		return err
	}

	if err := g.registry.Save(ctx, channelID, jid.String(), tenantID); err != nil {
		return err
	}
	return nil
}

const (
	pairingCodeExpiredReason = "O código de pareamento venceu antes de ser usado. Peça um novo código."
	invalidPhoneNumberReason = "Número inválido. Informe o número com DDI e DDD, só com dígitos, por exemplo 5511987654321."
	pairingCodeRefusedReason = "O WhatsApp não gerou o código para este número. Confira se o número tem WhatsApp e peça um novo código."
	pairingFailedReason      = "Não foi possível concluir o pareamento. Tente de novo."
	pairingQRTimeoutReason   = "qr_timeout"
)

func pairingFailureReason(err error, byCode bool) string {
	switch {
	case errors.Is(err, session.ErrPairingCodeExpired):
		return pairingCodeExpiredReason
	case errors.Is(err, session.ErrInvalidPhoneNumber):
		return invalidPhoneNumberReason
	case errors.Is(err, session.ErrPairingTimeout):
		return pairingQRTimeoutReason
	case byCode:
		return pairingCodeRefusedReason
	default:
		return pairingFailedReason
	}
}

func (g *gateway) publishChannelError(ctx context.Context, tenantID, userID, channelID string, cause error) {
	g.publishChannelFailure(ctx, tenantID, userID, channelID, cause.Error())
}

func (g *gateway) publishChannelFailure(ctx context.Context, tenantID, userID, channelID, reason string) {
	if err := g.publisher.PublishChannelStatus(ctx, amqp.ChannelStatusEvent{
		TenantID:  tenantID,
		UserID:    userID,
		ChannelID: channelID,
		Status:    "error",
		Reason:    reason,
	}); err != nil {
		g.logger.Error("gateway: publish channel.status error", "channel_id", channelID, "error", err)
	}
}

func (g *gateway) CallHandler(ctx context.Context, cmd amqp.GatewayCallCommand) error {
	g.setTenant(cmd.ChannelID, cmd.TenantID)

	g.logger.Info("gateway: call command received",
		"command_id", cmd.CommandID,
		"channel_id", cmd.ChannelID,
		"call_id", cmd.CallID,
		"action", cmd.Action)

	if err := g.ensureChannelConnected(ctx, cmd.ChannelID); err != nil {
		return fmt.Errorf("gateway: ensure connected %s: %w", cmd.ChannelID, err)
	}

	client, err := g.waClientFor(cmd.ChannelID)
	if err != nil {
		return fmt.Errorf("gateway: resolve client %s: %w", cmd.ChannelID, err)
	}

	return g.calls.Dispatch(ctx, client.Calls(), cmd, fetchMediaURL)
}

func (g *gateway) attachCalls(channelID string) {
	client, err := g.waClientFor(channelID)
	if err != nil {
		g.logger.Error("gateway: resolve client to attach calls", "channel_id", channelID, "error", err)
		return
	}

	caller := client.Calls()
	if caller == nil {
		g.logger.Warn("gateway: channel has no calling client, calls disabled", "channel_id", channelID)
		return
	}
	g.calls.Attach(channelID, caller)
	g.logger.Info("gateway: calling client attached", "channel_id", channelID)
}

func (g *gateway) SendHandler(ctx context.Context, cmd amqp.GatewaySendCommand) error {
	g.setTenant(cmd.ChannelID, cmd.TenantID)

	g.logger.Info("gateway: send command received",
		"message_id", cmd.MessageID,
		"channel_id", cmd.ChannelID,
		"to", cmd.To,
		"type", cmd.Type,
		"kind", cmd.Kind,
		"target_provider_message_id", cmd.TargetProviderMessageID)

	dedupeKey := dedupeKeyFor(cmd)
	providerID := dedupe.DeterministicProviderID(dedupeKey)

	alreadySent, existingProviderID, err := g.dedupe.Begin(ctx, dedupeKey, providerID)
	if err != nil {
		return fmt.Errorf("gateway: dedupe begin %s: %w", dedupeKey, err)
	}
	if alreadySent {
		g.logger.Info("gateway: command already sent, replaying sent status (skipped)",
			"message_id", cmd.MessageID,
			"kind", cmd.Kind,
			"existing_provider_message_id", existingProviderID)
		if err := g.publisher.PublishStatus(ctx, mapper.StatusEvent{
			ProviderMessageID: existingProviderID,
			OpaqueMessageID:   cmd.MessageID,
			TenantID:          cmd.TenantID,
			Status:            "sent",
			Timestamp:         strconv.FormatInt(time.Now().Unix(), 10),
		}); err != nil {
			return fmt.Errorf("gateway: publish sent status (dedup replay) %s: %w", cmd.MessageID, err)
		}
		return nil
	}

	sendCtx, cancel := context.WithTimeout(ctx, g.sendTimeout)
	defer cancel()

	if err := g.ensureChannelConnected(ctx, cmd.ChannelID); err != nil {
		return g.publishSendFailure(ctx, cmd, providerID, fmt.Errorf("gateway: ensure connected %s: %w", cmd.ChannelID, err))
	}

	client, err := g.waClientFor(cmd.ChannelID)
	if err != nil {
		return fmt.Errorf("gateway: resolve client %s: %w", cmd.ChannelID, err)
	}

	if cmd, err = withEveryoneMentioned(sendCtx, client, cmd); err != nil {
		return g.publishSendFailure(ctx, cmd, providerID, fmt.Errorf("gateway: mention everyone %s: %w", cmd.MessageID, err))
	}

	to, msg, nodes, err := mapper.BuildOutbound(sendCtx, client, cmd, fetchMediaURL)
	if err != nil {
		return g.publishSendFailure(ctx, cmd, providerID, fmt.Errorf("gateway: build outbound %s: %w", cmd.MessageID, err))
	}

	id, ts, err := g.manager.Send(sendCtx, cmd.ChannelID, to, msg, providerID, nodes)
	if err != nil {
		return g.publishSendFailure(ctx, cmd, providerID, fmt.Errorf("gateway: send %s: %w", cmd.MessageID, err))
	}

	g.logger.Info("gateway: message sent to whatsapp", "message_id", cmd.MessageID, "provider_message_id", id, "channel_id", cmd.ChannelID, "chat", to.String())

	if err := g.dedupe.MarkSent(ctx, dedupeKey); err != nil {
		return fmt.Errorf("gateway: mark sent %s: %w", dedupeKey, err)
	}

	if err := g.publisher.PublishStatus(ctx, mapper.SentStatus(cmd, g.reportedChat(ctx, client, to), id, ts)); err != nil {
		return fmt.Errorf("gateway: publish sent status %s: %w", cmd.MessageID, err)
	}

	return nil
}

func withEveryoneMentioned(ctx context.Context, client session.WAClient, cmd amqp.GatewaySendCommand) (amqp.GatewaySendCommand, error) {
	if !cmd.MentionAll {
		return cmd, nil
	}
	jid, err := parseGroupJID(cmd.To)
	if err != nil {
		return cmd, err
	}
	cmd.Mentions, err = groups.MentionAll(ctx, client, jid)
	return cmd, err
}

func (g *gateway) reportedChat(ctx context.Context, client session.WAClient, to types.JID) types.JID {
	if to.Server != types.DefaultUserServer {
		return to
	}
	lid, found, err := client.KnownLIDForPN(ctx, to)
	if err != nil {
		g.logger.Warn("gateway: known lid lookup failed", "chat", to.String(), "err", err)
		return to
	}
	if !found {
		return to
	}
	return lid
}

func dedupeKeyFor(cmd amqp.GatewaySendCommand) string {
	switch cmd.Kind {
	case "revoke":
		return fmt.Sprintf("%s:revoke:%s", cmd.MessageID, cmd.TargetProviderMessageID)
	case "edit":
		h := fnv.New32a()
		_, _ = h.Write([]byte(cmd.Text))
		return fmt.Sprintf("%s:edit:%s:%08x", cmd.MessageID, cmd.TargetProviderMessageID, h.Sum32())
	case "reaction":
		h := fnv.New32a()
		_, _ = h.Write([]byte(cmd.Emoji))
		return fmt.Sprintf("%s:reaction:%s:%08x", cmd.MessageID, cmd.TargetProviderMessageID, h.Sum32())
	default:
		return cmd.MessageID
	}
}

func (g *gateway) publishSendFailure(ctx context.Context, cmd amqp.GatewaySendCommand, providerID string, cause error) error {
	g.logger.Error("gateway: send failed", "message_id", cmd.MessageID, "channel_id", cmd.ChannelID, "error", cause)

	if err := g.publisher.PublishStatus(ctx, mapper.StatusEvent{
		ProviderMessageID: providerID,
		OpaqueMessageID:   cmd.MessageID,
		TenantID:          cmd.TenantID,
		Status:            "failed",
		Timestamp:         strconv.FormatInt(time.Now().Unix(), 10),
		Error: &mapper.StatusError{
			Code:   sendFailureCode(cause, cmd.Type),
			Reason: cause.Error(),
		},
	}); err != nil {
		return fmt.Errorf("gateway: publish failed status %s: %w", cmd.MessageID, err)
	}
	return nil
}

const (
	sendFailureCodeGeneric                = "gateway_send_error"
	sendFailureCodeSessionMissing         = "session_missing"
	sendFailureCodeSessionDown            = "session_down"
	sendFailureCodeRecipientNotOnWhatsApp = "recipient_not_on_whatsapp"
	sendFailureCodeInteractiveRejected    = "interactive_rejected"
)

func sendFailureCode(err error, cmdType string) string {
	switch {
	case errors.Is(err, session.ErrNoSession):
		return sendFailureCodeSessionMissing
	case errors.Is(err, session.ErrSocketDown):
		return sendFailureCodeSessionDown
	case errors.Is(err, whatsmeow.ErrRecipientNotOnWhatsApp):
		return sendFailureCodeRecipientNotOnWhatsApp
	case errors.Is(err, mapper.ErrInteractiveInvalid):
		return sendFailureCodeInteractiveRejected
	case errors.Is(err, whatsmeow.ErrServerReturnedError) && (cmdType == "list" || cmdType == "buttons") && strings.HasSuffix(err.Error(), " 479"):
		return sendFailureCodeInteractiveRejected
	default:
		return sendFailureCodeGeneric
	}
}

func (g *gateway) waClientFor(channelID string) (session.WAClient, error) {
	return g.manager.Client(channelID)
}

func (g *gateway) ensureChannelConnected(ctx context.Context, channelID string) error {
	err := g.manager.EnsureConnected(channelID)
	if !errors.Is(err, session.ErrNoSession) {
		return err
	}

	cs, found, lookupErr := g.registry.Get(ctx, channelID)
	if lookupErr != nil {
		return fmt.Errorf("gateway: lookup stored session %s: %w", channelID, lookupErr)
	}
	if !found {
		return fmt.Errorf("gateway: channel %s is not paired: %w", channelID, err)
	}

	jid, parseErr := types.ParseJID(cs.JID)
	if parseErr != nil {
		return fmt.Errorf("gateway: parse stored jid for %s: %w", channelID, parseErr)
	}

	g.logger.Info("gateway: resuming channel on demand", "channel_id", channelID, "jid", cs.JID)
	g.setTenant(channelID, cs.TenantID)
	g.settings.Set(channelID, cs.Settings)

	if resumeErr := g.manager.Resume(ctx, channelID, jid, cs.ImportingHistory); resumeErr != nil {
		return resumeErr
	}
	g.attachCalls(channelID)
	return g.manager.EnsureConnected(channelID)
}

func (g *gateway) handleSessionEvent(channelID string, evt any) bool {
	if reason, dead := callsAreDead(evt); dead {
		g.calls.AbortChannel(g.workCtx, channelID, reason)
	}

	if g.ignoredByListenGroups(channelID, evt) {
		return true
	}

	switch e := evt.(type) {
	case *events.Message:
		if notif := historyNotification(e); notif != nil && g.acceptHistory(channelID, notif) {
			return true
		}
		return g.handleInboundMessage(channelID, e)
	case *events.Receipt:
		g.handleReceipt(channelID, e)
	case *events.MediaRetry:
		g.mediaRetries.deliver(channelID, e)
	case *events.GroupInfo:
		g.handleGroupInfo(channelID, e)
	case *events.LoggedOut:
		if _, already := g.loggedOut.LoadOrStore(channelID, struct{}{}); !already {
			g.publishChannelStatus(channelID, "disconnected", reasonDeviceLoggedOut)
		}
		g.forgetChannel(g.workCtx, channelID)
	case *events.CallOffer, *events.CallAccept, *events.CallPreAccept, *events.CallTerminate,
		*events.CallReject, *events.CallOfferNotice, *events.UnknownCallEvent:
		g.handleCallSignal(channelID, e)
	default:
		g.handleConnectionEvent(channelID, evt)
	}
	return true
}

func (g *gateway) handleCallSignal(channelID string, evt any) {
	switch e := evt.(type) {
	case *events.CallOffer:
		g.logger.Info("gateway: call offer received", "channel_id", channelID, "call_id", e.CallID, "from", e.From.String())
	case *events.CallAccept:
		g.logger.Info("gateway: call accept received", "channel_id", channelID, "call_id", e.CallID, "from", e.From.String())
	case *events.CallPreAccept:
		g.logger.Info("gateway: call pre-accept received", "channel_id", channelID, "call_id", e.CallID, "from", e.From.String())
	case *events.CallTerminate:
		g.logger.Info("gateway: call terminate received", "channel_id", channelID, "call_id", e.CallID, "from", e.From.String(), "reason", e.Reason)
	case *events.CallReject:
		g.logger.Info("gateway: call reject received", "channel_id", channelID, "call_id", e.CallID, "from", e.From.String())
	case *events.CallOfferNotice:
		g.logger.Info("gateway: call offer notice received", "channel_id", channelID, "call_id", e.CallID, "from", e.From.String(), "media", e.Media, "type", e.Type)
	case *events.UnknownCallEvent:
		tags := make([]string, 0, 2)
		for _, child := range e.Node.GetChildren() {
			tags = append(tags, child.Tag)
		}
		g.logger.Info("gateway: unknown call event received", "channel_id", channelID, "tag", e.Node.Tag, "children", tags, "attrs", e.Node.Attrs)
	}
}

func callsAreDead(evt any) (reason string, dead bool) {
	switch evt.(type) {
	case *events.LoggedOut:
		return "logged_out", true
	case *events.StreamReplaced:
		return "stream_replaced", true
	case *events.ClientOutdated:
		return "client_outdated", true
	case *events.ConnectFailure:
		return "connect_failure", true
	default:
		return "", false
	}
}

func (g *gateway) handleConnectionEvent(channelID string, evt any) {
	switch e := evt.(type) {
	case *events.Connected:
		g.logger.Info("gateway: channel socket connected", "channel_id", channelID)
		g.publishChannelStatus(channelID, "connected", "")
		g.refreshSIP()
	case *events.Disconnected:
		if _, gone := g.loggedOut.Load(channelID); gone {
			return
		}
		g.logger.Warn("gateway: channel socket disconnected, auto-reconnect running", "channel_id", channelID)
		g.publishChannelStatus(channelID, "disconnected", "socket disconnected")
		g.refreshSIP()
	case *events.KeepAliveTimeout:
		g.logger.Warn("gateway: channel keepalive timed out",
			"channel_id", channelID,
			"error_count", e.ErrorCount,
			"last_success", e.LastSuccess)
	case *events.KeepAliveRestored:
		g.logger.Info("gateway: channel keepalive restored", "channel_id", channelID)
	case *events.StreamReplaced:
		g.logger.Error("gateway: channel session replaced by another connection", "channel_id", channelID)
		g.publishChannelStatus(channelID, "error", "session replaced by another connection")
	case *events.TemporaryBan:
		g.logger.Error("gateway: channel temporarily banned", "channel_id", channelID, "code", e.Code.String(), "expire", e.Expire)
		g.publishChannelStatus(channelID, "error", fmt.Sprintf("temporarily banned (%s), expires in %s", e.Code.String(), e.Expire))
	case *events.ClientOutdated:
		g.logger.Error("gateway: whatsmeow client outdated, whatsapp refused the connection", "channel_id", channelID)
		g.publishChannelStatus(channelID, "error", "whatsapp client version outdated")
	case *events.ConnectFailure:
		g.logger.Error("gateway: channel connect failure", "channel_id", channelID, "reason", e.Reason.String(), "message", e.Message)
		g.publishChannelStatus(channelID, "error", fmt.Sprintf("connect failure: %s %s", e.Reason.String(), e.Message))
	case *events.StreamError:
		g.logger.Error("gateway: channel stream error", "channel_id", channelID, "code", e.Code)
		g.publishChannelStatus(channelID, "error", fmt.Sprintf("stream error %s", e.Code))
	}
}

func phoneFromJID(jid *types.JID) string {
	if jid == nil {
		return ""
	}
	return jid.User
}

func (g *gateway) connectedIdentity(ctx context.Context, channelID string) (phone, displayName string, picture *avatar.Picture) {
	client, err := g.waClientFor(channelID)
	if err != nil {
		g.logger.Warn("gateway: resolve client for connected identity", "channel_id", channelID, "error", err)
		return "", "", nil
	}

	jid := client.DeviceJID()
	phone = phoneFromJID(jid)
	displayName = client.DisplayName()
	if jid != nil {
		picture = g.channelAvatars(channelID).For(ctx, *jid)
	}
	return phone, displayName, picture
}

func (g *gateway) publishChannelStatus(channelID, status, reason string) {
	tenantID := g.tenantFor(channelID)
	if tenantID == "" {
		g.logger.Info("gateway: status of a forgotten channel not published", "channel_id", channelID, "status", status, "reason", reason)
		return
	}
	event := amqp.ChannelStatusEvent{
		TenantID:  tenantID,
		ChannelID: channelID,
		Status:    status,
		Reason:    reason,
	}
	if status == "connected" {
		event.PhoneNumber, event.DisplayName, event.ProfilePicture = g.connectedIdentity(g.workCtx, channelID)
	}
	if err := g.publisher.PublishChannelStatus(g.workCtx, event); err != nil {
		g.logger.Error("gateway: publish channel.status", "channel_id", channelID, "status", status, "error", err)
	}
}

func (g *gateway) handleInboundMessage(channelID string, evt *events.Message) bool {
	g.logger.Info("gateway: inbound event received",
		"channel_id", channelID,
		"message_id", evt.Info.ID,
		"from", evt.Info.Sender.String(),
		"push_name", evt.Info.PushName,
		"from_me", evt.Info.IsFromMe)

	p, err := encodePending(channelID, g.tenantFor(channelID), evt)
	if err == nil {
		err = g.pending.SavePendingInbound(g.workCtx, p, time.Now().Add(liveInboundGrace))
	}
	if err != nil {
		g.logger.Error("gateway: keep inbound event, leaving it unacknowledged for WhatsApp to deliver again",
			"channel_id", channelID, "message_id", evt.Info.ID, "error", err)
		return false
	}

	g.lanes.run(channelID, func() { g.settlePendingInbound(p, evt, g.buildLiveInbound) })
	return true
}

func (g *gateway) buildLiveInbound(channelID string, evt *events.Message) (mapper.InboundEvent, error) {
	client, err := g.waClientFor(channelID)
	if err != nil {
		return mapper.InboundEvent{}, fmt.Errorf("gateway: resolve client for inbound event: %w", err)
	}
	return g.buildInbound(channelID, evt, client, client)
}

func (g *gateway) buildInbound(channelID string, evt *events.Message, client session.WAClient, dl mapper.Downloader) (mapper.InboundEvent, error) {
	return mapper.BuildInbound(g.workCtx, mapper.InboundDeps{
		Downloader: dl,
		Resolver:   client,
		Media:      g.mediaStore,
		Avatars:    g.channelAvatars(channelID),
		Groups:     g.channelGroups(channelID),
		Secrets:    client,
		ChannelID:  channelID,
		TenantID:   g.tenantFor(channelID),
	}, evt)
}

func (g *gateway) publishInbound(channelID string, inbound mapper.InboundEvent) error {
	routingKey := amqp.InboundRoutingKey
	publish := g.publisher.PublishInbound
	if inbound.Group != nil {
		routingKey = amqp.GroupInboundRoutingKey
		publish = g.publisher.PublishGroupInbound
	}

	if err := publish(g.workCtx, inbound); err != nil {
		return err
	}

	g.logger.Info("gateway: inbound event published to sender.events",
		"channel_id", channelID,
		"message_id", inbound.ProviderMessageID,
		"tenant_id", g.tenantFor(channelID),
		"routing_key", routingKey)
	return nil
}

func (g *gateway) handleReceipt(channelID string, evt *events.Receipt) {
	deps := mapper.GroupStatusDeps{ChannelID: channelID, TenantID: g.tenantFor(channelID)}
	if group := mapper.BuildGroupStatus(deps, evt); group != nil {
		if err := g.publisher.PublishGroupStatus(g.workCtx, group); err != nil {
			g.logger.Error("gateway: publish group status event", "channel_id", channelID, "error", err)
		}
		return
	}

	for _, status := range mapper.BuildStatus(evt) {
		if err := g.publisher.PublishStatus(g.workCtx, status); err != nil {
			g.logger.Error("gateway: publish status event", "channel_id", channelID, "error", err)
		}
	}
}

func (g *gateway) setTenant(channelID, tenantID string) {
	g.tenantMu.Lock()
	g.tenantByChannel[channelID] = tenantID
	g.tenantMu.Unlock()
}

func (g *gateway) tenantFor(channelID string) string {
	g.tenantMu.RLock()
	defer g.tenantMu.RUnlock()
	return g.tenantByChannel[channelID]
}

func (g *gateway) forgetChannel(ctx context.Context, channelID string) {
	g.clearTenant(channelID)
	g.settings.Clear(channelID)
	g.refreshSIP()
	if err := g.registry.Delete(ctx, channelID); err != nil {
		g.logger.Error("gateway: delete the channel session", "channel_id", channelID, "error", err)
	}
}

func (g *gateway) clearTenant(channelID string) {
	g.tenantMu.Lock()
	delete(g.tenantByChannel, channelID)
	g.tenantMu.Unlock()
}

func NewWAClientFactory(container *sqlstore.Container, waLogger waLog.Logger, slogger *slog.Logger) session.ClientFactory {
	return func(channelID string, jid *types.JID) (session.WAClient, error) {
		device, err := store.DeviceFor(context.Background(), container, jid)
		if err != nil {
			return nil, fmt.Errorf("gateway: resolve device for channel %s: %w", channelID, err)
		}
		if device == nil {
			return nil, fmt.Errorf("gateway: no stored device for channel %s (jid %s)", channelID, jid)
		}
		return session.NewWAClient(channelID, device, waLogger, slogger), nil
	}
}

const (
	groupPhotoFetchTimeout = 20 * time.Second
	maxGroupPhotoBytes     = 8 << 20
)

var groupPhotoHTTPClient = &http.Client{Timeout: groupPhotoFetchTimeout}

func fetchMediaURL(ctx context.Context, url string) ([]byte, error) {
	return fetchURL(ctx, http.DefaultClient, url, nil)
}

func fetchGroupPhoto(ctx context.Context, url string) ([]byte, error) {
	limit := int64(maxGroupPhotoBytes)
	return fetchURL(ctx, groupPhotoHTTPClient, url, &limit)
}

func fetchURL(ctx context.Context, client *http.Client, url string, limit *int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("gateway: build media fetch request: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("gateway: fetch media %s: %w", url, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("gateway: fetch media %s: unexpected status %d", url, resp.StatusCode)
	}

	var body io.Reader = resp.Body
	if limit != nil {
		body = io.LimitReader(resp.Body, *limit+1)
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return nil, fmt.Errorf("gateway: read media %s: %w", url, err)
	}
	if limit != nil && int64(len(data)) > *limit {
		return nil, fmt.Errorf("gateway: media %s exceeds %d bytes", url, *limit)
	}
	return data, nil
}
