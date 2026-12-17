package call

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/whatsmeow/types"

	"github.com/w3nder/whatsmeow-gateway/internal/audiolevel"
	"github.com/w3nder/whatsmeow-gateway/internal/avatar"
	"github.com/w3nder/whatsmeow-gateway/internal/senderid"
)

type Publisher interface {
	PublishCall(ctx context.Context, evt Event) error
	PublishInbound(ctx context.Context, evt InboundCallEvent) error
}

type Identity struct {
	PhoneNumberID string
	TenantID      string
}

type Options struct {
	TmpDir   string
	Record   bool
	Now      func() time.Time
	Settings SettingsSource
	Replier  AutoReplier

	ReplyTimeout time.Duration

	// DisableAutoGain desliga o nivelador da voz do cliente (SIPBRIDGE_AUTOGAIN=0).
	DisableAutoGain bool
}

type SIPBridge interface {
	Inbound(t *Tracked)
	Answered(t *Tracked)
	StateChanged(t *Tracked, phase Phase)
	Ended(t *Tracked, reason string)
}

type Manager struct {
	sip            SIPBridge
	pub            Publisher
	store          RecordingStore
	identity       func(channelID string) Identity
	senderResolver func(channelID string) senderid.Resolver
	avatars        func(channelID string) AvatarSource
	opts           Options
	log            *slog.Logger
	registry       *Registry
	cooldown       *Cooldown

	uploadWG sync.WaitGroup
	replyWG  sync.WaitGroup
}

func NewManager(
	pub Publisher,
	store RecordingStore,
	identity func(channelID string) Identity,
	senderResolver func(channelID string) senderid.Resolver,
	avatars func(channelID string) AvatarSource,
	opts Options,
	log *slog.Logger,
) *Manager {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Manager{
		pub:            pub,
		store:          store,
		identity:       identity,
		senderResolver: senderResolver,
		avatars:        avatars,
		opts:           opts,
		log:            log,
		registry:       NewRegistry(),
		cooldown:       NewCooldown(CallRejectMessageCooldown, opts.Now),
	}
}

func (m *Manager) UseSIP(bridge SIPBridge) {
	m.sip = bridge
}

func (m *Manager) routesToSIP(channelID string) bool {
	return m.sip != nil && m.settingsFor(channelID).SIPTrunk
}

func (m *Manager) Attach(channelID string, caller Caller) {
	if caller == nil {
		return
	}

	caller.OnIncomingCall(func(lc LiveCall) {
		if m.declines(channelID, lc) {
			return
		}
		if m.routesToSIP(channelID) {
			t := m.track(channelID, lc, DirectionInbound, m.opts.Record, HandlerSIP)
			m.publishInbound(t)
			m.publish(m.event(t, EventIncoming))
			m.sip.Inbound(t)
			m.flushEarlyEnd(t)
			return
		}
		t := m.Track(channelID, lc, DirectionInbound, m.opts.Record)
		m.publishInbound(t)
		m.publish(m.event(t, EventIncoming))
		m.flushEarlyEnd(t)
	})
}

func (m *Manager) DialSIP(ctx context.Context, channelID string, caller Caller, target string, bind func(*Tracked)) (*Tracked, error) {
	lc, err := caller.Call(ctx, target, false)
	if err != nil {
		return nil, err
	}
	t := m.track(channelID, lc, DirectionOutbound, m.opts.Record, HandlerSIP)
	m.publishInbound(t)
	m.publish(m.event(t, EventRinging))
	bind(t)
	m.flushEarlyEnd(t)
	return t, nil
}

func (m *Manager) Get(channelID, callID string) (*Tracked, bool) {
	return m.registry.Get(channelID, callID)
}

func (m *Manager) Track(channelID string, lc LiveCall, direction string, record bool) *Tracked {
	return m.track(channelID, lc, direction, record, "")
}

func (m *Manager) track(channelID string, lc LiveCall, direction string, record bool, handler string) *Tracked {
	var endedEarly atomic.Pointer[string]
	lc.OnEnd(func(reason string) { endedEarly.Store(&reason) })

	peer := lc.Peer()
	peerJID := m.parsePeerJID(channelID, peer)
	senderLid, senderPn := m.resolveSenderIdentity(channelID, peerJID)

	var picture *avatar.Picture
	if direction == DirectionInbound && (senderLid != "" || senderPn != "") {
		picture = m.resolveProfilePicture(channelID, peerJID)
	}

	var recorder *Recorder
	if record {
		recorder = NewRecorder(m.opts.TmpDir, channelID, lc.ID())
	}

	t := &Tracked{
		CallID:    lc.ID(),
		ChannelID: channelID,
		Direction: direction,
		Handler:   handler,
		Peer:      peer,
		SenderLid: senderLid,
		SenderPn:  senderPn,

		ProfilePicture: picture,

		IsVideo:   lc.IsVideo(),
		Live:      lc,
		Recorder:  recorder,
		outbound:  newOutboundAudio(recorder),
		StartedAt: m.opts.Now(),
	}

	t.outbound.meter = &t.opLevel // antes do Play: a leitura roda em outra goroutine
	if err := lc.Play(t.outbound); err != nil {
		m.log.Error("call: subscribe outbound audio",
			"channel_id", channelID, "call_id", t.CallID, "error", err)
	}

	if !m.opts.DisableAutoGain {
		t.leveler = audiolevel.NewLeveler(SampleRate)
	}

	lc.Receive(func(frame []float32) {
		t.peerIn.Add(frame)
		if t.leveler != nil {
			// o quadro de lc.Receive é compartilhado: nivela uma cópia
			frame = t.leveler.Process(frame)
		}
		t.peerOut.Add(frame)
		if t.Recorder != nil {
			t.Recorder.WritePeerAudio(frame)
		}
		if s := t.currentStream(); s != nil {
			s.receiveAudio(frame)
		}
	})
	lc.ReceiveVideo(func(accessUnit []byte) {
		if t.Recorder != nil {
			t.Recorder.WriteVideo(accessUnit)
		}
		if s := t.currentStream(); s != nil {
			s.receiveVideo(accessUnit)
		}
	})

	m.registry.Insert(t)
	m.subscribe(t, lc)

	m.log.Info("call: tracking",
		"channel_id", t.ChannelID, "call_id", t.CallID, "direction", t.Direction, "is_video", t.IsVideo)

	t.earlyEnd = endedEarly.Load()
	return t
}

func (m *Manager) flushEarlyEnd(t *Tracked) {
	if t.earlyEnd == nil {
		return
	}
	m.log.Warn("call: ended before tracking finished wiring it up",
		"channel_id", t.ChannelID, "call_id", t.CallID, "reason", *t.earlyEnd)
	m.end(context.Background(), t, *t.earlyEnd)
}

func (m *Manager) parsePeerJID(channelID, peer string) types.JID {
	jid, err := types.ParseJID(peer)
	if err != nil {
		m.log.Warn("call: peer is not a parseable JID", "channel_id", channelID, "peer", peer, "error", err)
		return types.JID{}
	}
	return jid
}

func (m *Manager) resolveSenderIdentity(channelID string, jid types.JID) (senderLid, senderPn string) {
	var resolver senderid.Resolver
	if m.senderResolver != nil {
		resolver = m.senderResolver(channelID)
	}

	return senderid.Resolve(context.Background(), resolver, jid, types.JID{})
}

func (m *Manager) resolveProfilePicture(channelID string, jid types.JID) *avatar.Picture {
	if m.avatars == nil {
		return nil
	}
	source := m.avatars(channelID)
	if source == nil {
		return nil
	}
	return source.For(context.Background(), jid)
}

func (m *Manager) subscribe(t *Tracked, lc LiveCall) {
	lc.OnReady(func() {
		m.markAnswered(t)
		m.publish(m.event(t, EventAccepted))
		m.notifySIPAnswered(t)
	})

	lc.OnPeerAccept(func() {
		m.markAnswered(t)
		m.publish(m.event(t, EventAccepted))
		m.notifySIPAnswered(t)
	})

	lc.OnEnd(func(reason string) {
		m.end(context.Background(), t, reason)
	})

	lc.OnStateChange(func(phase Phase) {
		evt := m.event(t, EventState)
		evt.State = phase.String()
		m.publish(evt)
		if t.Handler == HandlerSIP && m.sip != nil {
			m.sip.StateChanged(t, phase)
		}
	})

	lc.OnMuteState(func(muted bool) {
		evt := m.event(t, EventState)
		evt.Muted = &muted
		m.publish(evt)
	})

	lc.OnVideoState(func(state VideoState) {
		evt := m.event(t, EventVideo)
		evt.Video = &EventVideoState{
			Active:      state.Active,
			Upgrade:     state.Upgrade,
			Orientation: state.Orientation,
		}
		m.publish(evt)
	})

	lc.OnReaction(func(r Reaction) {
		evt := m.event(t, EventReactionType)
		evt.Reaction = &EventReaction{Emoji: r.Emoji, Sender: r.Sender, Removed: r.Removed}
		m.publish(evt)
	})

	lc.OnGroupState(func(state GroupState) {
		evt := m.event(t, EventGroupState)
		evt.Group = &state
		m.publish(evt)
	})

	lc.OnWaitingRoomState(func(state WaitingRoom) {
		evt := m.event(t, EventWaitingRoom)
		evt.WaitingRoom = &state
		m.publish(evt)
	})

	lc.OnHandRaise(func(state HandState) {
		evt := m.event(t, EventHand)
		evt.Hand = &state
		m.publish(evt)
	})

	lc.OnScreenShare(func(state ScreenShare) {
		evt := m.event(t, EventScreenShare)
		evt.ScreenShare = &state
		m.publish(evt)
	})

	lc.OnVideoKeyframeRequest(func() {
		if s := t.currentStream(); s != nil {
			s.requestKeyframe()
		}
	})
}

func (m *Manager) notifySIPAnswered(t *Tracked) {
	if t.Handler == HandlerSIP && m.sip != nil {
		m.sip.Answered(t)
	}
}

func (m *Manager) markAnswered(t *Tracked) {
	t.acceptOnce.Do(func() {
		t.AnsweredAt = m.opts.Now()
	})
}

func (m *Manager) AbortChannel(ctx context.Context, channelID, reason string) {
	for _, t := range m.registry.TakeChannel(channelID) {
		m.finish(ctx, t, reason)
	}
}

func (m *Manager) AbortAll(ctx context.Context, reason string) {
	for _, channelID := range m.registry.Channels() {
		m.AbortChannel(ctx, channelID, reason)
	}
}

func (m *Manager) end(ctx context.Context, t *Tracked, reason string) {
	if !m.registry.Remove(t.ChannelID, t.CallID) {
		return
	}
	m.finish(ctx, t, reason)
}

func (m *Manager) finish(ctx context.Context, t *Tracked, reason string) {
	t.endOnce.Do(func() {
		if s := t.finishStream(); s != nil {
			s.close()
		}
		_ = t.outbound.Close()
		logOperatorAudioStats(m.log, t.CallID, t.outbound.Stats())

		evt := m.event(t, EventEnded)
		normalized, known := NormalizeEndReason(reason, t.Direction, !t.AnsweredAt.IsZero())
		evt.Reason = normalized
		if reason != normalized {
			evt.RawReason = reason
		}
		if !known {
			m.log.Warn("call: unmapped end reason",
				"channel_id", t.ChannelID, "call_id", t.CallID, "reason", reason)
		}
		if !t.AnsweredAt.IsZero() {
			evt.Duration = int(m.opts.Now().Sub(t.AnsweredAt).Seconds())
		}

		m.publish(evt)
		m.logLevels(t, reason)

		if t.Handler == HandlerSIP && m.sip != nil {
			m.sip.Ended(t, reason)
		}

		if t.Recorder != nil {
			m.uploadRecording(ctx, t)
		}
	})
}

func (m *Manager) uploadRecording(ctx context.Context, t *Tracked) {
	uploadCtx := context.WithoutCancel(ctx)

	m.uploadWG.Add(1)
	go func() {
		defer m.uploadWG.Done()

		rec, err := t.Recorder.Finish(uploadCtx, m.store)
		if rec.Audio != nil || rec.Video != nil {
			evt := m.event(t, EventRecording)
			evt.Media, evt.VideoMedia = rec.Audio, rec.Video
			evt.PeerMedia, evt.OperatorMedia = rec.PeerAudio, rec.OperatorAudio
			m.publish(evt)
		}

		if err != nil {
			m.log.Error("call: recording upload failed",
				"channel_id", t.ChannelID, "call_id", t.CallID, "error", err)
			failure := m.event(t, EventCommandFailed)
			failure.Error = &EventError{Code: CodeRecordingUploadFailed, Reason: err.Error()}
			m.publish(failure)
		}
	}()
}

func (m *Manager) WaitForRecordings(timeout time.Duration) {
	if !waitGroupWithin(&m.uploadWG, timeout) {
		m.log.Error("call: shutdown timed out waiting for recording uploads", "timeout", timeout)
	}
}

func (m *Manager) event(t *Tracked, eventType string) Event {
	id := m.identity(t.ChannelID)
	return Event{
		PhoneNumberID: id.PhoneNumberID,
		TenantID:      id.TenantID,
		ChannelID:     t.ChannelID,
		CallID:        t.CallID,
		From:          senderid.From(t.SenderLid, t.SenderPn),
		SenderLid:     t.SenderLid,
		SenderPn:      t.SenderPn,
		Direction:     t.Direction,
		Handler:       t.Handler,
		Type:          eventType,
		Timestamp:     strconv.FormatInt(m.opts.Now().Unix(), 10),
		IsVideo:       t.IsVideo,
	}
}

func (m *Manager) publishInbound(t *Tracked) {
	m.publishInboundEvent(t.ChannelID, t.CallID, func() InboundCallEvent {
		fromMe := t.Direction == DirectionOutbound
		evt := NewInboundCallEvent(m.identity(t.ChannelID), t.ChannelID, t.CallID, t.SenderLid, t.SenderPn, t.Direction, fromMe, t.IsVideo,
			strconv.FormatInt(m.opts.Now().Unix(), 10), t.ProfilePicture)
		evt.Handler = t.Handler
		return evt
	})
}

func (m *Manager) publishInboundEvent(channelID, callID string, build func() InboundCallEvent) {
	defer func() {
		if r := recover(); r != nil {
			m.log.Error("call: panic while publishing inbound call event",
				"channel_id", channelID, "call_id", callID, "panic", r)
		}
	}()

	evt := build()

	if err := m.pub.PublishInbound(context.Background(), evt); err != nil {
		m.log.Error("call: publish inbound call event",
			"channel_id", channelID, "call_id", callID, "error", err)
		return
	}

	m.log.Info("call: inbound call event published", "channel_id", channelID, "call_id", callID)
}

func (m *Manager) publish(evt Event) {
	defer func() {
		if r := recover(); r != nil {
			m.log.Error("call: panic while publishing call event",
				"channel_id", evt.ChannelID, "call_id", evt.CallID, "type", evt.Type, "panic", r)
		}
	}()

	if err := m.pub.PublishCall(context.Background(), evt); err != nil {
		m.log.Error("call: publish call event",
			"channel_id", evt.ChannelID, "call_id", evt.CallID, "type", evt.Type, "error", err)
		return
	}

	level := slog.LevelInfo
	if evt.Type == EventState || evt.Type == EventVideo {
		level = slog.LevelDebug
	}
	m.log.Log(context.Background(), level, "call: event published",
		"channel_id", evt.ChannelID, "call_id", evt.CallID, "type", evt.Type)
}

// logLevels registra os níveis de áudio no fim da ligação; sem_audio=true
// quando a voz do cliente não teve sinal (RMS <= -90 dBFS).
func (m *Manager) logLevels(t *Tracked, reason string) {
	gain := 0.0
	if t.leveler != nil {
		gain = t.leveler.GainDB()
	}
	m.log.Info("call: audio levels",
		"channel_id", t.ChannelID, "call_id", t.CallID, "reason", reason,
		"peer_in_rms_dbfs", t.peerIn.RMSDBFS(), "peer_in_peak_dbfs", t.peerIn.PeakDBFS(),
		"peer_out_rms_dbfs", t.peerOut.RMSDBFS(), "peer_out_peak_dbfs", t.peerOut.PeakDBFS(),
		"op_rms_dbfs", t.opLevel.RMSDBFS(), "op_sem_audio", t.opLevel.Silent(),
		"autogain", t.leveler != nil, "gain_db", gain,
		"sem_audio", t.peerIn.Silent())
}

func logOperatorAudioStats(log *slog.Logger, callID string, s OperatorAudioStats) {
	log.Info("call: operator audio stats",
		"call_id", callID,
		"frames", s.Frames,
		"zero_filled", s.ZeroFilled,
		"muted_frames", s.MutedFrames,
		"queue_drops", s.QueueDrops,
		"announcement_drops", s.AnnouncementDrops,
		"channel_drops", s.ChannelDrops,
		"max_gap_ms", s.MaxGapMs,
		"within_limit", s.WithinLimit(),
	)
}
