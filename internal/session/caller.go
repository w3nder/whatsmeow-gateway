package session

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"

	voip "github.com/w3nder/whatsmeow-voip"
	"github.com/w3nder/whatsmeow-voip/engine"
	"github.com/w3nder/whatsmeow-voip/signaling"

	"github.com/w3nder/whatsmeow-gateway/internal/call"
)

var (
	_ call.Caller   = (*callerAdapter)(nil)
	_ call.LiveCall = (*liveCallAdapter)(nil)
)

const (
	callVideoStride    uint32 = 3000
	callVideoClockHz          = 90_000
	callAudioCapacity         = 8
	audioFrameInterval        = 60 * time.Millisecond
)

var (
	errCallNoMedia     = errors.New("session: call has no media session yet")
	errCallNotIncoming = errors.New("session: call is not an incoming offer")
	errCallNoUpgrade   = errors.New("session: no pending peer video request")
	errCallNoVideo     = errors.New("session: video is not active")
	errCallOrientation = errors.New("session: video orientation must be 0..3")
	errCallFinished    = errors.New("session: call already ended")
)

type callerAdapter struct {
	client   *voip.Client
	mu       sync.Mutex
	calls    map[string]*liveCallAdapter
	incoming func(call.LiveCall)
}

func newCallerAdapter(wa *whatsmeow.Client) (*callerAdapter, error) {
	client, err := voip.New(wa, voip.Options{})
	if err != nil {
		return nil, err
	}
	g := &callerAdapter{client: client, calls: make(map[string]*liveCallAdapter)}
	wa.AddEventHandler(g.handleEvent)
	return g, nil
}

func (g *callerAdapter) track(c *liveCallAdapter) {
	g.mu.Lock()
	g.calls[c.ID()] = c
	g.mu.Unlock()
}

func (g *callerAdapter) untrack(c *liveCallAdapter) {
	g.mu.Lock()
	if g.calls[c.ID()] == c {
		delete(g.calls, c.ID())
	}
	g.mu.Unlock()
}

func (g *callerAdapter) lookup(id string) *liveCallAdapter {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.calls[id]
}

func (g *callerAdapter) handleEvent(evt any) {
	incoming, ok := evt.(*signaling.IncomingCall)
	if !ok || incoming.Action == nil {
		return
	}
	if offer, ok := incoming.Action.(signaling.OfferAction); ok {
		g.mu.Lock()
		fn := g.incoming
		_, known := g.calls[offer.CallID]
		g.mu.Unlock()
		if fn == nil || known {
			return
		}
		c := newLiveCallAdapter(g, offer.IsVideo, offer.GroupJID != nil || incoming.Group != nil)
		c.id = offer.CallID
		c.peer = incoming.From.ToNonAD()
		c.incoming = incoming
		g.track(c)
		c.setPhase(call.PhaseRinging)
		fn(c)
		return
	}
	if c := g.lookup(incoming.Action.Identity().CallID); c != nil {
		c.handleSignal(incoming)
	}
}

func linkMedia(video bool) signaling.CallLinkMedia {
	if video {
		return signaling.CallLinkVideo
	}
	return signaling.CallLinkAudio
}

func parseGroupJID(group string) (types.JID, error) {
	group = strings.TrimSpace(group)
	if group != "" && !strings.Contains(group, "@") {
		group += "@" + types.GroupServer
	}
	jid, err := types.ParseJID(group)
	if err != nil || jid.Server != types.GroupServer || jid.User == "" {
		return types.JID{}, voip.ErrInvalidTarget
	}
	return jid, nil
}

func parseTargets(targets []string) ([]types.JID, error) {
	jids := make([]types.JID, 0, len(targets))
	for _, target := range targets {
		jid, err := voip.ParseTarget(target)
		if err != nil {
			return nil, err
		}
		jids = append(jids, jid)
	}
	return jids, nil
}

func (g *callerAdapter) start(c *liveCallAdapter, handle *voip.CallHandle, err error) (call.LiveCall, error) {
	if err != nil {
		c.release()
		return nil, err
	}
	c.id = handle.CallID()
	g.track(c)
	c.attach(handle)
	return c, nil
}

func (g *callerAdapter) Call(ctx context.Context, target string, video bool) (call.LiveCall, error) {
	peer, err := voip.ParseTarget(target)
	if err != nil {
		return nil, err
	}
	if peer.Server == types.GroupServer {
		return g.GroupCallByID(ctx, peer.String(), call.GroupOptions{Video: video})
	}
	c := newLiveCallAdapter(g, video, false)
	c.peer = peer
	handle, err := g.client.CallDirect(ctx, peer, c.options())
	return g.start(c, handle, err)
}

func (g *callerAdapter) GroupCall(ctx context.Context, targets []string, opts call.GroupOptions) (call.LiveCall, error) {
	jids, err := parseTargets(targets)
	if err != nil {
		return nil, err
	}
	groupOpts := voip.GroupCallOptions{}
	c := newLiveCallAdapter(g, opts.Video, true)
	if opts.GroupJID != "" {
		group, err := parseGroupJID(opts.GroupJID)
		if err != nil {
			c.release()
			return nil, err
		}
		groupOpts.GroupJID = &group
		groupOpts.ExcludeLocalUser = true
		c.peer = group
	}
	groupOpts.CallOptions = c.options()
	handle, err := g.client.GroupCall(ctx, jids, groupOpts)
	return g.start(c, handle, err)
}

func (g *callerAdapter) GroupCallByID(ctx context.Context, groupID string, opts call.GroupOptions) (call.LiveCall, error) {
	group, err := parseGroupJID(groupID)
	if err != nil {
		return nil, err
	}
	c := newLiveCallAdapter(g, opts.Video, true)
	c.peer = group
	handle, err := g.client.GroupBoundCall(ctx, group, c.options())
	return g.start(c, handle, err)
}

func (g *callerAdapter) CreateCallLink(ctx context.Context, video bool) (call.Link, error) {
	link, err := g.client.CreateCallLink(ctx, linkMedia(video))
	if err != nil {
		return call.Link{}, err
	}
	return call.Link{Token: link.Token, URL: link.URL(), Video: link.Media == signaling.CallLinkVideo}, nil
}

func (g *callerAdapter) PreviewCallLink(ctx context.Context, tokenOrURL string, video bool) (call.LinkPreview, error) {
	preview, err := g.client.PreviewCallLink(ctx, tokenOrURL, linkMedia(video))
	if err != nil {
		return call.LinkPreview{}, err
	}
	return call.LinkPreview{
		Token:            preview.Token,
		Video:            preview.Media == signaling.CallLinkVideo,
		ApprovalRequired: preview.WaitingRoomEnabled,
		IsAdmin:          preview.IsAdmin,
		Creator:          jidString(preview.Creator),
		CreatorPN:        optJIDString(preview.CreatorPN),
	}, nil
}

func (g *callerAdapter) JoinCallLink(ctx context.Context, tokenOrURL string, video bool) (call.LiveCall, error) {
	c := newLiveCallAdapter(g, video, true)
	handle, err := g.client.JoinCallLinkCall(ctx, tokenOrURL, linkMedia(video), c.options())
	return g.start(c, handle, err)
}

func (g *callerAdapter) OnIncomingCall(fn func(call.LiveCall)) {
	g.mu.Lock()
	g.incoming = fn
	g.mu.Unlock()
}

type liveCallCallbacks struct {
	ready       func()
	end         func(string)
	state       func(call.Phase)
	peerAccept  func()
	mute        func(bool)
	video       func(call.VideoState)
	reaction    func(call.Reaction)
	group       func(call.GroupState)
	waitingRoom func(call.WaitingRoom)
	hand        func(call.HandState)
	screen      func(call.ScreenShare)
	keyframe    func()
}

type liveCallAdapter struct {
	caller   *callerAdapter
	id       string
	peer     types.JID
	video    bool
	group    bool
	incoming *signaling.IncomingCall
	audio    *voip.PCMAudio
	ctx      context.Context
	cancel   context.CancelFunc
	endOnce  sync.Once

	mu        sync.Mutex
	cb        liveCallCallbacks
	handle    *voip.CallHandle
	videoPipe *voip.VideoPipe
	videoTS   uint32
	videoSink func([]byte)
	pumped    map[*voip.VideoPipe]struct{}
	upgrade   *engine.MediaVideoUpgradeToken
	phase     call.Phase
	ended     bool
	endReason string
}

func newLiveCallAdapter(caller *callerAdapter, video, group bool) *liveCallAdapter {
	ctx, cancel := context.WithCancel(context.Background())
	c := &liveCallAdapter{
		caller: caller,
		video:  video,
		group:  group,
		audio:  voip.NewPCMAudio(callAudioCapacity, callAudioCapacity),
		ctx:    ctx,
		cancel: cancel,
		pumped: make(map[*voip.VideoPipe]struct{}),
		phase:  call.PhaseIdle,
	}
	if video {
		c.videoPipe = voip.NewVideoPipe(callVideoStride, true)
	}
	return c
}

func (c *liveCallAdapter) options() voip.CallOptions {
	opts := voip.CallOptions{AudioSource: c.audio, AudioSink: c.audio}
	c.mu.Lock()
	pipe := c.videoPipe
	c.mu.Unlock()
	if pipe != nil {
		opts.VideoSource, opts.VideoSink = pipe, pipe
	}
	return opts
}

func (c *liveCallAdapter) release() {
	c.cancel()
	c.audio.Close()
	c.mu.Lock()
	pipe := c.videoPipe
	c.videoPipe = nil
	c.mu.Unlock()
	if pipe != nil {
		pipe.Close()
	}
}

func (c *liveCallAdapter) attach(handle *voip.CallHandle) {
	c.mu.Lock()
	c.handle = handle
	c.mu.Unlock()
	c.refreshPhase()
	go c.pumpEvents(handle)
	go func() {
		select {
		case <-handle.Ended():
			logMediaStats(c.ID(), handle.MediaStats())
			c.finish("")
		case <-c.ctx.Done():
			logMediaStats(c.ID(), handle.MediaStats())
		}
	}()
	c.startVideoPump()
}

func (c *liveCallAdapter) currentHandle() (*voip.CallHandle, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return nil, errCallFinished
	}
	if c.handle == nil {
		return nil, errCallNoMedia
	}
	return c.handle, nil
}

func (c *liveCallAdapter) pumpEvents(handle *voip.CallHandle) {
	events := handle.TakeEvents()
	if events == nil {
		return
	}
	for {
		event, err := events.Recv(c.ctx)
		if err != nil {
			return
		}
		c.onMediaEvent(handle, event)
		c.refreshPhase()
	}
}

func (c *liveCallAdapter) onMediaEvent(handle *voip.CallHandle, event engine.MediaEvent) {
	switch evt := event.(type) {
	case engine.MediaConnectedEvent:
		c.setPhase(call.PhaseActive)
		if fn := c.callbacks().ready; fn != nil {
			fn()
		}
	case engine.PeerVideoStateChangedEvent:
		if evt.UpgradeToken != nil {
			token := *evt.UpgradeToken
			c.mu.Lock()
			c.upgrade = &token
			c.mu.Unlock()
		}
		if fn := c.callbacks().video; fn != nil {
			fn(videoStateFrom(evt))
		}
	case engine.VideoKeyframeNeededEvent:
		if fn := c.callbacks().keyframe; fn != nil {
			fn()
		}
	case engine.GroupUpdatedEvent:
		if fn := c.callbacks().group; fn != nil && evt.Update != nil {
			fn(groupStateFrom(evt.Update, handle.GroupState()))
		}
	case engine.WaitingRoomUpdatedEvent:
		if fn := c.callbacks().waitingRoom; fn != nil && evt.Room != nil {
			phase, ok := handle.Phase()
			fn(waitingRoomFrom(evt.Room, ok && phase == signaling.CallPhaseWaitingRoom))
		}
	case engine.HandRaisedEvent:
		if fn := c.callbacks().hand; fn != nil {
			fn(call.HandState{Participant: jidString(evt.Participant), Raised: evt.Raised})
		}
	case engine.ScreenShareChangedEvent:
		if fn := c.callbacks().screen; fn != nil {
			fn(call.ScreenShare{
				Participant: jidString(evt.Participant),
				Active:      evt.ScreenShare.State == signaling.ScreenShareStarted,
				Version:     evt.ScreenShare.Version,
			})
		}
	case engine.ReactionEvent:
		if fn := c.callbacks().reaction; fn != nil {
			fn(reactionFrom(evt))
		}
	case engine.PeerMuteChangedEvent:
		if fn := c.callbacks().mute; fn != nil {
			fn(evt.Muted)
		}
	case engine.ClosedEvent:
		c.mu.Lock()
		if c.endReason == "" {
			c.endReason = evt.Reason.String()
		}
		c.mu.Unlock()
	}
}

func (c *liveCallAdapter) handleSignal(incoming *signaling.IncomingCall) {
	switch action := incoming.Action.(type) {
	case signaling.PreAcceptAction:
		c.setPhase(call.PhaseRinging)
	case signaling.AcceptAction:
		c.setPhase(call.PhaseConnecting)
		if fn := c.callbacks().peerAccept; fn != nil {
			fn()
		}
	case signaling.RejectAction:
		reason := "rejected"
		if action.Reason != nil && *action.Reason != "" {
			reason = *action.Reason
		}
		c.finish(reason)
	case signaling.TerminateAction:
		reason := "terminated"
		if action.Reason != nil && *action.Reason != "" {
			reason = *action.Reason
		}
		c.mu.Lock()
		hasHandle := c.handle != nil
		if c.endReason == "" {
			c.endReason = reason
		}
		c.mu.Unlock()
		if !hasHandle {
			c.finish(reason)
		}
	}
	c.refreshPhase()
}

func (c *liveCallAdapter) callbacks() liveCallCallbacks {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cb
}

func phaseFrom(p signaling.CallPhase) call.Phase {
	switch p {
	case signaling.CallPhaseCalling:
		return call.PhaseCalling
	case signaling.CallPhaseRinging:
		return call.PhaseRinging
	case signaling.CallPhaseWaitingRoom:
		return call.PhaseWaitingRoom
	case signaling.CallPhaseConnecting:
		return call.PhaseConnecting
	case signaling.CallPhaseActive:
		return call.PhaseActive
	case signaling.CallPhaseEnded:
		return call.PhaseEnded
	default:
		return call.PhaseIdle
	}
}

func (c *liveCallAdapter) refreshPhase() {
	c.mu.Lock()
	handle := c.handle
	c.mu.Unlock()
	if handle == nil {
		return
	}
	if p, ok := handle.Phase(); ok {
		c.setPhase(phaseFrom(p))
	}
}

func (c *liveCallAdapter) setPhase(phase call.Phase) {
	c.mu.Lock()
	if c.ended || c.phase == phase {
		c.mu.Unlock()
		return
	}
	c.phase = phase
	fn := c.cb.state
	c.mu.Unlock()
	if fn != nil {
		fn(phase)
	}
}

func (c *liveCallAdapter) finish(reason string) {
	c.endOnce.Do(func() {
		c.mu.Lock()
		c.ended = true
		c.phase = call.PhaseEnded
		if c.endReason == "" {
			c.endReason = reason
		}
		if c.endReason == "" {
			c.endReason = "ended"
		}
		final := c.endReason
		cb := c.cb
		c.mu.Unlock()
		c.release()
		c.caller.untrack(c)
		if cb.state != nil {
			cb.state(call.PhaseEnded)
		}
		if cb.end != nil {
			cb.end(final)
		}
	})
}

func (c *liveCallAdapter) ID() string {
	return c.id
}

func (c *liveCallAdapter) Peer() string {
	return jidString(c.peer)
}

func (c *liveCallAdapter) IsVideo() bool {
	if handle, err := c.currentHandle(); err == nil {
		return handle.IsVideo()
	}
	return c.video
}

func (c *liveCallAdapter) IsGroup() bool {
	if handle, err := c.currentHandle(); err == nil && handle.IsGroup() {
		return true
	}
	return c.group
}

func (c *liveCallAdapter) Answer() error {
	if c.incoming == nil {
		return errCallNotIncoming
	}
	c.mu.Lock()
	if c.ended {
		c.mu.Unlock()
		return errCallFinished
	}
	if c.handle != nil {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()
	c.setPhase(call.PhaseConnecting)
	handle, err := c.caller.client.Accept(c.ctx, c.incoming, voip.AcceptOptions{CallOptions: c.options(), LocalOnlyOnCancel: true})
	if err != nil {
		return err
	}
	c.attach(handle)
	return nil
}

func (c *liveCallAdapter) Reject() error {
	if c.incoming == nil {
		return errCallNotIncoming
	}
	err := c.caller.client.Reject(c.ctx, c.incoming)
	c.finish("rejected")
	return err
}

func (c *liveCallAdapter) Hangup() error {
	c.mu.Lock()
	handle := c.handle
	ended := c.ended
	c.mu.Unlock()
	if ended {
		return nil
	}
	if handle == nil {
		if c.incoming != nil {
			return c.Reject()
		}
		c.finish("hangup")
		return nil
	}
	term := handle.Terminate(c.ctx)
	c.finish("hangup")
	if term.Kind == voip.CallTerminationLocalOnly {
		return term.Err
	}
	return nil
}

func (c *liveCallAdapter) replaceVideoPipe(pipe *voip.VideoPipe) {
	c.mu.Lock()
	old := c.videoPipe
	c.videoPipe = pipe
	c.videoTS = 0
	c.mu.Unlock()
	if old != nil && old != pipe {
		old.Close()
	}
	c.startVideoPump()
}

func (c *liveCallAdapter) beginVideo(start func(*voip.CallHandle, *voip.VideoPipe) error) error {
	handle, err := c.currentHandle()
	if err != nil {
		return err
	}
	pipe := voip.NewVideoPipe(callVideoStride, true)
	if err := start(handle, pipe); err != nil {
		pipe.Close()
		return err
	}
	c.replaceVideoPipe(pipe)
	return nil
}

func (c *liveCallAdapter) StartVideo() error {
	return c.beginVideo(func(handle *voip.CallHandle, pipe *voip.VideoPipe) error {
		return handle.StartVideo(c.ctx, pipe, pipe)
	})
}

func (c *liveCallAdapter) AcceptVideo() error {
	c.mu.Lock()
	token := c.upgrade
	c.mu.Unlock()
	if token == nil {
		return errCallNoUpgrade
	}
	err := c.beginVideo(func(handle *voip.CallHandle, pipe *voip.VideoPipe) error {
		return handle.AcceptVideo(c.ctx, *token, pipe, pipe)
	})
	if err == nil {
		c.mu.Lock()
		c.upgrade = nil
		c.mu.Unlock()
	}
	return err
}

func (c *liveCallAdapter) StopVideo() error {
	handle, err := c.currentHandle()
	if err != nil {
		return err
	}
	return handle.StopVideo(c.ctx)
}

func (c *liveCallAdapter) SetVideoEnabled(enabled bool) error {
	if !enabled {
		return c.StopVideo()
	}
	return c.beginVideo(func(handle *voip.CallHandle, pipe *voip.VideoPipe) error {
		return handle.ResumeVideo(c.ctx, pipe, pipe)
	})
}

func (c *liveCallAdapter) SetVideoOrientation(orientation int) error {
	if orientation < 0 || orientation > 3 {
		return errCallOrientation
	}
	handle, err := c.currentHandle()
	if err != nil {
		return err
	}
	return handle.SetVideoOrientation(c.ctx, uint8(orientation))
}

func rtpTicks(duration time.Duration) uint32 {
	if duration <= 0 {
		return callVideoStride
	}
	return uint32((int64(duration)*callVideoClockHz + int64(time.Second)/2) / int64(time.Second))
}

func (c *liveCallAdapter) SendVideo(accessUnit []byte, duration time.Duration) error {
	c.mu.Lock()
	pipe := c.videoPipe
	ts := c.videoTS
	c.videoTS += rtpTicks(duration)
	c.mu.Unlock()
	if pipe == nil {
		return errCallNoVideo
	}
	return pipe.SendTimedAccessUnit(c.ctx, engine.TimedVideoFrame{Data: accessUnit, Timestamp: ts, CapturedAt: time.Now()})
}

func (c *liveCallAdapter) SendReaction(emoji string) error {
	handle, err := c.currentHandle()
	if err != nil {
		return err
	}
	return handle.SendReaction(emoji)
}

func (c *liveCallAdapter) SetHandRaised(raised bool) error {
	handle, err := c.currentHandle()
	if err != nil {
		return err
	}
	return handle.SetHandRaised(c.ctx, raised)
}

func (c *liveCallAdapter) StartScreenShare(id *uint32) error {
	handle, err := c.currentHandle()
	if err != nil {
		return err
	}
	return handle.StartScreenShare(c.ctx, id)
}

func (c *liveCallAdapter) StopScreenShare() error {
	handle, err := c.currentHandle()
	if err != nil {
		return err
	}
	return handle.StopScreenShare(c.ctx)
}

func (c *liveCallAdapter) withTarget(target string, apply func(*voip.CallHandle, types.JID) error) error {
	jid, err := voip.ParseTarget(target)
	if err != nil {
		return err
	}
	handle, err := c.currentHandle()
	if err != nil {
		return err
	}
	return apply(handle, jid)
}

func (c *liveCallAdapter) AddParticipant(ctx context.Context, target string) error {
	return c.withTarget(target, func(handle *voip.CallHandle, jid types.JID) error {
		return handle.InviteParticipant(ctx, jid)
	})
}

func (c *liveCallAdapter) RingParticipant(ctx context.Context, target string) error {
	return c.withTarget(target, func(handle *voip.CallHandle, jid types.JID) error {
		return handle.RingParticipant(ctx, jid)
	})
}

func (c *liveCallAdapter) SetApprovalRequired(ctx context.Context, enabled bool) error {
	handle, err := c.currentHandle()
	if err != nil {
		return err
	}
	return handle.SetApprovalRequired(ctx, enabled)
}

func (c *liveCallAdapter) AdmitParticipant(ctx context.Context, user string) error {
	return c.withTarget(user, func(handle *voip.CallHandle, jid types.JID) error {
		return handle.AdmitWaitingUser(ctx, jid)
	})
}

func (c *liveCallAdapter) DenyParticipant(ctx context.Context, user string) error {
	return c.withTarget(user, func(handle *voip.CallHandle, jid types.JID) error {
		return handle.DenyWaitingUser(ctx, jid)
	})
}

func (c *liveCallAdapter) Play(src io.ReadCloser) error {
	c.mu.Lock()
	if c.ended {
		c.mu.Unlock()
		src.Close()
		return errCallFinished
	}
	c.mu.Unlock()
	go func() {
		defer src.Close()
		ticker := time.NewTicker(audioFrameInterval)
		defer ticker.Stop()
		_ = voip.StreamPCM16(c.ctx, &pacedReader{r: src, tick: ticker.C, ctx: c.ctx}, c.audio)
	}()
	return nil
}

type pacedReader struct {
	r    io.Reader
	tick <-chan time.Time
	ctx  context.Context
	left int
}

func (p *pacedReader) Read(buf []byte) (int, error) {
	if p.left <= 0 {
		select {
		case <-p.tick:
		case <-p.ctx.Done():
			return 0, p.ctx.Err()
		}
		p.left = voip.WAFrameSamples * 2
	}
	if len(buf) > p.left {
		buf = buf[:p.left]
	}
	n, err := p.r.Read(buf)
	p.left -= n
	return n, err
}

func (c *liveCallAdapter) Receive(sink func(frame []float32)) {
	go func() {
		for {
			frame, err := c.audio.ReadFloat32(c.ctx)
			if err != nil {
				return
			}
			sink(frame)
		}
	}()
}

func (c *liveCallAdapter) ReceiveVideo(sink func(accessUnit []byte)) {
	c.mu.Lock()
	c.videoSink = sink
	c.mu.Unlock()
	c.startVideoPump()
}

func (c *liveCallAdapter) startVideoPump() {
	c.mu.Lock()
	pipe := c.videoPipe
	if pipe == nil || c.videoSink == nil || c.handle == nil {
		c.mu.Unlock()
		return
	}
	if _, ok := c.pumped[pipe]; ok {
		c.mu.Unlock()
		return
	}
	c.pumped[pipe] = struct{}{}
	c.mu.Unlock()
	go func() {
		defer func() {
			c.mu.Lock()
			delete(c.pumped, pipe)
			c.mu.Unlock()
		}()
		for {
			frame, err := pipe.Receive(c.ctx)
			if err != nil {
				return
			}
			c.mu.Lock()
			sink := c.videoSink
			c.mu.Unlock()
			if sink != nil {
				sink(frame.Data)
			}
		}
	}()
}

func (c *liveCallAdapter) setCallback(set func(*liveCallCallbacks)) {
	c.mu.Lock()
	set(&c.cb)
	c.mu.Unlock()
}

func (c *liveCallAdapter) OnReady(fn func()) {
	c.setCallback(func(cb *liveCallCallbacks) { cb.ready = fn })
}

func (c *liveCallAdapter) OnEnd(fn func(reason string)) {
	c.setCallback(func(cb *liveCallCallbacks) { cb.end = fn })
}

func (c *liveCallAdapter) OnStateChange(fn func(phase call.Phase)) {
	c.setCallback(func(cb *liveCallCallbacks) { cb.state = fn })
}

func (c *liveCallAdapter) OnPeerAccept(fn func()) {
	c.setCallback(func(cb *liveCallCallbacks) { cb.peerAccept = fn })
}

func (c *liveCallAdapter) OnMuteState(fn func(muted bool)) {
	c.setCallback(func(cb *liveCallCallbacks) { cb.mute = fn })
}

func (c *liveCallAdapter) OnVideoState(fn func(call.VideoState)) {
	c.setCallback(func(cb *liveCallCallbacks) { cb.video = fn })
}

func (c *liveCallAdapter) OnReaction(fn func(call.Reaction)) {
	c.setCallback(func(cb *liveCallCallbacks) { cb.reaction = fn })
}

func (c *liveCallAdapter) OnGroupState(fn func(call.GroupState)) {
	c.setCallback(func(cb *liveCallCallbacks) { cb.group = fn })
}

func (c *liveCallAdapter) OnWaitingRoomState(fn func(call.WaitingRoom)) {
	c.setCallback(func(cb *liveCallCallbacks) { cb.waitingRoom = fn })
}

func (c *liveCallAdapter) OnHandRaise(fn func(call.HandState)) {
	c.setCallback(func(cb *liveCallCallbacks) { cb.hand = fn })
}

func (c *liveCallAdapter) OnScreenShare(fn func(call.ScreenShare)) {
	c.setCallback(func(cb *liveCallCallbacks) { cb.screen = fn })
}

func (c *liveCallAdapter) OnVideoKeyframeRequest(fn func()) {
	c.setCallback(func(cb *liveCallCallbacks) { cb.keyframe = fn })
}

func jidString(jid types.JID) string {
	if jid.IsEmpty() {
		return ""
	}
	return jid.String()
}

func optJIDString(jid *types.JID) string {
	if jid == nil {
		return ""
	}
	return jidString(*jid)
}

func videoStateFrom(evt engine.PeerVideoStateChangedEvent) call.VideoState {
	state := call.VideoState{
		Active:  evt.State == signaling.VideoEnabled,
		Upgrade: evt.State.IsUpgradeRequest(),
		Raw:     int(evt.State),
	}
	if evt.Orientation != nil {
		state.Orientation = int(*evt.Orientation)
	}
	return state
}

func reactionFrom(evt engine.ReactionEvent) call.Reaction {
	r := call.Reaction{Sender: jidString(evt.Participant), Removed: evt.Removed}
	if evt.Emoji != nil {
		r.Emoji = *evt.Emoji
	}
	if evt.PID != nil {
		r.ParticipantID = strconv.FormatUint(uint64(*evt.PID), 10)
	}
	return r
}

func groupStateFrom(update *signaling.GroupCallUpdate, state *signaling.GroupCallState) call.GroupState {
	participants := make([]call.GroupParticipant, 0, len(update.Participants))
	for _, p := range update.Participants {
		gp := call.GroupParticipant{JID: jidString(p.JID), PN: optJIDString(p.PN)}
		if p.State != nil {
			gp.State = *p.State
		}
		if state != nil {
			gp.HandRaised = state.IsHandRaised(p.JID)
		}
		participants = append(participants, gp)
	}
	return call.GroupState{TransactionID: update.TransactionID, Participants: participants}
}

func waitingRoomFrom(room *signaling.WaitingRoom, inWaitingRoom bool) call.WaitingRoom {
	users := make([]call.WaitingRoomUser, 0, len(room.Users))
	for _, u := range room.Users {
		users = append(users, call.WaitingRoomUser{JID: jidString(u.JID), PN: optJIDString(u.PN), State: u.State})
	}
	w := call.WaitingRoom{Enabled: room.Enabled, IsAdmin: room.IsAdmin, InWaitingRoom: inWaitingRoom, Users: users}
	if room.TransactionID != nil {
		w.TransactionID = *room.TransactionID
	}
	return w
}

func logMediaStats(callID string, s engine.MediaStats) {
	slog.Info("call: media stats", "call_id", callID, "stats", fmt.Sprintf("%+v", s))
}
