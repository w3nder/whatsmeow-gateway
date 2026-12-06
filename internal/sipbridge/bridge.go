package sipbridge

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"

	"github.com/w3nder/whatsmeow-gateway/internal/call"
)

const (
	userAgentName     = "whatsmeow-gateway"
	pbxRefreshEvery   = time.Minute
	byeTimeout        = 5 * time.Second
	listenWait        = 2 * time.Second
	directionInbound  = "inbound"
	directionOutbound = "outbound"
)

type Channels interface {
	Number(channelID string) (string, bool)
	Dial(ctx context.Context, number, target string, bind func(*call.Tracked)) (*call.Tracked, error)
}

type AudioStream interface {
	Audio() <-chan []float32
	WriteAudio(frame []byte) error
}

type Calls interface {
	AttachAudio(channelID, callID string) (AudioStream, func(), bool)
}

type Bridge struct {
	cfg      Config
	calls    Calls
	channels Channels
	log      *slog.Logger

	ua      *sipgo.UserAgent
	conn    net.PacketConn
	server  *sipgo.Server
	dialogs *sipgo.DialogUA
	nonces  *nonceBook

	pbxIPs atomic.Pointer[[]netip.Addr]

	ctx    context.Context
	stop   context.CancelFunc
	served chan error

	mu     sync.Mutex
	byCall map[string]*leg
	bySIP  map[string]*leg
}

func New(cfg Config, calls Calls, channels Channels, log *slog.Logger) (*Bridge, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	ua, err := sipgo.NewUA(sipgo.WithUserAgent(userAgentName), sipgo.WithUserAgentHostname(cfg.PublicHost))
	if err != nil {
		return nil, fmt.Errorf("sipbridge: user agent: %w", err)
	}
	server, err := sipgo.NewServer(ua, sipgo.WithServerLogger(log))
	if err != nil {
		return nil, fmt.Errorf("sipbridge: server: %w", err)
	}
	conn, err := net.ListenPacket("udp4", cfg.Listen)
	if err != nil {
		return nil, fmt.Errorf("sipbridge: listen %s: %w", cfg.Listen, err)
	}
	client, err := sipgo.NewClient(ua,
		sipgo.WithClientLogger(log),
		sipgo.WithClientHostname(cfg.PublicHost),
		sipgo.WithClientPort(cfg.PublicPort),
		sipgo.WithClientConnectionAddr(conn.LocalAddr().String()),
	)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("sipbridge: client: %w", err)
	}
	b := &Bridge{
		cfg:      cfg,
		calls:    calls,
		channels: channels,
		log:      log,
		ua:       ua,
		conn:     conn,
		server:   server,
		dialogs: &sipgo.DialogUA{
			Client: client,
			ContactHDR: sip.ContactHeader{
				Address: sip.Uri{User: "gateway", Host: cfg.PublicHost, Port: cfg.PublicPort},
			},
		},
		nonces: newNonceBook(time.Now),
		byCall: make(map[string]*leg),
		bySIP:  make(map[string]*leg),
	}
	b.ctx, b.stop = context.WithCancel(context.Background())
	if err := b.refreshPBX(b.ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	server.OnInvite(b.onInvite)
	server.OnAck(b.onAck)
	server.OnBye(b.onBye)
	server.OnUpdate(b.onUpdate)
	server.OnOptions(b.onOptions)
	if err := b.serve(); err != nil {
		b.stop()
		_ = conn.Close()
		return nil, err
	}
	return b, nil
}

func (b *Bridge) serve() error {
	b.served = make(chan error, 1)
	go func() { b.served <- b.server.ServeUDP(b.conn) }()
	addr := b.conn.LocalAddr().String()
	deadline := time.Now().Add(listenWait)
	for time.Now().Before(deadline) {
		if _, err := b.ua.TransportLayer().GetConnection("udp", addr); err == nil {
			return nil
		}
		select {
		case err := <-b.served:
			return fmt.Errorf("sipbridge: serve %s: %w", addr, err)
		case <-time.After(time.Millisecond):
		}
	}
	return fmt.Errorf("sipbridge: %s was not ready after %s", addr, listenWait)
}

func (b *Bridge) Run(ctx context.Context) error {
	defer b.stop()
	go b.keepPBXFresh(ctx)
	b.log.Info("sipbridge: listening", "addr", b.conn.LocalAddr().String(), "public", fmt.Sprintf("%s:%d", b.cfg.PublicHost, b.cfg.PublicPort), "pbx", b.cfg.PBX)
	select {
	case <-ctx.Done():
		b.hangupAll()
		_ = b.conn.Close()
		<-b.served
		_ = b.ua.Close()
		return nil
	case err := <-b.served:
		_ = b.ua.Close()
		return fmt.Errorf("sipbridge: serve: %w", err)
	}
}

func (b *Bridge) Addr() net.Addr {
	return b.conn.LocalAddr()
}

func (b *Bridge) refreshPBX(ctx context.Context) error {
	host := b.cfg.pbxHost()
	if ip, err := netip.ParseAddr(host); err == nil {
		ips := []netip.Addr{ip.Unmap()}
		b.pbxIPs.Store(&ips)
		return nil
	}
	found, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil || len(found) == 0 {
		if b.pbxIPs.Load() != nil {
			b.log.Warn("sipbridge: PBX address refresh failed, keeping the last one", "host", host, "error", err)
			return nil
		}
		return fmt.Errorf("sipbridge: resolve PBX %q: %w", host, err)
	}
	ips := make([]netip.Addr, len(found))
	for i, ip := range found {
		ips[i] = ip.Unmap()
	}
	b.pbxIPs.Store(&ips)
	return nil
}

func (b *Bridge) keepPBXFresh(ctx context.Context) {
	ticker := time.NewTicker(pbxRefreshEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = b.refreshPBX(ctx)
		}
	}
}

func (b *Bridge) fromPBX(req *sip.Request) bool {
	source, err := netip.ParseAddrPort(req.Source())
	if err != nil {
		return false
	}
	ips := b.pbxIPs.Load()
	if ips == nil {
		return false
	}
	for _, ip := range *ips {
		if ip == source.Addr().Unmap() {
			return true
		}
	}
	return false
}

func callKey(t *call.Tracked) string {
	return t.ChannelID + "/" + t.CallID
}

func (b *Bridge) bindCall(l *leg, t *call.Tracked) {
	b.mu.Lock()
	b.byCall[callKey(t)] = l
	b.mu.Unlock()
}

func (b *Bridge) bindSIP(l *leg, callID string) {
	b.mu.Lock()
	b.bySIP[callID] = l
	b.mu.Unlock()
}

func (b *Bridge) forget(l *leg) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for key, current := range b.byCall {
		if current == l {
			delete(b.byCall, key)
		}
	}
	for key, current := range b.bySIP {
		if current == l {
			delete(b.bySIP, key)
		}
	}
}

func (b *Bridge) legForCall(t *call.Tracked) *leg {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.byCall[callKey(t)]
}

func (b *Bridge) legForSIP(req *sip.Request) *leg {
	id := req.CallID()
	if id == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.bySIP[id.Value()]
}

func (b *Bridge) hangupAll() {
	b.mu.Lock()
	legs := make([]*leg, 0, len(b.byCall))
	for _, l := range b.byCall {
		legs = append(legs, l)
	}
	b.mu.Unlock()
	for _, l := range legs {
		l.hangupWhatsApp()
	}
}

func (b *Bridge) Inbound(t *call.Tracked) {
	l := newLeg(b, directionInbound)
	l.t = t
	b.bindCall(l, t)
	go l.runInbound()
}

func (b *Bridge) Answered(t *call.Tracked) {
	if l := b.legForCall(t); l != nil {
		l.whatsAppAnswered()
	}
}

func (b *Bridge) StateChanged(t *call.Tracked, phase call.Phase) {
	if phase != call.PhaseRinging {
		return
	}
	if l := b.legForCall(t); l != nil {
		l.whatsAppRinging()
	}
}

func (b *Bridge) Ended(t *call.Tracked, reason string) {
	if l := b.legForCall(t); l != nil {
		l.whatsAppEnded(reason)
	}
}

func (b *Bridge) onAck(req *sip.Request, tx sip.ServerTransaction) {
	l := b.legForSIP(req)
	if l == nil || l.uas == nil {
		return
	}
	if err := l.uas.ReadAck(req, tx); err != nil {
		b.log.Debug("sipbridge: ACK outside the dialog", "error", err)
	}
}

func (b *Bridge) onBye(req *sip.Request, tx sip.ServerTransaction) {
	l := b.legForSIP(req)
	if l == nil {
		respond(tx, req, 481, "Call/Transaction Does Not Exist", nil)
		return
	}
	var err error
	switch {
	case l.uac != nil:
		err = l.uac.ReadBye(req, tx)
	case l.uas != nil:
		err = l.uas.ReadBye(req, tx)
	}
	if err != nil {
		b.log.Debug("sipbridge: BYE outside the dialog", "error", err)
		respond(tx, req, 481, "Call/Transaction Does Not Exist", nil)
		return
	}
	l.pbxHungUp()
}

func (b *Bridge) onUpdate(req *sip.Request, tx sip.ServerTransaction) {
	l := b.legForSIP(req)
	if l == nil {
		respond(tx, req, 481, "Call/Transaction Does Not Exist", nil)
		return
	}
	l.refresh(req, tx)
}

func (b *Bridge) onOptions(req *sip.Request, tx sip.ServerTransaction) {
	respond(tx, req, 200, "OK", nil)
}

func (b *Bridge) onInvite(req *sip.Request, tx sip.ServerTransaction) {
	if to := req.To(); to != nil && to.Params.Has("tag") {
		l := b.legForSIP(req)
		if l == nil {
			respond(tx, req, 481, "Call/Transaction Does Not Exist", nil)
			return
		}
		l.refresh(req, tx)
		return
	}
	if !b.fromPBX(req) {
		respond(tx, req, causeForbidden.status, causeForbidden.reason, nil)
		return
	}
	user, ok := authorizedUser(req, b.cfg.TrunkSecret, b.nonces)
	if !ok {
		respond(tx, req, 401, "Unauthorized", nil, b.nonces.challenge())
		return
	}
	number := digitsOf(user)
	target := digitsOf(req.Recipient.User)
	if number == "" || target == "" {
		respond(tx, req, causeNotFound.status, causeNotFound.reason, nil, causeNotFound.header())
		return
	}
	remote, err := parseRemote(req.Body())
	if err != nil {
		respond(tx, req, causeUnsupported.status, causeUnsupported.reason, nil, causeUnsupported.header())
		return
	}
	dialog, err := b.dialogs.ReadInvite(req, tx)
	if err != nil {
		b.log.Warn("sipbridge: read INVITE", "error", err)
		respond(tx, req, 400, "Bad Request", nil)
		return
	}
	l := newLeg(b, directionOutbound)
	if id := req.CallID(); id != nil {
		b.bindSIP(l, id.Value())
	}
	l.serveOutbound(dialog, remote, number, target)
}

func respond(tx sip.ServerTransaction, req *sip.Request, status int, reason string, body []byte, headers ...sip.Header) {
	res := sip.NewResponseFromRequest(req, status, reason, body)
	if body != nil {
		res.AppendHeader(sip.NewHeader("Content-Type", "application/sdp"))
	}
	for _, h := range headers {
		res.AppendHeader(h)
	}
	_ = tx.Respond(res)
}

func digitsOf(s string) string {
	s, _, _ = strings.Cut(s, "@")
	s, _, _ = strings.Cut(s, ":")
	var b strings.Builder
	for _, r := range s {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}
