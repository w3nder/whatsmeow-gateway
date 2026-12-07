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
	reconcileEvery    = 15 * time.Second
	byeTimeout        = 5 * time.Second
	directionInbound  = "inbound"
	directionOutbound = "outbound"
	transportTLS      = "tls"
)

type Channels interface {
	Lines() map[string]string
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

type pbxRoute struct {
	ips   []netip.Addr
	local netip.Addr
}

type Bridge struct {
	cfg      Config
	calls    Calls
	channels Channels
	log      *slog.Logger

	ua      *sipgo.UserAgent
	client  *sipgo.Client
	server  *sipgo.Server
	dialogs *sipgo.DialogUA

	route atomic.Pointer[pbxRoute]
	flow  atomic.Pointer[string]

	ctx    context.Context
	stop   context.CancelFunc
	wakeup chan struct{}

	regMu sync.Mutex
	regs  map[string]*registration

	mu     sync.Mutex
	byCall map[string]*leg
	bySIP  map[string]*leg
}

func New(cfg Config, calls Calls, channels Channels, log *slog.Logger) (*Bridge, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	ua, err := sipgo.NewUA(
		sipgo.WithUserAgent(userAgentName),
		sipgo.WithUserAgentHostname(cfg.pbxHost()),
		sipgo.WithUserAgenTLSConfig(cfg.tlsConfig()),
	)
	if err != nil {
		return nil, fmt.Errorf("sipbridge: user agent: %w", err)
	}
	server, err := sipgo.NewServer(ua, sipgo.WithServerLogger(log))
	if err != nil {
		return nil, fmt.Errorf("sipbridge: server: %w", err)
	}
	client, err := sipgo.NewClient(ua, sipgo.WithClientLogger(log))
	if err != nil {
		return nil, fmt.Errorf("sipbridge: client: %w", err)
	}
	b := &Bridge{
		cfg:      cfg,
		calls:    calls,
		channels: channels,
		log:      log,
		ua:       ua,
		client:   client,
		server:   server,
		dialogs:  &sipgo.DialogUA{Client: client},
		wakeup:   make(chan struct{}, 1),
		regs:     make(map[string]*registration),
		byCall:   make(map[string]*leg),
		bySIP:    make(map[string]*leg),
	}
	b.ctx, b.stop = context.WithCancel(context.Background())
	if err := b.refreshPBX(b.ctx); err != nil {
		b.stop()
		_ = ua.Close()
		return nil, err
	}
	b.dialogs.ContactHDR = *b.contact("gateway")
	server.OnInvite(b.onInvite)
	server.OnAck(b.onAck)
	server.OnBye(b.onBye)
	server.OnUpdate(b.onUpdate)
	server.OnOptions(b.onOptions)
	return b, nil
}

func (b *Bridge) Run(ctx context.Context) error {
	defer b.stop()
	b.log.Info("sipbridge: started", "pbx", b.cfg.PBX)
	refresh := time.NewTicker(pbxRefreshEvery)
	defer refresh.Stop()
	reconcile := time.NewTicker(reconcileEvery)
	defer reconcile.Stop()
	keepalive := time.NewTicker(b.cfg.keepalive())
	defer keepalive.Stop()
	b.reconcile()
	for {
		select {
		case <-ctx.Done():
			b.hangupAll()
			b.unregisterAll()
			_ = b.ua.Close()
			return nil
		case <-refresh.C:
			_ = b.refreshPBX(ctx)
		case <-reconcile.C:
			b.reconcile()
		case <-b.wakeup:
			b.reconcile()
		case <-keepalive.C:
			b.keepAlive()
		}
	}
}

func (b *Bridge) Refresh() {
	select {
	case b.wakeup <- struct{}{}:
	default:
	}
}

func (b *Bridge) refreshPBX(ctx context.Context) error {
	host := b.cfg.pbxHost()
	var ips []netip.Addr
	if ip, err := netip.ParseAddr(host); err == nil {
		ips = []netip.Addr{ip.Unmap()}
	} else {
		found, err := net.DefaultResolver.LookupNetIP(ctx, "ip4", host)
		if err != nil || len(found) == 0 {
			if b.route.Load() != nil {
				b.log.Warn("sipbridge: PBX address refresh failed, keeping the last one", "host", host, "error", err)
				return nil
			}
			return fmt.Errorf("sipbridge: resolve PBX %q: %w", host, err)
		}
		for _, ip := range found {
			ips = append(ips, ip.Unmap())
		}
	}
	local, err := localAddrFor(ips[0], b.cfg.pbxPort())
	if err != nil {
		return err
	}
	b.route.Store(&pbxRoute{ips: ips, local: local})
	return nil
}

func localAddrFor(remote netip.Addr, port int) (netip.Addr, error) {
	conn, err := net.DialUDP("udp4", nil, net.UDPAddrFromAddrPort(netip.AddrPortFrom(remote, uint16(port))))
	if err != nil {
		return netip.Addr{}, fmt.Errorf("sipbridge: no route to the PBX: %w", err)
	}
	defer conn.Close()
	return conn.LocalAddr().(*net.UDPAddr).AddrPort().Addr().Unmap(), nil
}

func (b *Bridge) localIP() netip.Addr {
	return b.route.Load().local
}

func (b *Bridge) fromPBX(req *sip.Request) bool {
	if !strings.EqualFold(req.Transport(), transportTLS) {
		return false
	}
	source, err := netip.ParseAddrPort(req.Source())
	if err != nil {
		return false
	}
	for _, ip := range b.route.Load().ips {
		if ip == source.Addr().Unmap() {
			return true
		}
	}
	return false
}

func (b *Bridge) pbxURI(user string) sip.Uri {
	return sip.Uri{
		Scheme:    "sip",
		User:      user,
		Host:      b.cfg.pbxHost(),
		Port:      b.cfg.pbxPort(),
		UriParams: sip.NewParams(),
	}
}

func (b *Bridge) contact(number string) *sip.ContactHeader {
	return &sip.ContactHeader{Address: sip.Uri{
		Scheme:    "sip",
		User:      number,
		Host:      b.localIP().String(),
		UriParams: tlsParams(),
	}}
}

func tlsParams() sip.HeaderParams {
	params := sip.NewParams()
	params.Add("transport", transportTLS)
	return params
}

func (b *Bridge) secret(number string) string {
	return lineSecret(b.cfg.SecretKey, number)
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
	number := digitsOf(req.Recipient.User)
	target := ""
	if to := req.To(); to != nil {
		target = digitsOf(to.Address.User)
	}
	if number == "" || target == "" {
		respond(tx, req, causeNotFound.status, causeNotFound.reason, nil, causeNotFound.header())
		return
	}
	if !b.registered(number) {
		respond(tx, req, causeUnavailable.status, causeUnavailable.reason, nil, causeUnavailable.header())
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
