package sipbridge

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"
	"github.com/icholy/digest"
	"github.com/pion/rtp"
	"github.com/w3nder/whatsmeow-voip/opus"

	"github.com/w3nder/whatsmeow-gateway/internal/call"
)

const (
	testChannel = "5521989450711"
	testPeer    = "5511988887777"
	testRealm   = "pbx.test"
	testNonce   = "nonce-1"
	waitFor     = 5 * time.Second
)

var testKey = []byte("0123456789abcdef0123456789abcdef")

type fakeLive struct {
	call.LiveCall
	answered chan struct{}
	hungup   chan struct{}
	once     sync.Once
	hangOnce sync.Once
}

func newFakeLive() *fakeLive {
	return &fakeLive{answered: make(chan struct{}), hungup: make(chan struct{})}
}

func (f *fakeLive) Answer() error {
	f.once.Do(func() { close(f.answered) })
	return nil
}

func (f *fakeLive) Hangup() error {
	f.hangOnce.Do(func() { close(f.hungup) })
	return nil
}

type fakeStream struct {
	audio   chan []float32
	written chan []byte
}

func newFakeStream() *fakeStream {
	return &fakeStream{audio: make(chan []float32, 4), written: make(chan []byte, 16)}
}

func (s *fakeStream) Audio() <-chan []float32 { return s.audio }

func (s *fakeStream) WriteAudio(frame []byte) error {
	select {
	case s.written <- frame:
	default:
	}
	return nil
}

type fakeCalls struct {
	stream *fakeStream
}

func (c *fakeCalls) AttachAudio(string, string) (AudioStream, func(), bool) {
	return c.stream, func() {}, true
}

type dialRequest struct {
	number string
	target string
}

type fakeChannels struct {
	mu    sync.Mutex
	lines map[string]string
	dials chan dialRequest
	live  *fakeLive
	err   error
	t     chan *call.Tracked
}

func newFakeChannels() *fakeChannels {
	return &fakeChannels{
		lines: map[string]string{testChannel: "channel-1"},
		dials: make(chan dialRequest, 1),
		live:  newFakeLive(),
		t:     make(chan *call.Tracked, 1),
	}
}

func (c *fakeChannels) Lines() map[string]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]string, len(c.lines))
	for k, v := range c.lines {
		out[k] = v
	}
	return out
}

func (c *fakeChannels) setLines(lines map[string]string) {
	c.mu.Lock()
	c.lines = lines
	c.mu.Unlock()
}

func (c *fakeChannels) Number(string) (string, bool) { return testChannel, true }

func (c *fakeChannels) Dial(_ context.Context, number, target string, bind func(*call.Tracked)) (*call.Tracked, error) {
	c.dials <- dialRequest{number: number, target: target}
	if c.err != nil {
		return nil, c.err
	}
	t := &call.Tracked{CallID: "wa-out", ChannelID: "channel-1", Direction: call.DirectionOutbound, Live: c.live}
	bind(t)
	c.t <- t
	return t, nil
}

type binding struct {
	source  string
	contact sip.Uri
	expires string
}

type fakePBX struct {
	t       *testing.T
	ua      *sipgo.UserAgent
	addr    string
	roots   *x509.CertPool
	dialogs *sipgo.DialogUA
	rtp     *net.UDPConn

	invites   chan *sip.Request
	byes      chan *sip.Request
	registers chan binding

	mu       sync.Mutex
	bindings map[string]binding
	server   *sipgo.DialogServerSession
	client   *sipgo.DialogClientSession
}

func selfSigned(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "pbx.test"},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, pool
}

func newFakePBX(t *testing.T) *fakePBX {
	t.Helper()
	cert, pool := selfSigned(t)
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}})
	if err != nil {
		t.Fatal(err)
	}
	rtpConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	ua, _ := sipgo.NewUA(sipgo.WithUserAgentHostname("127.0.0.1"), sipgo.WithUserAgenTLSConfig(&tls.Config{RootCAs: pool}))
	server, _ := sipgo.NewServer(ua)
	client, _ := sipgo.NewClient(ua, sipgo.WithClientHostname("127.0.0.1"))
	p := &fakePBX{
		t:     t,
		ua:    ua,
		addr:  listener.Addr().String(),
		roots: pool,
		rtp:   rtpConn,
		dialogs: &sipgo.DialogUA{
			Client:         client,
			ContactHDR:     sip.ContactHeader{Address: sip.Uri{User: "pbx", Host: "127.0.0.1", Port: port, UriParams: tlsParams()}},
			RewriteContact: true,
		},
		invites:   make(chan *sip.Request, 4),
		byes:      make(chan *sip.Request, 4),
		registers: make(chan binding, 8),
		bindings:  make(map[string]binding),
	}
	server.OnRegister(p.onRegister)
	server.OnInvite(p.onInvite)
	server.OnAck(func(req *sip.Request, tx sip.ServerTransaction) {
		p.mu.Lock()
		dlg := p.server
		p.mu.Unlock()
		if dlg != nil {
			_ = dlg.ReadAck(req, tx)
		}
	})
	server.OnBye(func(req *sip.Request, tx sip.ServerTransaction) {
		p.byes <- req
		p.mu.Lock()
		srv, cli := p.server, p.client
		p.mu.Unlock()
		switch {
		case cli != nil:
			_ = cli.ReadBye(req, tx)
		case srv != nil:
			_ = srv.ReadBye(req, tx)
		}
	})
	go func() { _ = server.ServeTLS(listener) }()
	t.Cleanup(func() {
		_ = listener.Close()
		_ = rtpConn.Close()
		_ = ua.Close()
	})
	return p
}

func (p *fakePBX) challenge(req *sip.Request, tx sip.ServerTransaction, status int, header, authHeader string) bool {
	h := req.GetHeader(authHeader)
	if h == nil {
		res := sip.NewResponseFromRequest(req, status, "Unauthorized", nil)
		res.AppendHeader(sip.NewHeader(header, `Digest realm="`+testRealm+`", nonce="`+testNonce+`", algorithm=MD5, qop="auth"`))
		_ = tx.Respond(res)
		return false
	}
	creds, err := digest.ParseCredentials(h.Value())
	if err != nil {
		_ = tx.Respond(sip.NewResponseFromRequest(req, 400, "Bad Request", nil))
		return false
	}
	chal := &digest.Challenge{Realm: testRealm, Nonce: testNonce, Algorithm: "MD5", QOP: []string{"auth"}}
	want, err := digest.Digest(chal, digest.Options{
		Method:   string(req.Method),
		URI:      creds.URI,
		Username: creds.Username,
		Password: lineSecret(testKey, creds.Username),
		Cnonce:   creds.Cnonce,
		Count:    creds.Nc,
	})
	if err != nil || want.Response != creds.Response || creds.URI != req.Recipient.String() {
		_ = tx.Respond(sip.NewResponseFromRequest(req, 403, "Forbidden", nil))
		return false
	}
	return true
}

func (p *fakePBX) onRegister(req *sip.Request, tx sip.ServerTransaction) {
	if !p.challenge(req, tx, 401, "WWW-Authenticate", "Authorization") {
		return
	}
	to := req.To()
	contact := req.Contact()
	b := binding{source: req.Source(), expires: req.GetHeader("Expires").Value()}
	if contact != nil {
		b.contact = contact.Address
	}
	p.mu.Lock()
	if b.expires == "0" {
		delete(p.bindings, to.Address.User)
	} else {
		p.bindings[to.Address.User] = b
	}
	p.mu.Unlock()
	p.registers <- b
	res := sip.NewResponseFromRequest(req, 200, "OK", nil)
	if contact != nil {
		res.AppendHeader(contact)
	}
	_ = tx.Respond(res)
}

func (p *fakePBX) binding(number string) (binding, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	b, ok := p.bindings[number]
	return b, ok
}

func (p *fakePBX) sdp() []byte {
	addr := p.rtp.LocalAddr().(*net.UDPAddr).AddrPort()
	return localMedia{sessionID: 1, version: 1, addr: netip.AddrPortFrom(addr.Addr().Unmap(), addr.Port()), payloadType: 96}.marshal()
}

func (p *fakePBX) onInvite(req *sip.Request, tx sip.ServerTransaction) {
	if !p.challenge(req, tx, 407, "Proxy-Authenticate", "Proxy-Authorization") {
		return
	}
	p.invites <- req
	dlg, err := p.dialogs.ReadInvite(req, tx)
	if err != nil {
		p.t.Errorf("PBX read invite: %v", err)
		return
	}
	p.mu.Lock()
	p.server = dlg
	p.mu.Unlock()
	if err := dlg.RespondSDP(p.sdp()); err != nil {
		p.t.Errorf("PBX respond: %v", err)
	}
}

func startBridge(t *testing.T, pbx *fakePBX, calls Calls, channels Channels) *Bridge {
	t.Helper()
	cfg := Config{
		PBX:        pbx.addr,
		SecretKey:  testKey,
		RTPPortMin: 41000,
		RTPPortMax: 41999,
		TLS:        &tls.Config{RootCAs: pbx.roots},
		Keepalive:  100 * time.Millisecond,
	}
	b, err := New(cfg, calls, channels, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = b.Run(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return b
}

func wait[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitFor):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

func closed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(waitFor):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitFor)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func readRTP(t *testing.T, conn *net.UDPConn) (rtp.Packet, *net.UDPAddr) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(waitFor))
	buf := make([]byte, 2048)
	n, from, err := conn.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("read RTP: %v", err)
	}
	var packet rtp.Packet
	if err := packet.Unmarshal(buf[:n]); err != nil {
		t.Fatalf("parse RTP: %v", err)
	}
	return packet, from
}

func opusFrame(t *testing.T) []byte {
	t.Helper()
	enc, err := opus.NewEncoder(sampleRate, opus.Mono, opus.ApplicationVoIP)
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	out := make([]byte, maxOpusPacket)
	n, err := enc.Encode(make([]int16, frameSamples), out)
	if err != nil {
		t.Fatal(err)
	}
	return out[:n]
}

func registeredBridge(t *testing.T, calls Calls, channels *fakeChannels) (*fakePBX, *Bridge) {
	t.Helper()
	pbx := newFakePBX(t)
	b := startBridge(t, pbx, calls, channels)
	reg := wait(t, pbx.registers, "REGISTER")
	if reg.contact.User != testChannel {
		t.Fatalf("contact %v", reg.contact)
	}
	eventually(t, "a live registration", func() bool { return b.registered(testChannel) })
	return pbx, b
}

func TestBridgeRegistersEachLineWithItsDerivedSecret(t *testing.T) {
	channels := newFakeChannels()
	pbx, b := registeredBridge(t, &fakeCalls{}, channels)
	if _, ok := pbx.binding(testChannel); !ok {
		t.Fatal("the PBX has no binding for the line")
	}

	channels.setLines(map[string]string{})
	b.Refresh()
	reg := wait(t, pbx.registers, "unREGISTER")
	if reg.expires != "0" {
		t.Fatalf("expires %q, want 0", reg.expires)
	}
	eventually(t, "the binding to go away", func() bool {
		_, ok := pbx.binding(testChannel)
		return !ok
	})
}

func TestBridgeRegistersAgainWhenThePBXDropsTheConnection(t *testing.T) {
	pbx, _ := registeredBridge(t, &fakeCalls{}, newFakeChannels())
	first, ok := pbx.binding(testChannel)
	if !ok {
		t.Fatal("the PBX has no binding for the line")
	}
	time.Sleep(300 * time.Millisecond)
	conn, err := pbx.ua.TransportLayer().GetConnection("tls", first.source)
	if err != nil {
		t.Fatalf("registration connection closed while idle: %v", err)
	}
	_ = conn.Close()
	reg := wait(t, pbx.registers, "REGISTER after the connection dropped")
	if reg.source == first.source {
		t.Fatalf("registered again over the dropped connection %s", reg.source)
	}
}

func TestBridgeRefusesAWrongSecret(t *testing.T) {
	pbx := newFakePBX(t)
	channels := newFakeChannels()
	cfg := Config{
		PBX:        pbx.addr,
		SecretKey:  []byte("ffffffffffffffffffffffffffffffff"),
		RTPPortMin: 41000,
		RTPPortMax: 41999,
		TLS:        &tls.Config{RootCAs: pbx.roots},
	}
	b, err := New(cfg, &fakeCalls{}, channels, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = b.Run(ctx)
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()
	time.Sleep(300 * time.Millisecond)
	if b.registered(testChannel) {
		t.Fatal("registered with a wrong secret")
	}
}

func TestInboundWhatsAppCallReachesThePBX(t *testing.T) {
	stream := newFakeStream()
	pbx, b := registeredBridge(t, &fakeCalls{stream: stream}, newFakeChannels())

	live := newFakeLive()
	tracked := &call.Tracked{CallID: "wa-in", ChannelID: "channel-1", Direction: call.DirectionInbound, SenderPn: "5511999990000@s.whatsapp.net", Live: live}
	b.Inbound(tracked)

	invite := wait(t, pbx.invites, "INVITE at the PBX")
	if invite.Recipient.User != testChannel || !strings.EqualFold(invite.Transport(), "tls") {
		t.Fatalf("request URI %v over %s", invite.Recipient, invite.Transport())
	}
	if h := invite.GetHeader("X-WA-Call-Id"); h == nil || h.Value() != "wa-in" {
		t.Fatalf("X-WA-Call-Id %v", h)
	}
	if from := invite.From(); from == nil || from.Address.User != "+5511999990000" {
		t.Fatalf("From %v", invite.From())
	}
	gateway, err := parseRemote(invite.Body())
	if err != nil {
		t.Fatalf("gateway offer: %v", err)
	}
	closed(t, live.answered, "WhatsApp answer")

	packet, from := readRTP(t, pbx.rtp)
	if packet.PayloadType != 96 {
		t.Fatalf("payload type %d", packet.PayloadType)
	}
	if from.AddrPort().Port() != gateway.addr.Port() {
		t.Fatalf("RTP not symmetric: sent from %v, announced %v", from, gateway.addr)
	}

	for seq := uint16(1); seq <= 3; seq++ {
		raw, _ := (&rtp.Packet{Header: rtp.Header{Version: 2, PayloadType: 96, SequenceNumber: seq, Timestamp: 960 * uint32(seq), SSRC: 9}, Payload: opusFrame(t)}).Marshal()
		if _, err := pbx.rtp.WriteToUDPAddrPort(raw, from.AddrPort()); err != nil {
			t.Fatal(err)
		}
	}
	if pcm := wait(t, stream.written, "decoded PBX audio"); len(pcm) != 2*whatsAppFrame {
		t.Fatalf("decoded %d bytes, want one WhatsApp frame of %d", len(pcm), 2*whatsAppFrame)
	}

	pbx.mu.Lock()
	dlg := pbx.server
	pbx.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	if err := dlg.Bye(ctx); err != nil {
		t.Fatalf("PBX BYE: %v", err)
	}
	closed(t, live.hungup, "WhatsApp hangup after PBX BYE")
}

func TestInboundWhatsAppEndSendsByeWithReason(t *testing.T) {
	stream := newFakeStream()
	pbx, b := registeredBridge(t, &fakeCalls{stream: stream}, newFakeChannels())

	live := newFakeLive()
	tracked := &call.Tracked{CallID: "wa-in", ChannelID: "channel-1", Direction: call.DirectionInbound, SenderPn: "5511999990000@s.whatsapp.net", Live: live}
	b.Inbound(tracked)
	wait(t, pbx.invites, "INVITE")
	closed(t, live.answered, "WhatsApp answer")
	readRTP(t, pbx.rtp)

	b.Ended(tracked, "hangup")
	bye := wait(t, pbx.byes, "BYE at the PBX")
	if r := bye.GetHeader("Reason"); r == nil || r.Value() != "Q.850;cause=16" {
		t.Fatalf("Reason %v", r)
	}
}

func dialFromPBX(t *testing.T, pbx *fakePBX, target string) (*sipgo.DialogClientSession, error) {
	t.Helper()
	reg, ok := pbx.binding(testChannel)
	if !ok {
		t.Fatal("no binding to dial")
	}
	req := sip.NewRequest(sip.INVITE, reg.contact)
	req.SetTransport("tls")
	req.SetDestination(reg.source)
	req.SetBody(pbx.sdp())
	req.AppendHeader(&sip.ToHeader{Address: sip.Uri{Scheme: "sip", User: target, Host: "127.0.0.1"}, Params: sip.NewParams()})
	req.AppendHeader(sip.NewHeader("Content-Type", "application/sdp"))
	dlg, err := pbx.dialogs.WriteInvite(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	pbx.mu.Lock()
	pbx.client = dlg
	pbx.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	return dlg, dlg.WaitAnswer(ctx, sipgo.AnswerOptions{})
}

func TestOutboundPBXCallOverTheRegisteredConnectionDialsWhatsApp(t *testing.T) {
	channels := newFakeChannels()
	pbx, b := registeredBridge(t, &fakeCalls{stream: newFakeStream()}, channels)

	answered := make(chan error, 1)
	var dlg *sipgo.DialogClientSession
	go func() {
		var err error
		dlg, err = dialFromPBX(t, pbx, testPeer)
		answered <- err
	}()

	dial := wait(t, channels.dials, "WhatsApp dial")
	if dial.number != testChannel || dial.target != testPeer {
		t.Fatalf("dial %+v", dial)
	}
	tracked := wait(t, channels.t, "tracked call")
	b.StateChanged(tracked, call.PhaseRinging)
	b.Answered(tracked)

	if err := wait(t, answered, "200 OK at the PBX"); err != nil {
		t.Fatalf("PBX INVITE: %v", err)
	}
	gateway, err := parseRemote(dlg.InviteResponse.Body())
	if err != nil || gateway.payloadType != 96 {
		t.Fatalf("gateway answer %+v %v", gateway, err)
	}
	if h := dlg.InviteResponse.GetHeader("X-WA-Call-Id"); h == nil || h.Value() != "wa-out" {
		t.Fatalf("X-WA-Call-Id on 200 %v", h)
	}
	if err := dlg.Ack(context.Background()); err != nil {
		t.Fatal(err)
	}
	if packet, _ := readRTP(t, pbx.rtp); packet.PayloadType != 96 {
		t.Fatalf("payload type %d", packet.PayloadType)
	}

	b.Ended(tracked, "hangup")
	bye := wait(t, pbx.byes, "BYE at the PBX")
	if r := bye.GetHeader("Reason"); r == nil || !strings.Contains(r.Value(), "cause=16") {
		t.Fatalf("Reason %v", r)
	}
}

func TestOutboundRejectedOnWhatsAppMapsTo486(t *testing.T) {
	channels := newFakeChannels()
	pbx, b := registeredBridge(t, &fakeCalls{}, channels)

	answered := make(chan error, 1)
	go func() {
		_, err := dialFromPBX(t, pbx, testPeer)
		answered <- err
	}()
	wait(t, channels.dials, "WhatsApp dial")
	tracked := wait(t, channels.t, "tracked call")
	b.Ended(tracked, "rejected")

	var refused *sipgo.ErrDialogResponse
	if err := wait(t, answered, "final response"); !errors.As(err, &refused) || refused.Res.StatusCode != 486 {
		t.Fatalf("got %v, want 486", err)
	}
	if r := refused.Res.GetHeader("Reason"); r == nil || r.Value() != "Q.850;cause=17" {
		t.Fatalf("Reason %v", r)
	}
}

func TestOutboundUnknownNumberMapsTo404(t *testing.T) {
	channels := newFakeChannels()
	channels.err = ErrNotOnWhatsApp
	pbx, _ := registeredBridge(t, &fakeCalls{}, channels)

	_, err := dialFromPBX(t, pbx, testPeer)
	var refused *sipgo.ErrDialogResponse
	if !errors.As(err, &refused) || refused.Res.StatusCode != 404 {
		t.Fatalf("got %v, want 404", err)
	}
}
