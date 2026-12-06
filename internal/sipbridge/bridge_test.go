package sipbridge

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"
	"github.com/pion/rtp"
	"github.com/w3nder/whatsmeow-voip/opus"

	"github.com/w3nder/whatsmeow-gateway/internal/call"
)

const (
	testSecret  = "segredo-do-tronco"
	testChannel = "5521989450711"
	testPeer    = "5511988887777"
	waitFor     = 5 * time.Second
)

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
	dials chan dialRequest
	live  *fakeLive
	err   error
	t     chan *call.Tracked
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

type fakePBX struct {
	t       *testing.T
	ua      *sipgo.UserAgent
	conn    net.PacketConn
	dialogs *sipgo.DialogUA
	rtp     *net.UDPConn

	invites chan *sip.Request
	byes    chan *sip.Request

	mu     sync.Mutex
	server *sipgo.DialogServerSession
	client *sipgo.DialogClientSession
}

func newFakePBX(t *testing.T) *fakePBX {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rtpConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	port := conn.LocalAddr().(*net.UDPAddr).Port
	ua, _ := sipgo.NewUA(sipgo.WithUserAgentHostname("127.0.0.1"))
	server, _ := sipgo.NewServer(ua)
	client, _ := sipgo.NewClient(ua, sipgo.WithClientHostname("127.0.0.1"), sipgo.WithClientConnectionAddr(conn.LocalAddr().String()))
	p := &fakePBX{
		t:    t,
		ua:   ua,
		conn: conn,
		rtp:  rtpConn,
		dialogs: &sipgo.DialogUA{
			Client:     client,
			ContactHDR: sip.ContactHeader{Address: sip.Uri{User: "pbx", Host: "127.0.0.1", Port: port}},
		},
		invites: make(chan *sip.Request, 4),
		byes:    make(chan *sip.Request, 4),
	}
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
	go func() { _ = server.ServeUDP(conn) }()
	deadline := time.Now().Add(waitFor)
	for {
		if _, err := ua.TransportLayer().GetConnection("udp", conn.LocalAddr().String()); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("fake PBX never started serving")
		}
		time.Sleep(time.Millisecond)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		_ = rtpConn.Close()
		_ = ua.Close()
	})
	return p
}

func (p *fakePBX) addr() string { return p.conn.LocalAddr().String() }

func (p *fakePBX) sdp() []byte {
	addr := p.rtp.LocalAddr().(*net.UDPAddr).AddrPort()
	return localMedia{sessionID: 1, version: 1, addr: netip.AddrPortFrom(addr.Addr().Unmap(), addr.Port()), payloadType: 96}.marshal()
}

func (p *fakePBX) onInvite(req *sip.Request, tx sip.ServerTransaction) {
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

func freeUDPPort(t *testing.T) int {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	return conn.LocalAddr().(*net.UDPAddr).Port
}

func startBridge(t *testing.T, pbx *fakePBX, calls Calls, channels Channels) *Bridge {
	t.Helper()
	port := freeUDPPort(t)
	cfg := Config{
		Listen:      net.JoinHostPort("127.0.0.1", strconv.Itoa(port)),
		PublicHost:  "127.0.0.1",
		PublicPort:  port,
		PBX:         pbx.addr(),
		TrunkSecret: testSecret,
		RTPPortMin:  41000,
		RTPPortMax:  41999,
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

func TestInboundWhatsAppCallReachesThePBX(t *testing.T) {
	pbx := newFakePBX(t)
	stream := &fakeStream{audio: make(chan []float32, 4), written: make(chan []byte, 16)}
	b := startBridge(t, pbx, &fakeCalls{stream: stream}, &fakeChannels{})

	live := newFakeLive()
	tracked := &call.Tracked{CallID: "wa-in", ChannelID: "channel-1", Direction: call.DirectionInbound, SenderPn: "5511999990000@s.whatsapp.net", Live: live}
	b.Inbound(tracked)

	invite := wait(t, pbx.invites, "INVITE at the PBX")
	if invite.Recipient.User != "+"+testChannel {
		t.Fatalf("request URI user %q", invite.Recipient.User)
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

	raw, _ := (&rtp.Packet{Header: rtp.Header{Version: 2, PayloadType: 96, SequenceNumber: 1, Timestamp: 960, SSRC: 9}, Payload: opusFrame(t)}).Marshal()
	if _, err := pbx.rtp.WriteToUDPAddrPort(raw, gateway.addr); err != nil {
		t.Fatal(err)
	}
	pcm := wait(t, stream.written, "decoded PBX audio")
	if len(pcm) != 2*frameSamples {
		t.Fatalf("decoded %d bytes, want %d", len(pcm), 2*frameSamples)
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
	pbx := newFakePBX(t)
	stream := &fakeStream{audio: make(chan []float32, 4), written: make(chan []byte, 16)}
	b := startBridge(t, pbx, &fakeCalls{stream: stream}, &fakeChannels{})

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

func dialFromPBX(t *testing.T, pbx *fakePBX, b *Bridge, password string) (*sipgo.DialogClientSession, error) {
	t.Helper()
	port := b.Addr().(*net.UDPAddr).Port
	recipient := sip.Uri{Scheme: "sip", User: testPeer, Host: "127.0.0.1", Port: port}
	dlg, err := pbx.dialogs.Invite(context.Background(), recipient, pbx.sdp(), sip.NewHeader("Content-Type", "application/sdp"))
	if err != nil {
		t.Fatal(err)
	}
	pbx.mu.Lock()
	pbx.client = dlg
	pbx.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	return dlg, dlg.WaitAnswer(ctx, sipgo.AnswerOptions{Username: testChannel, Password: password})
}

func TestOutboundPBXCallDialsWhatsApp(t *testing.T) {
	pbx := newFakePBX(t)
	stream := &fakeStream{audio: make(chan []float32, 4), written: make(chan []byte, 16)}
	channels := &fakeChannels{dials: make(chan dialRequest, 1), live: newFakeLive(), t: make(chan *call.Tracked, 1)}
	b := startBridge(t, pbx, &fakeCalls{stream: stream}, channels)

	answered := make(chan error, 1)
	var dlg *sipgo.DialogClientSession
	go func() {
		var err error
		dlg, err = dialFromPBX(t, pbx, b, testSecret)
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
	if err := dlg.Ack(context.Background()); err != nil {
		t.Fatal(err)
	}
	packet, _ := readRTP(t, pbx.rtp)
	if packet.PayloadType != 96 {
		t.Fatalf("payload type %d", packet.PayloadType)
	}

	b.Ended(tracked, "hangup")
	bye := wait(t, pbx.byes, "BYE at the PBX")
	if r := bye.GetHeader("Reason"); r == nil || !strings.Contains(r.Value(), "cause=16") {
		t.Fatalf("Reason %v", r)
	}
}

func TestOutboundRejectedOnWhatsAppMapsTo486(t *testing.T) {
	pbx := newFakePBX(t)
	channels := &fakeChannels{dials: make(chan dialRequest, 1), live: newFakeLive(), t: make(chan *call.Tracked, 1)}
	b := startBridge(t, pbx, &fakeCalls{}, channels)

	answered := make(chan error, 1)
	go func() {
		_, err := dialFromPBX(t, pbx, b, testSecret)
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
	pbx := newFakePBX(t)
	channels := &fakeChannels{dials: make(chan dialRequest, 1), err: ErrNotOnWhatsApp}
	b := startBridge(t, pbx, &fakeCalls{}, channels)

	_, err := dialFromPBX(t, pbx, b, testSecret)
	var refused *sipgo.ErrDialogResponse
	if !errors.As(err, &refused) || refused.Res.StatusCode != 404 {
		t.Fatalf("got %v, want 404", err)
	}
}

func TestOutboundWrongSecretIsRefused(t *testing.T) {
	pbx := newFakePBX(t)
	channels := &fakeChannels{dials: make(chan dialRequest, 1)}
	b := startBridge(t, pbx, &fakeCalls{}, channels)

	_, err := dialFromPBX(t, pbx, b, "errado")
	var refused *sipgo.ErrDialogResponse
	if !errors.As(err, &refused) || refused.Res.StatusCode != 401 {
		t.Fatalf("got %v, want 401", err)
	}
	select {
	case d := <-channels.dials:
		t.Fatalf("dialed WhatsApp without valid credentials: %+v", d)
	default:
	}
}
