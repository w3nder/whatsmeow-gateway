package sipbridge

import (
	"context"
	"errors"
	"strings"
	"sync"

	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"

	"github.com/w3nder/whatsmeow-gateway/internal/call"
)

const (
	anonymousUser     = "anonymous"
	whatsAppCallIDHdr = "X-WA-Call-Id"
)

func callIDHeader(t *call.Tracked) sip.Header {
	return sip.NewHeader(whatsAppCallIDHdr, t.CallID)
}

type leg struct {
	b         *Bridge
	direction string
	number    string
	ctx       context.Context
	cancel    context.CancelFunc

	ringing  chan struct{}
	answered chan struct{}
	ended    chan string

	ringOnce   sync.Once
	answerOnce sync.Once
	endOnce    sync.Once

	mu          sync.Mutex
	t           *call.Tracked
	media       *media
	local       localMedia
	uac         *sipgo.DialogClientSession
	uas         *sipgo.DialogServerSession
	detach      func()
	connected   bool
	established bool
	pbxGone     bool
	released    bool
}

func newLeg(b *Bridge, direction string) *leg {
	ctx, cancel := context.WithCancel(b.ctx)
	return &leg{
		b:         b,
		direction: direction,
		ctx:       ctx,
		cancel:    cancel,
		ringing:   make(chan struct{}),
		answered:  make(chan struct{}),
		ended:     make(chan string, 1),
	}
}

func (l *leg) tracked() *call.Tracked {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.t
}

func (l *leg) bind(t *call.Tracked) {
	l.mu.Lock()
	l.t = t
	l.mu.Unlock()
	l.b.bindCall(l, t)
}

func (l *leg) logger() []any {
	t := l.tracked()
	if t == nil {
		return []any{"direction", l.direction}
	}
	return []any{"direction", l.direction, "channel_id", t.ChannelID, "call_id", t.CallID}
}

func (l *leg) openMedia() (*media, error) {
	m, err := openMedia(l.b.cfg, l.b.localIP())
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	l.media = m
	l.local = localMedia{
		sessionID:   uint64(randomUint32()),
		version:     1,
		addr:        m.public,
		payloadType: opusOfferedType,
	}
	l.mu.Unlock()
	return m, nil
}

func (l *leg) localSDP(payloadType uint8, bump bool) []byte {
	l.mu.Lock()
	defer l.mu.Unlock()
	if bump {
		l.local.version++
	}
	l.local.payloadType = payloadType
	return l.local.marshal()
}

func (l *leg) runInbound() {
	t := l.tracked()
	number, ok := l.b.channels.Number(t.ChannelID)
	if !ok {
		l.b.log.Warn("sipbridge: channel number unknown, dropping the call", l.logger()...)
		l.hangupWhatsApp()
		l.release()
		return
	}
	l.number = number
	if _, err := l.openMedia(); err != nil {
		l.b.log.Error("sipbridge: open media", append(l.logger(), "error", err)...)
		l.hangupWhatsApp()
		l.release()
		return
	}
	caller := digitsOf(t.SenderPn)
	callerUser := anonymousUser
	if caller != "" {
		callerUser = "+" + caller
	}
	from := &sip.FromHeader{
		Address: sip.Uri{Scheme: "sip", User: callerUser, Host: l.b.cfg.pbxHost()},
		Params:  sip.NewParams(),
	}
	from.Params.Add("tag", sip.GenerateTagN(16))
	recipient := l.b.pbxURI(number)
	to := &sip.ToHeader{Address: sip.Uri{Scheme: "sip", User: number, Host: l.b.cfg.pbxHost()}, Params: sip.NewParams()}

	invite := sip.NewRequest(sip.INVITE, recipient)
	invite.SetTransport(transportTLS)
	invite.SetBody(l.localSDP(opusOfferedType, false))
	for _, h := range []sip.Header{from, to, l.b.contact(number), callIDHeader(t), sip.NewHeader("Content-Type", "application/sdp")} {
		invite.AppendHeader(h)
	}
	l.b.log.Info("sipbridge: sending call to PBX", l.logger()...)
	dialog, err := l.b.dialogs.WriteInvite(l.ctx, invite)
	if err != nil {
		l.b.log.Error("sipbridge: send INVITE", append(l.logger(), "error", err)...)
		l.hangupWhatsApp()
		l.release()
		return
	}
	l.mu.Lock()
	l.uac = dialog
	l.mu.Unlock()
	if id := dialog.InviteRequest.CallID(); id != nil {
		l.b.bindSIP(l, id.Value())
	}

	err = dialog.WaitAnswer(l.ctx, sipgo.AnswerOptions{
		OnResponse: func(res *sip.Response) error {
			if res.StatusCode == 183 && len(res.Body()) > 0 {
				l.connect(res.Body())
			}
			return nil
		},
		Username: number,
		Password: l.b.secret(number),
	})
	if err != nil {
		var refused *sipgo.ErrDialogResponse
		switch {
		case l.ctx.Err() != nil:
		case errors.As(err, &refused):
			l.b.log.Info("sipbridge: PBX refused the call", append(l.logger(), "status", refused.Res.StatusCode)...)
			l.hangupWhatsApp()
		default:
			l.b.log.Warn("sipbridge: INVITE failed", append(l.logger(), "error", err)...)
			l.hangupWhatsApp()
		}
		l.release()
		return
	}

	_ = dialog.Ack(context.Background())
	l.mu.Lock()
	l.established = true
	l.mu.Unlock()
	if l.ctx.Err() != nil {
		l.sendBye()
		l.release()
		return
	}
	if !l.connect(dialog.InviteResponse.Body()) {
		l.sendBye()
		l.hangupWhatsApp()
		l.release()
	}
}

func (l *leg) connect(body []byte) bool {
	remote, err := parseRemote(body)
	if err != nil {
		l.b.log.Warn("sipbridge: unusable SDP from PBX", append(l.logger(), "error", err)...)
		return false
	}
	l.mu.Lock()
	m := l.media
	already := l.connected
	l.connected = true
	l.local.payloadType = remote.payloadType
	l.mu.Unlock()
	m.setRemote(remote)
	if already {
		return true
	}
	l.b.log.Info("sipbridge: call connected", append(l.logger(), "remote_media", remote.addr.String())...)
	t := l.tracked()
	if l.direction == directionInbound {
		if err := t.Live.Answer(); err != nil {
			l.b.log.Warn("sipbridge: answer WhatsApp call", append(l.logger(), "error", err)...)
			return false
		}
	}
	return l.startMedia()
}

func (l *leg) startMedia() bool {
	t := l.tracked()
	stream, detach, ok := l.b.calls.AttachAudio(t.ChannelID, t.CallID)
	if !ok {
		return false
	}
	l.mu.Lock()
	l.detach = detach
	m := l.media
	l.mu.Unlock()
	if err := m.run(l.ctx, stream); err != nil {
		l.b.log.Error("sipbridge: start media", append(l.logger(), "error", err)...)
		return false
	}
	return true
}

func (l *leg) serveOutbound(dialog *sipgo.DialogServerSession, remote remoteMedia, number, target string) {
	l.mu.Lock()
	l.uas = dialog
	l.number = number
	l.mu.Unlock()
	_ = dialog.Respond(100, "Trying", nil)

	m, err := l.openMedia()
	if err != nil {
		l.b.log.Error("sipbridge: open media", append(l.logger(), "error", err)...)
		l.refuse(dialog, causeGatewayDown)
		l.release()
		return
	}
	m.setRemote(remote)

	if _, err := l.b.channels.Dial(l.ctx, number, target, l.bind); err != nil {
		l.b.log.Info("sipbridge: dial WhatsApp", "number", number, "target", target, "error", err)
		l.refuse(dialog, causeForDial(err))
		l.release()
		return
	}

	ringing := l.ringing
	for {
		select {
		case <-ringing:
			ringing = nil
			_ = dialog.Respond(180, "Ringing", nil, l.b.contact(number), callIDHeader(l.tracked()))
		case <-l.answered:
			res := sip.NewSDPResponseFromRequest(dialog.InviteRequest, l.localSDP(remote.payloadType, false))
			res.AppendHeader(l.b.contact(number))
			res.AppendHeader(callIDHeader(l.tracked()))
			if err := dialog.WriteResponse(res); err != nil {
				l.b.log.Warn("sipbridge: answer PBX", append(l.logger(), "error", err)...)
				l.hangupWhatsApp()
				l.release()
				return
			}
			l.mu.Lock()
			l.established = true
			l.connected = true
			l.mu.Unlock()
			if !l.startMedia() {
				l.sendBye()
				l.hangupWhatsApp()
				l.release()
			}
			return
		case reason := <-l.ended:
			l.refuse(dialog, causeForEnd(reason))
			l.release()
			return
		case <-dialog.Context().Done():
			l.mu.Lock()
			l.pbxGone = true
			l.mu.Unlock()
			l.hangupWhatsApp()
			l.release()
			return
		}
	}
}

func (l *leg) refuse(dialog *sipgo.DialogServerSession, c cause) {
	_ = dialog.Respond(c.status, c.reason, nil, c.header())
}

func (l *leg) whatsAppRinging() {
	l.ringOnce.Do(func() { close(l.ringing) })
}

func (l *leg) whatsAppAnswered() {
	if l.direction != directionOutbound {
		return
	}
	l.answerOnce.Do(func() { close(l.answered) })
}

func (l *leg) whatsAppEnded(reason string) {
	l.endOnce.Do(func() {
		l.ended <- reason
		l.mu.Lock()
		established := l.established
		pbxGone := l.pbxGone
		l.mu.Unlock()
		if established && !pbxGone {
			l.sendBye()
		}
		l.cancel()
		if l.direction == directionInbound || established {
			l.release()
		}
	})
}

func (l *leg) pbxHungUp() {
	l.mu.Lock()
	l.pbxGone = true
	l.mu.Unlock()
	l.hangupWhatsApp()
	l.release()
}

func (l *leg) hangupWhatsApp() {
	t := l.tracked()
	if t == nil {
		return
	}
	if err := t.Live.Hangup(); err != nil {
		l.b.log.Debug("sipbridge: hang up WhatsApp call", append(l.logger(), "error", err)...)
	}
}

func (l *leg) sendBye() {
	l.mu.Lock()
	uac, uas := l.uac, l.uas
	l.pbxGone = true
	l.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), byeTimeout)
	defer cancel()
	var err error
	switch {
	case uac != nil && uac.InviteResponse != nil:
		target := uac.InviteRequest.Recipient
		if contact := uac.InviteResponse.Contact(); contact != nil {
			target = contact.Address
		}
		bye := sip.NewRequest(sip.BYE, *target.Clone())
		bye.AppendHeader(causeNormalHangup.header())
		err = uac.WriteBye(ctx, bye)
	case uas != nil:
		contact := uas.InviteRequest.Contact()
		if contact == nil {
			return
		}
		bye := sip.NewRequest(sip.BYE, *contact.Address.Clone())
		bye.SetTransport(uas.InviteRequest.Transport())
		bye.AppendHeader(causeNormalHangup.header())
		err = uas.WriteBye(ctx, bye)
	}
	if err != nil {
		l.b.log.Debug("sipbridge: send BYE", append(l.logger(), "error", err)...)
	}
}

func (l *leg) refresh(req *sip.Request, tx sip.ServerTransaction) {
	l.mu.Lock()
	var dialog *sipgo.Dialog
	switch {
	case l.uac != nil:
		dialog = &l.uac.Dialog
	case l.uas != nil:
		dialog = &l.uas.Dialog
	}
	m := l.media
	payloadType := l.local.payloadType
	l.mu.Unlock()
	if dialog != nil && dialog.ReadRequest(req, tx) != nil {
		respond(tx, req, 500, "Server Internal Error", nil)
		return
	}
	if body := req.Body(); len(body) > 0 {
		remote, err := parseRemote(body)
		if err != nil {
			respond(tx, req, 488, "Not Acceptable Here", nil)
			return
		}
		if m != nil {
			m.setRemote(remote)
		}
		payloadType = remote.payloadType
	}
	var sdpBody []byte
	if req.IsInvite() || len(req.Body()) > 0 {
		sdpBody = l.localSDP(payloadType, true)
	}
	headers := []sip.Header{l.b.contact(l.number)}
	if expires := req.GetHeader("Session-Expires"); expires != nil {
		value := expires.Value()
		if !strings.Contains(value, "refresher") {
			value += ";refresher=uac"
		}
		headers = append(headers, sip.NewHeader("Session-Expires", value), sip.NewHeader("Require", "timer"))
	}
	respond(tx, req, 200, "OK", sdpBody, headers...)
}

func (l *leg) release() {
	fields := l.logger()
	l.mu.Lock()
	if l.released {
		l.mu.Unlock()
		return
	}
	l.released = true
	detach := l.detach
	m := l.media
	l.mu.Unlock()
	if m != nil {
		fields = append(fields, m.stats()...)
	}
	l.b.log.Info("sipbridge: call released", fields...)
	l.cancel()
	if detach != nil {
		detach()
	}
	if m != nil {
		m.close()
	}
	l.b.forget(l)
}
