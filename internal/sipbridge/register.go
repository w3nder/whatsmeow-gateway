package sipbridge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"
	"github.com/google/uuid"
)

const (
	registerTimeout   = 10 * time.Second
	unregisterTimeout = 5 * time.Second
	retryMin          = time.Second
	retryMax          = time.Minute
	minRefresh        = 5 * time.Second
)

var errNoResponse = errors.New("sipbridge: the PBX closed the transaction without a response")

type registration struct {
	number string
	callID string
	tag    string
	cseq   uint32
	cancel context.CancelFunc
	done   chan struct{}
	kick   chan struct{}
	live   atomic.Bool
}

var crlfPing = []byte("\r\n\r\n")

func (b *Bridge) keepAlive() {
	addr := b.flow.Load()
	if addr == nil {
		return
	}
	conn, err := b.ua.TransportLayer().GetConnection(transportTLS, *addr)
	if err == nil {
		w, ok := conn.(io.Writer)
		if !ok {
			return
		}
		if _, err = w.Write(crlfPing); err == nil {
			return
		}
	}
	b.flow.CompareAndSwap(addr, nil)
	b.log.Info("sipbridge: PBX connection lost, registering again", "error", err)
	b.regMu.Lock()
	defer b.regMu.Unlock()
	for _, r := range b.regs {
		select {
		case r.kick <- struct{}{}:
		default:
		}
	}
}

func (b *Bridge) reconcile() {
	want := b.channels.Lines()
	b.regMu.Lock()
	defer b.regMu.Unlock()
	for number, r := range b.regs {
		if _, ok := want[number]; !ok {
			r.cancel()
			delete(b.regs, number)
		}
	}
	for number := range want {
		if _, ok := b.regs[number]; ok {
			continue
		}
		ctx, cancel := context.WithCancel(b.ctx)
		r := &registration{
			number: number,
			callID: uuid.NewString(),
			tag:    sip.GenerateTagN(16),
			cancel: cancel,
			done:   make(chan struct{}),
			kick:   make(chan struct{}, 1),
		}
		b.regs[number] = r
		go b.keepRegistered(ctx, r)
	}
}

func (b *Bridge) registered(number string) bool {
	b.regMu.Lock()
	defer b.regMu.Unlock()
	r, ok := b.regs[number]
	return ok && r.live.Load()
}

func (b *Bridge) unregisterAll() {
	b.regMu.Lock()
	regs := make([]*registration, 0, len(b.regs))
	for number, r := range b.regs {
		r.cancel()
		regs = append(regs, r)
		delete(b.regs, number)
	}
	b.regMu.Unlock()
	for _, r := range regs {
		<-r.done
	}
}

func (b *Bridge) keepRegistered(ctx context.Context, r *registration) {
	defer close(r.done)
	expiry := b.cfg.registerExpiry()
	backoff := retryMin
	for {
		attempt, cancel := context.WithTimeout(ctx, registerTimeout)
		granted, err := b.sendRegister(attempt, r, expiry)
		cancel()
		wait := granted / 2
		switch {
		case ctx.Err() != nil:
		case err != nil:
			r.live.Store(false)
			b.log.Warn("sipbridge: register", "number", r.number, "error", err)
			wait = backoff
			backoff = min(2*backoff, retryMax)
		default:
			if !r.live.Swap(true) {
				b.log.Info("sipbridge: registered", "number", r.number, "expires_s", int(granted.Seconds()))
			}
			backoff = retryMin
			wait = max(wait, minRefresh)
		}
		select {
		case <-ctx.Done():
			r.live.Store(false)
			last, cancel := context.WithTimeout(context.Background(), unregisterTimeout)
			if _, err := b.sendRegister(last, r, 0); err != nil {
				b.log.Debug("sipbridge: unregister", "number", r.number, "error", err)
			}
			cancel()
			return
		case <-r.kick:
		case <-time.After(wait):
		}
	}
}

func (b *Bridge) sendRegister(ctx context.Context, r *registration, expiry time.Duration) (time.Duration, error) {
	aor := sip.Uri{Scheme: "sip", User: r.number, Host: b.cfg.pbxHost()}
	from := &sip.FromHeader{Address: aor, Params: sip.NewParams()}
	from.Params.Add("tag", r.tag)
	to := &sip.ToHeader{Address: aor, Params: sip.NewParams()}
	callID := sip.CallIDHeader(r.callID)
	r.cseq++
	seconds := int(expiry / time.Second)

	req := sip.NewRequest(sip.REGISTER, b.pbxURI(""))
	req.SetTransport(transportTLS)
	req.AppendHeader(from)
	req.AppendHeader(to)
	req.AppendHeader(&callID)
	req.AppendHeader(&sip.CSeqHeader{SeqNo: r.cseq, MethodName: sip.REGISTER})
	req.AppendHeader(b.contact(r.number))
	req.AppendHeader(sip.NewHeader("Expires", strconv.Itoa(seconds)))

	res, err := b.client.Do(ctx, req)
	if err != nil {
		return 0, err
	}
	if res == nil {
		return 0, errNoResponse
	}
	if res.StatusCode == sip.StatusUnauthorized || res.StatusCode == sip.StatusProxyAuthRequired {
		res, err = b.client.DoDigestAuth(ctx, req, res, sipgo.DigestAuth{Username: r.number, Password: b.secret(r.number)})
		if err != nil {
			return 0, err
		}
		if cseq := req.CSeq(); cseq != nil {
			r.cseq = cseq.SeqNo
		}
	}
	if res == nil {
		return 0, errNoResponse
	}
	if res.StatusCode != sip.StatusOK {
		return 0, fmt.Errorf("sipbridge: register %s refused with %d %s", r.number, res.StatusCode, res.Reason)
	}
	if expiry > 0 {
		source := res.Source()
		b.flow.Store(&source)
	}
	return grantedExpiry(res, expiry), nil
}

func grantedExpiry(res *sip.Response, asked time.Duration) time.Duration {
	if contact := res.Contact(); contact != nil {
		if v, ok := contact.Params.Get("expires"); ok {
			if n, err := strconv.Atoi(v); err == nil {
				return time.Duration(n) * time.Second
			}
		}
	}
	if h := res.GetHeader("Expires"); h != nil {
		if n, err := strconv.Atoi(h.Value()); err == nil {
			return time.Duration(n) * time.Second
		}
	}
	return asked
}
