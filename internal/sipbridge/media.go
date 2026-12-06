package sipbridge

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/stun/v3"
	"github.com/w3nder/whatsmeow-voip/opus"
)

const (
	sampleRate        = 16000
	frameSamples      = sampleRate * ptimeMillis / 1000
	rtpTicksPerFrame  = opusClockRate * ptimeMillis / 1000
	maxOpusPacket     = 1500
	maxPendingSamples = sampleRate
	maxPLCFrames      = 5
	stunTimeout       = 2 * time.Second
)

type media struct {
	conn   *net.UDPConn
	public netip.AddrPort

	remote atomic.Pointer[remoteMedia]

	pendingMu sync.Mutex
	pending   []int16

	closeOnce sync.Once
	done      chan struct{}
}

func openMedia(ctx context.Context, cfg Config) (*media, error) {
	conn, err := listenRTP(cfg)
	if err != nil {
		return nil, err
	}
	local := conn.LocalAddr().(*net.UDPAddr)
	public, err := publicAddr(ctx, cfg, conn, uint16(local.Port))
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &media{conn: conn, public: public, done: make(chan struct{})}, nil
}

func listenRTP(cfg Config) (*net.UDPConn, error) {
	host, _, err := net.SplitHostPort(cfg.Listen)
	if err != nil {
		return nil, fmt.Errorf("sipbridge: listen address %q: %w", cfg.Listen, err)
	}
	span := (cfg.RTPPortMax - cfg.RTPPortMin) / 2
	start, err := rand.Int(rand.Reader, big.NewInt(int64(span+1)))
	if err != nil {
		return nil, fmt.Errorf("sipbridge: pick RTP port: %w", err)
	}
	for i := 0; i <= span; i++ {
		port := cfg.RTPPortMin + 2*((int(start.Int64())+i)%(span+1))
		if port > cfg.RTPPortMax {
			continue
		}
		conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP(host), Port: port})
		if err == nil {
			return conn, nil
		}
	}
	return nil, fmt.Errorf("sipbridge: no free RTP port in %d-%d", cfg.RTPPortMin, cfg.RTPPortMax)
}

func publicAddr(ctx context.Context, cfg Config, conn *net.UDPConn, localPort uint16) (netip.AddrPort, error) {
	if cfg.STUNServer != "" {
		return stunMapped(ctx, conn, cfg.STUNServer)
	}
	ip, err := resolveIP(ctx, cfg.PublicHost)
	if err != nil {
		return netip.AddrPort{}, err
	}
	return netip.AddrPortFrom(ip, localPort), nil
}

func resolveIP(ctx context.Context, host string) (netip.Addr, error) {
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip, nil
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip4", host)
	if err != nil || len(ips) == 0 {
		return netip.Addr{}, fmt.Errorf("sipbridge: resolve %q: %w", host, err)
	}
	return ips[0].Unmap(), nil
}

func stunMapped(ctx context.Context, conn *net.UDPConn, server string) (netip.AddrPort, error) {
	addr, err := net.ResolveUDPAddr("udp4", server)
	if err != nil {
		return netip.AddrPort{}, fmt.Errorf("sipbridge: resolve STUN server %q: %w", server, err)
	}
	request := stun.MustBuild(stun.TransactionID, stun.BindingRequest)
	deadline := time.Now().Add(stunTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	if err := conn.SetReadDeadline(deadline); err != nil {
		return netip.AddrPort{}, err
	}
	if _, err := conn.WriteToUDP(request.Raw, addr); err != nil {
		return netip.AddrPort{}, fmt.Errorf("sipbridge: STUN request: %w", err)
	}
	buf := make([]byte, 1500)
	for {
		n, from, err := conn.ReadFromUDP(buf)
		if err != nil {
			return netip.AddrPort{}, fmt.Errorf("sipbridge: STUN response: %w", err)
		}
		if !from.IP.Equal(addr.IP) {
			continue
		}
		response := &stun.Message{Raw: append([]byte(nil), buf[:n]...)}
		if err := response.Decode(); err != nil || response.TransactionID != request.TransactionID {
			continue
		}
		var mapped stun.XORMappedAddress
		if err := mapped.GetFrom(response); err != nil {
			return netip.AddrPort{}, fmt.Errorf("sipbridge: STUN response without mapped address: %w", err)
		}
		ip, ok := netip.AddrFromSlice(mapped.IP)
		if !ok {
			return netip.AddrPort{}, errors.New("sipbridge: STUN mapped address is invalid")
		}
		return netip.AddrPortFrom(ip.Unmap(), uint16(mapped.Port)), nil
	}
}

func (m *media) setRemote(r remoteMedia) {
	m.remote.Store(&r)
}

func (m *media) close() {
	m.closeOnce.Do(func() {
		close(m.done)
		_ = m.conn.Close()
	})
}

func (m *media) run(ctx context.Context, stream AudioStream) error {
	encoder, err := opus.NewEncoder(sampleRate, opus.Mono, opus.ApplicationVoIP)
	if err != nil {
		return fmt.Errorf("sipbridge: opus encoder: %w", err)
	}
	decoder, err := opus.NewDecoder(sampleRate, opus.Mono)
	if err != nil {
		_ = encoder.Close()
		return fmt.Errorf("sipbridge: opus decoder: %w", err)
	}
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-m.done:
		case <-ctx.Done():
		}
		cancel()
	}()
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		m.collect(ctx, stream.Audio())
	}()
	go func() {
		defer wg.Done()
		m.send(ctx, encoder)
	}()
	go func() {
		defer wg.Done()
		m.receive(ctx, decoder, stream)
	}()
	go func() {
		wg.Wait()
		_ = encoder.Close()
		_ = decoder.Close()
	}()
	return nil
}

func (m *media) collect(ctx context.Context, audio <-chan []float32) {
	for {
		select {
		case <-ctx.Done():
			return
		case frame, ok := <-audio:
			if !ok {
				return
			}
			m.pendingMu.Lock()
			for _, sample := range frame {
				m.pending = append(m.pending, floatToPCM(sample))
			}
			if excess := len(m.pending) - maxPendingSamples; excess > 0 {
				m.pending = append(m.pending[:0], m.pending[excess:]...)
			}
			m.pendingMu.Unlock()
		}
	}
}

func (m *media) nextFrame(frame []int16) {
	m.pendingMu.Lock()
	n := copy(frame, m.pending)
	m.pending = append(m.pending[:0], m.pending[n:]...)
	m.pendingMu.Unlock()
	clear(frame[n:])
}

func (m *media) send(ctx context.Context, encoder *opus.Encoder) {
	ssrc := randomUint32()
	seq := uint16(randomUint32())
	timestamp := randomUint32()
	frame := make([]int16, frameSamples)
	payload := make([]byte, maxOpusPacket)
	ticker := time.NewTicker(ptimeMillis * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		remote := m.remote.Load()
		if remote == nil {
			continue
		}
		m.nextFrame(frame)
		n, err := encoder.Encode(frame, payload)
		if err != nil {
			continue
		}
		packet := rtp.Packet{
			Header: rtp.Header{
				Version:        2,
				PayloadType:    remote.payloadType,
				SequenceNumber: seq,
				Timestamp:      timestamp,
				SSRC:           ssrc,
			},
			Payload: payload[:n],
		}
		raw, err := packet.Marshal()
		if err != nil {
			continue
		}
		_, _ = m.conn.WriteToUDPAddrPort(raw, remote.addr)
		seq++
		timestamp += rtpTicksPerFrame
	}
}

func (m *media) receive(ctx context.Context, decoder *opus.Decoder, stream AudioStream) {
	buf := make([]byte, 2048)
	pcm := make([]int16, frameSamples*6)
	var last uint16
	started := false
	for {
		n, from, err := m.conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			return
		}
		if ctx.Err() != nil {
			return
		}
		remote := m.remote.Load()
		if remote == nil || from.Addr().Unmap() != remote.addr.Addr().Unmap() {
			continue
		}
		var packet rtp.Packet
		if err := packet.Unmarshal(buf[:n]); err != nil || packet.PayloadType != remote.payloadType {
			continue
		}
		if started {
			gap := packet.SequenceNumber - last
			if gap == 0 || gap > math.MaxUint16/2 {
				continue
			}
			for lost := uint16(1); lost < gap && lost <= maxPLCFrames; lost++ {
				if samples, err := decoder.Decode(nil, pcm[:frameSamples], false); err == nil {
					_ = stream.WriteAudio(pcmBytes(pcm[:samples]))
				}
			}
		}
		started = true
		last = packet.SequenceNumber
		samples, err := decoder.Decode(packet.Payload, pcm, false)
		if err != nil {
			continue
		}
		if err := stream.WriteAudio(pcmBytes(pcm[:samples])); err != nil {
			return
		}
	}
}

func floatToPCM(sample float32) int16 {
	v := float64(sample)
	if math.IsNaN(v) {
		return 0
	}
	v = math.Max(-1, math.Min(1, v))
	return int16(math.Round(v * 32767))
}

func pcmBytes(samples []int16) []byte {
	out := make([]byte, 2*len(samples))
	for i, s := range samples {
		binary.LittleEndian.PutUint16(out[2*i:], uint16(s))
	}
	return out
}

func randomUint32() uint32 {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return binary.BigEndian.Uint32(b[:])
}
