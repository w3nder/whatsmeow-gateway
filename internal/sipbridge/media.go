package sipbridge

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtp"
	"github.com/w3nder/whatsmeow-voip/opus"
)

const (
	sampleRate        = 16000
	frameSamples      = sampleRate * ptimeMillis / 1000
	rtpTicksPerFrame  = opusClockRate * ptimeMillis / 1000
	maxOpusPacket     = 1500
	maxPendingSamples = sampleRate
	maxPLCFrames      = 5
	whatsAppFrame     = 960
)

type media struct {
	conn   *net.UDPConn
	public netip.AddrPort

	remote atomic.Pointer[remoteMedia]

	pendingMu sync.Mutex
	pending   []int16

	closeOnce sync.Once
	done      chan struct{}

	fromWhatsApp atomic.Uint64
	rtpSent      atomic.Uint64
	rtpReceived  atomic.Uint64
	rtpForeign   atomic.Uint64
	toWhatsApp   atomic.Uint64
	writeFailed  atomic.Uint64
	lastForeign  atomic.Pointer[string]
}

func (m *media) stats() []any {
	foreign := ""
	if p := m.lastForeign.Load(); p != nil {
		foreign = *p
	}
	return []any{
		"from_whatsapp_frames", m.fromWhatsApp.Load(),
		"rtp_sent", m.rtpSent.Load(),
		"rtp_received", m.rtpReceived.Load(),
		"rtp_ignored", m.rtpForeign.Load(),
		"rtp_ignored_last", foreign,
		"to_whatsapp_frames", m.toWhatsApp.Load(),
		"to_whatsapp_failed", m.writeFailed.Load(),
	}
}

func openMedia(cfg Config, local netip.Addr) (*media, error) {
	conn, err := listenRTP(cfg)
	if err != nil {
		return nil, err
	}
	port := uint16(conn.LocalAddr().(*net.UDPAddr).Port)
	return &media{conn: conn, public: netip.AddrPortFrom(local, port), done: make(chan struct{})}, nil
}

func listenRTP(cfg Config) (*net.UDPConn, error) {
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
		conn, err := net.ListenUDP("udp4", &net.UDPAddr{Port: port})
		if err == nil {
			return conn, nil
		}
	}
	return nil, fmt.Errorf("sipbridge: no free RTP port in %d-%d", cfg.RTPPortMin, cfg.RTPPortMax)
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
			m.fromWhatsApp.Add(1)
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
		if _, err := m.conn.WriteToUDPAddrPort(raw, remote.addr); err == nil {
			m.rtpSent.Add(1)
		}
		seq++
		timestamp += rtpTicksPerFrame
	}
}

func (m *media) receive(ctx context.Context, decoder *opus.Decoder, stream AudioStream) {
	buf := make([]byte, 2048)
	pcm := make([]int16, frameSamples*6)
	out := make([]int16, 0, 2*whatsAppFrame)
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
		var packet rtp.Packet
		perr := packet.Unmarshal(buf[:n])
		if remote == nil || from.Addr().Unmap() != remote.addr.Addr().Unmap() || perr != nil || packet.PayloadType != remote.payloadType {
			m.rtpForeign.Add(1)
			note := fmt.Sprintf("%s pt=%d", from, packet.PayloadType)
			m.lastForeign.Store(&note)
			continue
		}
		m.rtpReceived.Add(1)
		if started {
			gap := packet.SequenceNumber - last
			if gap == 0 || gap > math.MaxUint16/2 {
				continue
			}
			for lost := uint16(1); lost < gap && lost <= maxPLCFrames; lost++ {
				if samples, err := decoder.Decode(nil, pcm[:frameSamples], false); err == nil {
					out = append(out, pcm[:samples]...)
				}
			}
		}
		started = true
		last = packet.SequenceNumber
		samples, err := decoder.Decode(packet.Payload, pcm, false)
		if err != nil {
			continue
		}
		out = append(out, pcm[:samples]...)
		for len(out) >= whatsAppFrame {
			if !m.deliver(stream, out[:whatsAppFrame]) {
				return
			}
			out = append(out[:0], out[whatsAppFrame:]...)
		}
	}
}

func (m *media) deliver(stream AudioStream, samples []int16) bool {
	if err := stream.WriteAudio(pcmBytes(samples)); err != nil {
		m.writeFailed.Add(1)
		return false
	}
	m.toWhatsApp.Add(1)
	return true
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
