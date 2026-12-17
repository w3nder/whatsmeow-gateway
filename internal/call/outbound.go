package call

import (
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/w3nder/whatsmeow-gateway/internal/audiolevel"
)

const operatorQueueFrames = 50

// operatorReserveBytes é a reserva do sentido app→WhatsApp: com a fila vazia, só
// volta a consumir depois de juntar 120 ms de PCM 16 kHz mono (medido em bytes
// porque o app manda pedaços de tamanho livre). Nesse intervalo sai silêncio.
const operatorReserveBytes = 3840

// operatorIdleAfter: sem pedaço novo do app por esse tempo, o app está parado
// (sem stream, mudo sem enviar): os quadros não contam como falta e a reserva
// que sobrou é liberada em vez de ficar presa.
const operatorIdleAfter = 120 * time.Millisecond

// operatorActiveWindow: quanto tempo depois do último pedaço do app ainda se mede falta.
// Depois disso o app parou de falar (pausa, mudo, soltou o botão) e não há falta a contar.
const operatorActiveWindow = 4 * operatorIdleAfter

type outboundAudio struct {
	recorder *Recorder

	mu     sync.Mutex
	closed bool

	announcement []byte

	queue   [][]byte
	pending []byte
	meter   *audiolevel.Meter
	// refilling: a fila esvaziou (ou a ligação começou); espera juntar a reserva.
	refilling bool
	queued    int // bytes em queue + pending

	now   func() time.Time
	stats OperatorAudioStats
	// lastWrite é o instante do último quadro recebido do app (zero = nenhum ainda).
	lastWrite time.Time
}

func newOutboundAudio(recorder *Recorder) *outboundAudio {
	return &outboundAudio{recorder: recorder, now: time.Now, refilling: true}
}

// OperatorAudioStats resume, por ligação, o áudio do atendente (app) para o
// WhatsApp e do WhatsApp para o app. Só conta; não muda o som.
type OperatorAudioStats struct {
	// Frames: quadros pedidos pelo codificador (ritmo de 60 ms), fora do anúncio.
	Frames int
	// ZeroFilled: quadros completados com zeros porque o app não mandou áudio a tempo (falta).
	ZeroFilled int
	// MutedFrames: quadros recebidos do app só com zeros (mudo/espera por escolha); fora do limite.
	MutedFrames int
	// QueueDrops: pedaços do app descartados porque a fila encheu.
	QueueDrops int
	// AnnouncementDrops: pedaços do app descartados enquanto o anúncio toca (esperado; fora do limite).
	AnnouncementDrops int
	// ChannelDrops: quadros WhatsApp→app descartados porque o canal do app encheu.
	ChannelDrops int
	// MaxGapMs: maior intervalo entre pedaços recebidos do app.
	MaxGapMs int64
}

// Limite aceitável PROVISÓRIO por ligação (card 6b1c0cc5, revisar com ligações reais):
// zeros completados ≤ 2% dos quadros e nenhum descarte de fila.
const maxZeroFilledPercent = 2

// WithinLimit diz se a ligação ficou dentro do limite provisório.
func (s OperatorAudioStats) WithinLimit() bool {
	return s.QueueDrops == 0 && s.ZeroFilled*100 <= s.Frames*maxZeroFilledPercent
}

// Stats devolve uma cópia dos contadores.
func (o *outboundAudio) Stats() OperatorAudioStats {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.stats
}

func (o *outboundAudio) countChannelDrop() {
	o.mu.Lock()
	o.stats.ChannelDrops++
	o.mu.Unlock()
}

// appActive: o app mandou áudio há pouco; fora disso não há o que medir.
func (o *outboundAudio) appActive() bool {
	return !o.lastWrite.IsZero() && o.now().Sub(o.lastWrite) <= operatorActiveWindow
}

// reserveStale: o app parou de mandar; o que ficou na fila toca agora, não depois.
func (o *outboundAudio) reserveStale() bool {
	return o.queued > 0 && !o.lastWrite.IsZero() && o.now().Sub(o.lastWrite) >= operatorIdleAfter
}

func allZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func (o *outboundAudio) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	o.mu.Lock()

	if o.closed {
		o.mu.Unlock()
		return 0, io.EOF
	}

	n := 0
	announcing := len(o.announcement) > 0
	waitingReserve := false
	switch {
	case announcing:
		n = copy(p, o.announcement)
		o.announcement = o.announcement[n:]
	case o.refilling && o.queued < operatorReserveBytes && len(o.queue) < operatorQueueFrames && !o.reserveStale():
		// juntando a reserva: sai silêncio de propósito; não é falta e não entra na conta
		waitingReserve = true
	default:
		o.refilling = false
		for n < len(p) {
			if len(o.pending) == 0 {
				if len(o.queue) == 0 {
					break
				}
				o.pending = o.queue[0]
				o.queue[0] = nil
				o.queue = o.queue[1:]
			}
			copied := copy(p[n:], o.pending)
			o.pending = o.pending[copied:]
			o.queued -= copied
			n += copied
		}
		if n < len(p) {
			o.refilling = true
		}
	}

	if !announcing && !waitingReserve && o.appActive() {
		o.stats.Frames++
		if n < len(p) {
			o.stats.ZeroFilled++
		}
	}
	clear(p[n:])
	recorder, meter := o.recorder, o.meter
	o.mu.Unlock()

	if n > 0 {
		if meter != nil {
			meter.Add(pcm16ToFloat(p[:n]))
		}
		if recorder != nil {
			recorder.WriteOperatorAudio(p)
		}
	}
	return len(p), nil
}

func (o *outboundAudio) Close() error {
	o.mu.Lock()
	o.closed = true
	o.announcement, o.queue, o.pending, o.queued = nil, nil, nil, 0
	o.mu.Unlock()
	return nil
}

func (o *outboundAudio) writeOperator(frame []byte) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.closed {
		return fmt.Errorf("call: queue operator audio: %w", io.ErrClosedPipe)
	}

	at := o.now()
	if !o.lastWrite.IsZero() {
		if gap := at.Sub(o.lastWrite).Milliseconds(); gap > o.stats.MaxGapMs {
			o.stats.MaxGapMs = gap
		}
	}
	o.lastWrite = at
	if allZero(frame) {
		o.stats.MutedFrames++
	}

	if len(o.announcement) > 0 {
		o.stats.AnnouncementDrops++
		return nil
	}

	if len(o.queue) >= operatorQueueFrames {
		o.queued -= len(o.queue[0])
		copy(o.queue, o.queue[1:])
		o.queue = o.queue[:len(o.queue)-1]
		o.stats.QueueDrops++
	}
	o.queue = append(o.queue, frame)
	o.queued += len(frame)
	return nil
}

func (o *outboundAudio) clearOperator() {
	o.mu.Lock()
	o.queue, o.pending, o.queued = nil, nil, 0
	o.refilling = true
	o.lastWrite = time.Time{}
	o.mu.Unlock()
}

func (o *outboundAudio) playAnnouncement(pcm []byte) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.closed {
		return fmt.Errorf("call: play announcement: %w", io.ErrClosedPipe)
	}

	o.announcement = pcm
	o.queue, o.pending, o.queued = nil, nil, 0
	o.refilling = true
	o.lastWrite = time.Time{}
	return nil
}

var _ io.ReadCloser = (*outboundAudio)(nil)

// pcm16ToFloat converte PCM 16-bit little-endian em float32 [-1, 1] (só para medir).
func pcm16ToFloat(b []byte) []float32 {
	out := make([]float32, len(b)/2)
	for i := range out {
		out[i] = float32(int16(uint16(b[2*i])|uint16(b[2*i+1])<<8)) / 32768
	}
	return out
}
