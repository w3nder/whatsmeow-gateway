package call

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"
)

const statsFrameBytes = 1920

func frameOf(v byte) []byte { return bytes.Repeat([]byte{v}, statsFrameBytes) }

func readTick(t *testing.T, o *outboundAudio) {
	t.Helper()
	if _, err := o.Read(make([]byte, statsFrameBytes)); err != nil {
		t.Fatal(err)
	}
}

func TestStatsCountZeroFilledFramesWhenTheQueueRunsDry(t *testing.T) {
	o := newOutboundAudio(nil)
	_ = o.writeOperator(frameOf(1))
	_ = o.writeOperator(frameOf(1)) // junta a reserva de 120 ms
	readTick(t, o)                  // consome o 1º quadro do app
	readTick(t, o)                  // consome o 2º
	readTick(t, o)                  // fila vazia: completa com zeros (falta)
	readTick(t, o)                  // espera a reserva de novo: silêncio de propósito, não conta

	s := o.Stats()
	if s.Frames != 3 || s.ZeroFilled != 1 {
		t.Fatalf("Frames=%d ZeroFilled=%d, want 3 and 1", s.Frames, s.ZeroFilled)
	}
	if s.WithinLimit() {
		t.Fatal("1 de 3 quadros com zeros deveria estar fora do limite")
	}
}

func TestStatsMutedFramesAreNotAFault(t *testing.T) {
	o := newOutboundAudio(nil)
	_ = o.writeOperator(frameOf(0)) // reserva inicial de 120 ms
	for i := 0; i < 3; i++ {
		_ = o.writeOperator(frameOf(0)) // app mudo manda zeros no ritmo
		readTick(t, o)
	}
	s := o.Stats()
	if s.MutedFrames != 4 || s.ZeroFilled != 0 {
		t.Fatalf("MutedFrames=%d ZeroFilled=%d, want 4 and 0", s.MutedFrames, s.ZeroFilled)
	}
	if !s.WithinLimit() {
		t.Fatal("mudo não pode contar como corte")
	}
}

func TestStatsCountQueueDropsAndMaxGap(t *testing.T) {
	o := newOutboundAudio(nil)
	clock := time.Unix(0, 0)
	o.now = func() time.Time { return clock }

	_ = o.writeOperator(frameOf(1))
	clock = clock.Add(240 * time.Millisecond)
	for i := 0; i < operatorQueueFrames+2; i++ {
		_ = o.writeOperator(frameOf(1))
	}
	s := o.Stats()
	if s.QueueDrops != 3 {
		t.Fatalf("QueueDrops=%d, want 3", s.QueueDrops)
	}
	if s.MaxGapMs != 240 {
		t.Fatalf("MaxGapMs=%d, want 240", s.MaxGapMs)
	}
	if s.WithinLimit() {
		t.Fatal("descarte de fila deveria estar fora do limite")
	}
}

func TestStatsAnnouncementDropsStayOutOfTheLimit(t *testing.T) {
	o := newOutboundAudio(nil)
	_ = o.playAnnouncement(frameOf(1))
	_ = o.writeOperator(frameOf(1))
	readTick(t, o) // quadro do anúncio: não conta como quadro do atendente

	s := o.Stats()
	if s.AnnouncementDrops != 1 || s.Frames != 0 || s.QueueDrops != 0 {
		t.Fatalf("stats = %+v", s)
	}
	if !s.WithinLimit() {
		t.Fatal("descarte durante o anúncio não entra no limite")
	}
}

func TestStatsChannelDrops(t *testing.T) {
	o := newOutboundAudio(nil)
	o.countChannelDrop()
	if got := o.Stats().ChannelDrops; got != 1 {
		t.Fatalf("ChannelDrops=%d, want 1", got)
	}
}

func TestOperatorAudioStatsLogLine(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	logOperatorAudioStats(log, "call-1", OperatorAudioStats{Frames: 100, ZeroFilled: 1})
	out := buf.String()
	for _, want := range []string{"call: operator audio stats", "call_id=call-1", "zero_filled=1", "within_limit=true"} {
		if !strings.Contains(out, want) {
			t.Fatalf("log %q sem %q", out, want)
		}
	}
}

func readOne(t *testing.T, o *outboundAudio) byte {
	t.Helper()
	p := make([]byte, statsFrameBytes)
	if _, err := o.Read(p); err != nil {
		t.Fatal(err)
	}
	return p[0]
}

// C7 do card 6b1c0cc5: com a fila vazia, só volta a consumir com 120 ms (3840 bytes) juntos.
func TestOperatorReserveWaitsFor120msAfterTheQueueRunsDry(t *testing.T) {
	o := newOutboundAudio(nil)

	_ = o.writeOperator(frameOf(1)) // 1920 B < 3840 B
	if got := readOne(t, o); got != 0 {
		t.Fatalf("saiu áudio com só 60 ms na reserva: %d", got)
	}
	if s := o.Stats(); s.ZeroFilled != 0 || s.Frames != 0 {
		t.Fatalf("Frames=%d ZeroFilled=%d, want 0 e 0: esperar a reserva não é falta", s.Frames, s.ZeroFilled)
	}

	_ = o.writeOperator(frameOf(2)) // agora 3840 B
	if got := readOne(t, o); got != 1 {
		t.Fatalf("reserva cheia: want o 1º quadro (1), got %d (o quadro guardado não pode se perder)", got)
	}
	if got := readOne(t, o); got != 2 {
		t.Fatalf("want o 2º quadro (2), got %d", got)
	}

	// falta de verdade (fila vazia no tique): volta a segurar até juntar 120 ms
	if got := readOne(t, o); got != 0 {
		t.Fatalf("fila vazia deveria sair silêncio, got %d", got)
	}
	_ = o.writeOperator(frameOf(3))
	if got := readOne(t, o); got != 0 {
		t.Fatalf("após esvaziar, saiu áudio com 60 ms: %d", got)
	}
	_ = o.writeOperator(frameOf(4))
	if got := readOne(t, o); got != 3 {
		t.Fatalf("want 3, got %d", got)
	}
}

func TestOperatorReserveIsMeasuredInBytesNotChunks(t *testing.T) {
	o := newOutboundAudio(nil)
	for i := 0; i < 3; i++ { // 3 pedaços de 1000 B = 3000 B < 3840 B
		_ = o.writeOperator(bytes.Repeat([]byte{7}, 1000))
	}
	if got := readOne(t, o); got != 0 {
		t.Fatalf("3 pedaços pequenos (3000 B) não completam a reserva: %d", got)
	}
	_ = o.writeOperator(bytes.Repeat([]byte{7}, 1000)) // 4000 B
	if got := readOne(t, o); got != 7 {
		t.Fatalf("com 4000 B a reserva está cheia: got %d", got)
	}
}

func TestOperatorReserveReleasesWhenSmallChunksFillTheQueue(t *testing.T) {
	o := newOutboundAudio(nil)
	for i := 0; i < operatorQueueFrames; i++ {
		_ = o.writeOperator(bytes.Repeat([]byte{7}, 40)) // 50 x 40 = 2000 B < reserva
	}
	buf := make([]byte, 40)
	if _, err := o.Read(buf); err != nil {
		t.Fatal(err)
	}
	if buf[0] != 7 {
		t.Fatal("fila cheia de pedaços pequenos deve tocar, não ficar presa na reserva")
	}
}

func TestOperatorReserveReleasesStrandedAudioWhenTheAppGoesQuiet(t *testing.T) {
	clock := time.Unix(1000, 0)
	o := newOutboundAudio(nil)
	o.now = func() time.Time { return clock }
	_ = o.writeOperator(bytes.Repeat([]byte{9}, 1920)) // 60 ms, abaixo da reserva
	buf := make([]byte, 1920)
	_, _ = o.Read(buf)
	if buf[0] != 0 {
		t.Fatal("dentro dos 120 ms ainda deve segurar a reserva")
	}
	clock = clock.Add(operatorIdleAfter)
	_, _ = o.Read(buf)
	if buf[0] != 9 {
		t.Fatal("app parado: o áudio que sobrou deve tocar, não ficar para a próxima fala")
	}
}

func TestStatsIgnoreTicksWhileTheAppIsNotSending(t *testing.T) {
	o := newOutboundAudio(nil)
	readTick(t, o)
	readTick(t, o)
	if s := o.Stats(); s.Frames != 0 || s.ZeroFilled != 0 {
		t.Fatalf("sem app enviando: Frames=%d ZeroFilled=%d, want 0", s.Frames, s.ZeroFilled)
	}
	_ = o.writeOperator(frameOf(1))
	o.clearOperator()
	readTick(t, o)
	if s := o.Stats(); s.Frames != 0 {
		t.Fatalf("após desanexar não conta: Frames=%d", s.Frames)
	}
}

func TestOperatorReserveIsNotRearmedWhenTheQueueDrainsExactly(t *testing.T) {
	o := newOutboundAudio(nil)
	_ = o.writeOperator(frameOf(1))
	_ = o.writeOperator(frameOf(1)) // reserva de 120 ms
	readTick(t, o)
	readTick(t, o) // esvazia a fila na medida certa
	_ = o.writeOperator(frameOf(5))
	buf := make([]byte, statsFrameBytes)
	_, _ = o.Read(buf)
	if buf[0] != 5 {
		t.Fatal("fila zerada sem falta não deve armar a reserva de novo")
	}
}

// Achado do code-review: depois que o app para de falar, a cauda de ociosidade não vira falta.
func TestStatsIdleTailAfterTheAppStopsIsNotAFault(t *testing.T) {
	o := newOutboundAudio(nil)
	now := time.Unix(1000, 0)
	o.now = func() time.Time { return now }
	_ = o.writeOperator(frameOf(1))
	_ = o.writeOperator(frameOf(1))
	readTick(t, o)
	readTick(t, o)
	for i := 0; i < 16; i++ { // app parou: 960 ms de quadros pedidos sem nada na fila
		now = now.Add(60 * time.Millisecond)
		readTick(t, o)
	}
	if s := o.Stats(); s.ZeroFilled > 4 {
		t.Fatalf("ZeroFilled=%d: a pausa do app foi contada como falta", s.ZeroFilled)
	}
}
