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
	readTick(t, o)                  // fila vazia: completa com zeros
	readTick(t, o)

	s := o.Stats()
	if s.Frames != 4 || s.ZeroFilled != 2 {
		t.Fatalf("Frames=%d ZeroFilled=%d, want 4 and 2", s.Frames, s.ZeroFilled)
	}
	if s.WithinLimit() {
		t.Fatal("2 de 4 quadros com zeros deveria estar fora do limite")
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
	if s := o.Stats(); s.ZeroFilled != 1 {
		t.Fatalf("ZeroFilled=%d, want 1: o silêncio da reserva conta como completação", s.ZeroFilled)
	}

	_ = o.writeOperator(frameOf(2)) // agora 3840 B
	if got := readOne(t, o); got != 1 {
		t.Fatalf("reserva cheia: want o 1º quadro (1), got %d (o quadro guardado não pode se perder)", got)
	}
	if got := readOne(t, o); got != 2 {
		t.Fatalf("want o 2º quadro (2), got %d", got)
	}

	// esvaziou: volta a segurar até juntar 120 ms de novo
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
