package audiolevel_test

import (
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/w3nder/whatsmeow-gateway/internal/audiolevel"
)

const (
	rate  = 16000
	frame = 320
)

// speech gera "fala" sintética: seno de 220 Hz modulado em 4 Hz, com o RMS
// total ajustado para rmsDBFS.
func speech(n int, rmsDBFS float64, offset int) []float32 {
	out := make([]float32, n)
	for i := range out {
		t := float64(offset+i) / rate
		env := 0.6 + 0.4*math.Sin(2*math.Pi*4*t)
		out[i] = float32(env * math.Sin(2*math.Pi*220*t))
	}
	var m audiolevel.Meter
	m.Add(out)
	scale := math.Pow(10, (rmsDBFS-m.RMSDBFS())/20)
	rng := rand.New(rand.NewSource(7))
	for i := range out {
		out[i] = float32(float64(out[i]) * scale)
		// pausa de 200 ms a cada 1 s, em ruído a -70 dBFS
		if (offset+i)%rate >= rate*8/10 {
			out[i] = float32(rng.NormFloat64() * 0.000316)
		}
	}
	return out
}

func run(l *audiolevel.Leveler, rmsDBFS float64, seconds int) (last []float32, tail *audiolevel.Meter) {
	tail = &audiolevel.Meter{}
	total := seconds * rate
	src := speech(total, rmsDBFS, 0)
	for i := 0; i+frame <= total; i += frame {
		last = l.Process(src[i : i+frame])
		if i >= total-2*rate && audiolevel.FrameRMSDBFS(src[i:i+frame]) > -65 { // últimos 2 s, só fala
			tail.Add(last)
		}
	}
	return last, tail
}

func TestMeterDBFS(t *testing.T) {
	var m audiolevel.Meter
	if !m.Silent() || m.RMSDBFS() != audiolevel.SilenceDBFS {
		t.Fatalf("medidor vazio deve ser sem áudio, RMS=%v", m.RMSDBFS())
	}
	// onda quadrada de amplitude 0,5: RMS = pico = -6,02 dBFS
	f := make([]float32, 100)
	for i := range f {
		f[i] = 0.5
		if i%2 == 1 {
			f[i] = -0.5
		}
	}
	m.Add(f)
	if got := m.RMSDBFS(); math.Abs(got+6.02) > 0.05 {
		t.Errorf("RMS = %.2f, quer -6,02", got)
	}
	if got := m.PeakDBFS(); math.Abs(got+6.02) > 0.05 {
		t.Errorf("pico = %.2f, quer -6,02", got)
	}
	var z audiolevel.Meter
	z.Add(make([]float32, 100))
	if !z.Silent() {
		t.Errorf("zeros devem ser sem áudio")
	}
}

func TestLevelerLiftsQuietSpeech(t *testing.T) {
	for _, in := range []float64{-40, -30, -25} {
		t.Run(fmt.Sprintf("%.0f", in), func(t *testing.T) {
			l := audiolevel.NewLeveler(rate)
			_, tail := run(l, in, 12)
			got := tail.RMSDBFS()
			if got < -20 || got > -16 {
				t.Errorf("fala a %.0f dBFS saiu a %.1f dBFS, quer -20..-16", in, got)
			}
			if tail.PeakDBFS() > 0 {
				t.Errorf("pico %.1f dBFS passa de 0", tail.PeakDBFS())
			}
		})
	}
}

func TestLevelerNoClipping(t *testing.T) {
	l := audiolevel.NewLeveler(rate)
	// fala baixa leva o ganho ao máximo; depois um pico alto súbito.
	run(l, -40, 6)
	loud := speech(rate, -9, 0)
	for i := range loud {
		loud[i] *= 1.0 // fala forte na entrada (dentro de 0 dBFS)
	}
	for i := 0; i+frame <= len(loud); i += frame {
		for _, s := range l.Process(loud[i : i+frame]) {
			if math.Abs(float64(s)) > audiolevel.Ceiling+1e-6 {
				t.Fatalf("amostra %.4f passa do teto %.2f", s, audiolevel.Ceiling)
			}
		}
	}
}

func noiseGain(l *audiolevel.Leveler, db float64, seconds int) (in, out *audiolevel.Meter) {
	rng := rand.New(rand.NewSource(1))
	in, out = &audiolevel.Meter{}, &audiolevel.Meter{}
	noise := make([]float32, frame)
	amp := math.Pow(10, db/20)
	for k := 0; k < seconds*rate/frame; k++ {
		for i := range noise {
			noise[i] = float32(rng.NormFloat64() * amp)
		}
		in.Add(noise)
		out.Add(l.Process(noise))
	}
	return in, out
}

func TestLevelerIgnoresNoise(t *testing.T) {
	for _, db := range []float64{-60, -50, -45} {
		t.Run(fmt.Sprintf("%.0f", db), func(t *testing.T) {
			l := audiolevel.NewLeveler(rate)
			in, out := noiseGain(l, db, 5)
			if d := out.RMSDBFS() - in.RMSDBFS(); d > 1 {
				t.Errorf("ruído a %.0f dBFS subiu %.2f dB (máx 1)", db, d)
			}
		})
	}
	t.Run("fala-40-ruido-55", func(t *testing.T) {
		l := audiolevel.NewLeveler(rate)
		rng := rand.New(rand.NewSource(3))
		var pause audiolevel.Meter
		src := speech(10*rate, -40, 0)
		for i := range src { // fundo a -55 também sob a fala e nas pausas
			n := float32(rng.NormFloat64() * math.Pow(10, -55.0/20))
			if i%rate >= rate*8/10 {
				src[i] = n
			} else {
				src[i] += n
			}
		}
		for i := 0; i+frame <= len(src); i += frame {
			o := l.Process(src[i : i+frame])
			if i >= 5*rate && i%rate >= rate*8/10 {
				pause.Add(o)
			}
		}
		if got := pause.RMSDBFS(); got > -45+0.5 {
			t.Errorf("ruído nas pausas saiu a %.1f dBFS, máx -45", got)
		}
	})
}

func TestLevelerQuietDuringPauses(t *testing.T) {
	l := audiolevel.NewLeveler(rate)
	src := speech(10*rate, -40, 0)
	var pause audiolevel.Meter
	for i := 0; i+frame <= len(src); i += frame {
		o := l.Process(src[i : i+frame])
		if i >= 5*rate && i%rate >= rate*8/10 {
			pause.Add(o)
		}
	}
	if got := pause.RMSDBFS(); got > -45 {
		t.Errorf("pausas saíram a %.1f dBFS, máx -45", got)
	}
}

func TestLevelerOutputNotReused(t *testing.T) {
	l := audiolevel.NewLeveler(rate)
	f := speech(2*frame, -40, 0)
	a := l.Process(f[:frame])
	keep := append([]float32(nil), a...)
	l.Process(f[frame:])
	for i := range a {
		if a[i] != keep[i] {
			t.Fatalf("quadro devolvido foi reaproveitado (amostra %d)", i)
		}
	}
}

func TestLevelerLoudUnchanged(t *testing.T) {
	l := audiolevel.NewLeveler(rate)
	_, tail := run(l, -12, 6)
	if l.GainDB() > 0 {
		t.Errorf("voz alta ganhou %.2f dB", l.GainDB())
	}
	if tail.RMSDBFS() > -12+0.5 {
		t.Errorf("voz alta saiu a %.1f dBFS, mais alta que a entrada", tail.RMSDBFS())
	}
	if tail.PeakDBFS() > 0 {
		t.Errorf("pico %.1f passa de 0 dBFS", tail.PeakDBFS())
	}
}

func TestLevelerDoesNotMutateInput(t *testing.T) {
	l := audiolevel.NewLeveler(rate)
	src := speech(frame, -40, 0)
	want := append([]float32(nil), src...)
	l.Process(src)
	for i := range src {
		if src[i] != want[i] {
			t.Fatalf("quadro de entrada alterado em %d", i)
		}
	}
}
