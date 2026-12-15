// Package audiolevel mede e nivela a voz de uma ligação.
//
// Meter mede RMS e pico (dBFS) de quadros float32 em [-1, 1].
// Leveler sobe a voz baixa até um alvo de RMS, sem clipping e sem
// amplificar ruído de fundo.
package audiolevel

import (
	"math"
	"sync"
	"sync/atomic"
)

const (
	// SilenceDBFS é o piso: abaixo disso a faixa é tratada como sem áudio.
	SilenceDBFS = -90.0

	// TargetDBFS é o RMS de fala que o nivelador procura.
	TargetDBFS = -18.0
	// MaxGainDB é o ganho máximo aplicado.
	MaxGainDB = 24.0
	// NoiseCeilingDBFS: o ganho nunca leva o ruído de fundo acima disso.
	NoiseCeilingDBFS = -45.0
	// SpeechAboveFloorDB: quadro conta como fala se passa do piso por tanto.
	SpeechAboveFloorDB = 10.0
	// SpeechMinDBFS: abaixo disso nunca é fala.
	SpeechMinDBFS = -65.0

	floorRiseDBPerSec = 3.0 // o piso de ruído sobe no máximo assim
	// Ceiling é a amplitude máxima depois do limitador.
	Ceiling = 0.98

	attackSeconds  = 0.05 // descida de ganho (voz alta): rápida
	releaseSeconds = 1.0  // subida de ganho (voz baixa): lenta
	envSeconds     = 0.4  // suavização do nível de fala
)

// Meter acumula RMS e pico de uma faixa.
type Meter struct {
	mu      sync.Mutex
	sumSq   float64
	n       int64
	peakAbs float64
}

// Add acumula um quadro.
func (m *Meter) Add(frame []float32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range frame {
		v := float64(s)
		m.sumSq += v * v
		if a := math.Abs(v); a > m.peakAbs {
			m.peakAbs = a
		}
	}
	m.n += int64(len(frame))
}

// RMSDBFS devolve o RMS acumulado em dBFS (SilenceDBFS se vazio).
func (m *Meter) RMSDBFS() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.n == 0 {
		return SilenceDBFS
	}
	return toDB(math.Sqrt(m.sumSq / float64(m.n)))
}

// PeakDBFS devolve o pico acumulado em dBFS (SilenceDBFS se vazio).
func (m *Meter) PeakDBFS() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.n == 0 {
		return SilenceDBFS
	}
	return toDB(m.peakAbs)
}

// Silent diz se a faixa não teve áudio (sem quadros ou RMS < SilenceDBFS).
func (m *Meter) Silent() bool { return m.RMSDBFS() <= SilenceDBFS }

// FrameRMSDBFS devolve o RMS de um quadro em dBFS.
func FrameRMSDBFS(frame []float32) float64 {
	var m Meter
	m.Add(frame)
	return m.RMSDBFS()
}

func toDB(lin float64) float64 {
	if lin <= 0 {
		return SilenceDBFS
	}
	db := 20 * math.Log10(lin)
	if db < SilenceDBFS {
		return SilenceDBFS
	}
	return db
}

// Leveler aplica ganho adaptativo. Não é seguro para uso concorrente:
// um por ligação, chamado pelo mesmo callback de recepção.
type Leveler struct {
	sampleRate int
	gainDB     float64
	gainPub    atomic.Uint64 // cópia de gainDB para leitura concorrente (GainDB)
	envPow     float64       // potência de fala suavizada (só quadros com fala)
	floorDB    float64       // piso de ruído acompanhado
	haveFloor  bool
}

// NewLeveler cria um nivelador para a taxa de amostragem dada.
func NewLeveler(sampleRate int) *Leveler {
	return &Leveler{sampleRate: sampleRate}
}

// GainDB devolve o ganho atual em dB.
func (l *Leveler) GainDB() float64 { return math.Float64frombits(l.gainPub.Load()) }

// Process devolve uma CÓPIA nivelada do quadro (o original não é alterado:
// o quadro de lc.Receive é compartilhado). O slice devolvido é novo a cada
// chamada (o fluxo de IA retém o quadro).
//
// Piso de ruído: mínimo do RMS por quadro; desce na hora e sobe no máximo
// 3 dB/s. Só quadros pelo menos 10 dB acima do piso (fala) mexem no ganho, e
// o ganho aplicado nunca leva o fundo acima de NoiseCeilingDBFS.
func (l *Leveler) Process(frame []float32) []float32 {
	if len(frame) == 0 {
		return frame
	}
	out := make([]float32, len(frame))

	rms := FrameRMSDBFS(frame)
	dt := float64(len(frame)) / float64(l.sampleRate)

	switch {
	case !l.haveFloor:
		l.floorDB, l.haveFloor = rms, true
	case rms < l.floorDB:
		l.floorDB = rms
	default:
		l.floorDB = math.Min(rms, l.floorDB+floorRiseDBPerSec*dt)
	}

	speech := rms >= l.floorDB+SpeechAboveFloorDB && rms > SpeechMinDBFS
	bg := l.floorDB
	if !speech && rms > bg {
		bg = rms // ruído que acabou de subir: já conta
	}
	cap := NoiseCeilingDBFS - bg
	if cap > MaxGainDB {
		cap = MaxGainDB
	}
	if cap < 0 {
		cap = 0
	}

	if speech {
		p := math.Pow(10, rms/10)
		if l.envPow == 0 {
			l.envPow = p
		} else {
			l.envPow += (p - l.envPow) * (1 - math.Exp(-dt/envSeconds))
		}
		want := TargetDBFS - 10*math.Log10(l.envPow)
		// só levanta voz baixa, nunca atenua
		if want < 0 {
			want = 0
		}
		if want > MaxGainDB {
			want = MaxGainDB
		}
		tau := releaseSeconds
		if want < l.gainDB {
			tau = attackSeconds
		}
		l.gainDB += (want - l.gainDB) * (1 - math.Exp(-dt/tau))
		l.gainPub.Store(math.Float64bits(l.gainDB))
	}

	gain := math.Min(l.gainDB, cap)
	if gain < 0.01 {
		copy(out, frame) // sem ganho: passa o quadro como veio (cópia)
		return out
	}
	g := float32(math.Pow(10, gain/20))
	for i, x := range frame {
		out[i] = softLimit(x * g)
	}
	return out
}

// softLimit passa o sinal intacto até 0,7 e comprime suavemente até Ceiling.
func softLimit(x float32) float32 {
	const knee = 0.7
	a := x
	if a < 0 {
		a = -a
	}
	if a <= knee {
		return x
	}
	over := float64(a) - knee
	room := Ceiling - knee
	y := float32(knee + room*math.Tanh(over/room))
	if x < 0 {
		return -y
	}
	return y
}
