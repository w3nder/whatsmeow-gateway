package call_test

import (
	"bytes"
	"encoding/binary"
	"log/slog"
	"math"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/w3nder/whatsmeow-gateway/internal/audiolevel"
	"github.com/w3nder/whatsmeow-gateway/internal/call"
)

const agFrame = 320 // 20 ms a 16 kHz

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// agSpeech gera n quadros de "fala" (seno 220 Hz com envelope de 4 Hz) em rmsDBFS.
func agSpeech(frames int, rmsDBFS float64) [][]float32 {
	total := frames * agFrame
	raw := make([]float32, total)
	for i := range raw {
		t := float64(i) / call.SampleRate
		env := 0.6 + 0.4*math.Sin(2*math.Pi*4*t)
		raw[i] = float32(env * math.Sin(2*math.Pi*220*t))
	}
	scale := math.Pow(10, (rmsDBFS-audiolevel.FrameRMSDBFS(raw))/20)
	rng := rand.New(rand.NewSource(7))
	out := make([][]float32, frames)
	for f := range out {
		q := make([]float32, agFrame)
		for i := range q {
			q[i] = float32(float64(raw[f*agFrame+i]) * scale)
			if (f*agFrame+i)%call.SampleRate >= call.SampleRate*8/10 { // pausa em ruído a -70
				q[i] = float32(rng.NormFloat64() * 0.000316)
			}
		}
		out[f] = q
	}
	return out
}

type agRun struct {
	m     *call.Manager
	lc    *fakeCall
	logs  *syncBuf
	store *memStore
	out   [][]float32
}

// agStart abre uma ligação com o nivelador ligado ou desligado e um leitor do stream.
func agStart(t *testing.T, disable bool) (*agRun, func() [][]float32) {
	t.Helper()
	return agStartOpts(t, disable, true)
}

func agStartOpts(t *testing.T, disable, record bool) (*agRun, func() [][]float32) {
	t.Helper()
	logs := &syncBuf{}
	store := newMemStore()
	m := call.NewManager(&memPublisher{}, store,
		func(string) call.Identity { return call.Identity{TenantID: "t1"} },
		nil, nil,
		call.Options{TmpDir: t.TempDir(), Record: record, Now: time.Now, DisableAutoGain: disable},
		slog.New(slog.NewTextHandler(logs, nil)),
	)
	t.Cleanup(func() { m.WaitForRecordings(10 * time.Second) })
	caller := &fakeCaller{}
	m.Attach("chan-a", caller)
	lc := &fakeCall{id: "C1"}
	caller.fireIncoming(lc)

	stream, detach, ok := m.AttachStream("chan-a", "C1")
	if !ok {
		t.Fatal("AttachStream returned false")
	}
	t.Cleanup(detach)

	var mu sync.Mutex
	var got [][]float32
	done := make(chan struct{})
	go func() {
		defer close(done)
		for fr := range stream.Audio() {
			mu.Lock()
			got = append(got, fr)
			mu.Unlock()
		}
	}()
	collect := func() [][]float32 {
		lc.fireEnd("hangup")
		m.WaitForRecordings(5 * time.Second)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
		mu.Lock()
		defer mu.Unlock()
		return got
	}
	return &agRun{m: m, lc: lc, logs: logs, store: store}, collect
}

func feed(r *agRun, frames [][]float32) {
	for _, f := range frames {
		r.lc.feedAudio(f)
		time.Sleep(200 * time.Microsecond) // o stream descarta se o canal enche
	}
}

func tailRMS(frames [][]float32, n int) float64 {
	if len(frames) < n {
		n = len(frames)
	}
	var m audiolevel.Meter
	for _, f := range frames[len(frames)-n:] {
		m.Add(f)
	}
	return m.RMSDBFS()
}

func TestManagerPeerSpeechReachesTargetLevel(t *testing.T) {
	for _, in := range []float64{-40, -30, -25} {
		r, collect := agStart(t, false)
		feed(r, agSpeech(500, in)) // 10 s
		out := collect()
		if len(out) < 300 {
			t.Fatalf("in=%.0f: só %d quadros chegaram no stream", in, len(out))
		}
		if got := tailRMS(speechOnly(out), 100); got < -20 || got > -16 {
			t.Errorf("in=%.0f dBFS: voz saiu a %.1f dBFS, quero -20..-16", in, got)
		}
	}
}

func TestAutoGainDisabledPassesThrough(t *testing.T) {
	r, collect := agStart(t, true)
	src := agSpeech(200, -40)
	feed(r, src)
	out := collect()
	if len(out) == 0 {
		t.Fatal("nenhum quadro no stream")
	}
	for i, f := range out {
		for j := range f {
			if f[j] != src[i][j] {
				t.Fatalf("quadro %d amostra %d mudou com SIPBRIDGE_AUTOGAIN=0: %v -> %v", i, j, src[i][j], f[j])
			}
		}
	}
	if !strings.Contains(r.logs.String(), "autogain=false") {
		t.Errorf("log de níveis deveria dizer autogain=false:\n%s", r.logs.String())
	}
}

// wavRMS mede o RMS (dBFS) de um WAV PCM16 mono (cabeçalho de 44 bytes).
func wavRMS(b []byte) float64 {
	var m audiolevel.Meter
	data := b[44:]
	fr := make([]float32, 0, len(data)/2)
	for i := 0; i+1 < len(data); i += 2 {
		fr = append(fr, float32(int16(binary.LittleEndian.Uint16(data[i:])))/32768)
	}
	m.Add(fr)
	return m.RMSDBFS()
}

func TestRecorderPeerTrackIsLevelled(t *testing.T) {
	r, collect := agStart(t, false)
	feed(r, agSpeech(500, -40))
	collect()
	b, ok := r.store.object("calls/chan-a/C1-peer.wav")
	if !ok {
		t.Fatal("faixa do cliente não foi gravada")
	}
	// A gravação inteira inclui a subida do ganho; o trecho todo tem de passar de -30.
	if got := wavRMS(b); got < -30 {
		t.Errorf("faixa gravada a %.1f dBFS: o nivelador não chegou na gravação (entrada -40)", got)
	}
}

func TestSilentTrackIsFlagged(t *testing.T) {
	t.Run("peer", func(t *testing.T) {
		r, collect := agStart(t, false)
		silence := make([][]float32, 100)
		for i := range silence {
			silence[i] = make([]float32, agFrame)
		}
		feed(r, silence)
		collect()
		if !strings.Contains(r.logs.String(), " sem_audio=true") {
			t.Errorf("faixa muda do cliente deveria registrar sem_audio=true:\n%s", r.logs.String())
		}
	})
	t.Run("operator", func(t *testing.T) {
		r, collect := agStart(t, false)
		feed(r, agSpeech(100, -30))
		collect()
		logs := r.logs.String()
		if !strings.Contains(logs, "op_sem_audio=true") || !strings.Contains(logs, " sem_audio=false") {
			t.Errorf("atendente mudo: quer op_sem_audio=true e sem_audio=false:\n%s", logs)
		}
	})
}

func TestCallEndedBeforeAudioLogsWithoutPanic(t *testing.T) {
	r, collect := agStart(t, false)
	collect() // encerra sem nenhum quadro
	logs := r.logs.String()
	if !strings.Contains(logs, " sem_audio=true") || !strings.Contains(logs, "op_sem_audio=true") {
		t.Errorf("sem quadros: quer sem_audio=true e op_sem_audio=true:\n%s", logs)
	}
}

func TestManagerPeerSpeechWithoutRecording(t *testing.T) {
	r, collect := agStartOpts(t, false, false)
	feed(r, agSpeech(500, -40))
	out := collect()
	if got := tailRMS(speechOnly(out), 100); got < -20 || got > -16 {
		t.Errorf("sem gravação a voz saiu a %.1f dBFS, quero -20..-16", got)
	}
}

func TestManagerQueuedFramesIntact(t *testing.T) {
	// quadros ficam na fila do stream sem leitura; cada um tem de continuar
	// igual ao que um nivelador novo produziria (nenhum buffer reaproveitado).
	logs := &syncBuf{}
	m := call.NewManager(&memPublisher{}, newMemStore(),
		func(string) call.Identity { return call.Identity{TenantID: "t1"} },
		nil, nil,
		call.Options{TmpDir: t.TempDir(), Record: false, Now: time.Now},
		slog.New(slog.NewTextHandler(logs, nil)))
	caller := &fakeCaller{}
	m.Attach("chan-a", caller)
	lc := &fakeCall{id: "C1"}
	caller.fireIncoming(lc)
	stream, detach, _ := m.AttachStream("chan-a", "C1")
	defer detach()

	src := agSpeech(45, -40)
	ref := audiolevel.NewLeveler(call.SampleRate)
	for _, f := range src {
		lc.feedAudio(f)
	}
	for i, f := range src {
		want := ref.Process(f)
		got := <-stream.Audio()
		for j := range want {
			if got[j] != want[j] {
				t.Fatalf("quadro %d amostra %d mudou na fila: %v != %v", i, j, got[j], want[j])
			}
		}
	}
}

func TestManagerLevelerPerCall(t *testing.T) {
	m := call.NewManager(&memPublisher{}, newMemStore(),
		func(string) call.Identity { return call.Identity{TenantID: "t1"} },
		nil, nil,
		call.Options{TmpDir: t.TempDir(), Record: false, Now: time.Now},
		slog.New(slog.NewTextHandler(&syncBuf{}, nil)))
	caller := &fakeCaller{}
	m.Attach("chan-a", caller)
	quiet, loud := &fakeCall{id: "C1"}, &fakeCall{id: "C2"}
	caller.fireIncoming(quiet)
	caller.fireIncoming(loud)
	sq, d1, _ := m.AttachStream("chan-a", "C1")
	defer d1()
	sl, d2, _ := m.AttachStream("chan-a", "C2")
	defer d2()

	var wg sync.WaitGroup
	var outQ, outL [][]float32
	read := func(s *call.Stream, dst *[][]float32) {
		defer wg.Done()
		for f := range s.Audio() {
			*dst = append(*dst, f)
		}
	}
	wg.Add(2)
	go read(sq, &outQ)
	go read(sl, &outL)
	srcQ, srcL := agSpeech(500, -40), agSpeech(500, -12)
	for i := range srcQ {
		quiet.feedAudio(srcQ[i])
		loud.feedAudio(srcL[i])
		time.Sleep(200 * time.Microsecond)
	}
	quiet.fireEnd("hangup")
	loud.fireEnd("hangup")
	wg.Wait()

	if got := tailRMS(speechOnly(outQ), 100); got < -20 || got > -16 {
		t.Errorf("ligação baixa saiu a %.1f dBFS, quero -20..-16", got)
	}
	if in, got := tailRMS(speechOnly(srcL), 100), tailRMS(speechOnly(outL), 100); got-in > 0.1 {
		t.Errorf("ligação alta ganhou %.2f dB com o nivelador da outra ligação", got-in)
	}
}

func TestOperatorAudioUnchanged(t *testing.T) {
	m, lc, source, store := trackedRecordedCall(t)
	stream, detach, ok := m.AttachStream("chan-a", "C1")
	if !ok {
		t.Fatal("AttachStream returned false")
	}
	defer detach()
	loud := make([]byte, call.FrameSamples*2)
	for i := 0; i < len(loud); i += 2 {
		loud[i], loud[i+1] = 0x00, 0x08 // 0x0800 = 2048: baixo, sem ganho
	}
	for i := 0; i < 2; i++ {
		if err := stream.WriteAudio(loud); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		for i, v := range readFrame(t, source) {
			if v != 0.0625 {
				t.Fatalf("amostra %d do áudio do atendente = %v, quer 0,0625 (sem ganho)", i, v)
			}
		}
	}
	lc.fireEnd("hangup")
	m.WaitForRecordings(5 * time.Second)
	op, ok := store.object("calls/chan-a/C1-operator.wav")
	if !ok {
		t.Fatal("faixa do atendente não gravada")
	}
	if s := wavSample(op, 0); s != 2048 {
		t.Errorf("faixa do atendente = %d, quer 2048 (sem ganho)", s)
	}
}

func TestCallEndLogsLevels(t *testing.T) {
	r, collect := agStart(t, false)
	feed(r, agSpeech(200, -30))
	collect()
	logs := r.logs.String()
	for _, want := range []string{"call: audio levels", "peer_in_rms_dbfs=", "peer_out_rms_dbfs=", "op_rms_dbfs=", "gain_db=", "sem_audio=false"} {
		if !strings.Contains(logs, want) {
			t.Errorf("log de encerramento sem %q:\n%s", want, logs)
		}
	}
}

// speechOnly tira as pausas (quadros em ruído de fundo) antes de medir a fala.
func speechOnly(frames [][]float32) [][]float32 {
	var out [][]float32
	for _, f := range frames {
		if audiolevel.FrameRMSDBFS(f) > -65 {
			out = append(out, f)
		}
	}
	return out
}
