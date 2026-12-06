package call_test

import (
	"encoding/binary"
	"errors"
	"io"

	voip "github.com/w3nder/whatsmeow-voip"

	"github.com/w3nder/whatsmeow-gateway/internal/call"
)

type pcmSource struct {
	r   io.ReadCloser
	buf []byte
	pcm []int16
}

func newPCMSource(r io.ReadCloser) *pcmSource {
	return &pcmSource{r: r, buf: make([]byte, call.FrameSamples*2), pcm: make([]int16, call.FrameSamples)}
}

func (s *pcmSource) ReadFrame() ([]float32, error) {
	n, err := io.ReadFull(s.r, s.buf)
	if n == 0 {
		return nil, err
	}
	clear(s.buf[n:])
	for i := range s.pcm {
		s.pcm[i] = int16(binary.LittleEndian.Uint16(s.buf[2*i:]))
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		err = nil
	}
	return voip.PCM16ToFloat32(s.pcm), err
}
