package call

import (
	"log/slog"
	"sync/atomic"
)

const dropLogEvery = 100

// dropCounter conta os pedaços de áudio descartados por fila cheia em um
// sentido da ligação. Vive na ligação (Tracked), não no Stream, porque a mídia
// do app pode reconectar e trocar o Stream no meio da chamada. Seguro com nil.
type dropCounter struct {
	n         atomic.Int64
	log       *slog.Logger
	channelID string
	callID    string
	direction string
}

func newDropCounter(log *slog.Logger, channelID, callID, direction string) *dropCounter {
	return &dropCounter{log: log, channelID: channelID, callID: callID, direction: direction}
}

// add registra um descarte: aviso no 1º e a cada dropLogEvery.
func (d *dropCounter) add() {
	if d == nil {
		return
	}
	n := d.n.Add(1)
	if d.log != nil && (n == 1 || n%dropLogEvery == 0) {
		d.log.Warn("call: audio queue full, dropped oldest frame",
			"channel_id", d.channelID, "call_id", d.callID, "direction", d.direction, "dropped_total", n)
	}
}

func (d *dropCounter) total() int64 {
	if d == nil {
		return 0
	}
	return d.n.Load()
}
