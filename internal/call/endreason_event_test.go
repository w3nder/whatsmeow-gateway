package call_test

import (
	"testing"
	"time"

	"github.com/w3nder/whatsmeow-gateway/internal/call"
)

func endedOf(t *testing.T, raw string) call.Event {
	t.Helper()
	pub := &memPublisher{}
	m := newTestManager(t, pub, newMemStore(), time.Now)
	caller := &fakeCaller{}
	m.Attach("chan-a", caller)
	lc := &fakeCall{id: "C1", peer: "5511888888888@s.whatsapp.net"}
	caller.fireIncoming(lc)
	lc.fireEnd(raw)
	ended := pub.typed(call.EventEnded)
	if len(ended) != 1 {
		t.Fatalf("got %d ended events, want 1", len(ended))
	}
	return ended[0]
}

func TestEventoEndedPadronizaMotivoEGuardaOTextoOriginal(t *testing.T) {
	evt := endedOf(t, "timeout")
	if evt.Reason != "no_answer" || evt.RawReason != "timeout" {
		t.Errorf("reason=%q rawReason=%q, quer no_answer/timeout", evt.Reason, evt.RawReason)
	}
}

func TestEventoEndedOmiteRawReasonQuandoIgualAoMotivo(t *testing.T) {
	evt := endedOf(t, "busy")
	if evt.Reason != "busy" || evt.RawReason != "" {
		t.Errorf("reason=%q rawReason=%q, quer busy sem rawReason", evt.Reason, evt.RawReason)
	}
}

func TestEventoEndedComTextoInéditoViraUnknownComRawReason(t *testing.T) {
	evt := endedOf(t, "motivo_novo_do_whatsapp")
	if evt.Reason != "unknown" || evt.RawReason != "motivo_novo_do_whatsapp" {
		t.Errorf("reason=%q rawReason=%q, quer unknown/motivo_novo_do_whatsapp", evt.Reason, evt.RawReason)
	}
}

func TestEventoEndedMantemOPrimeiroMotivoQuandoOutroChegaDepois(t *testing.T) {
	pub := &memPublisher{}
	m := newTestManager(t, pub, newMemStore(), time.Now)
	caller := &fakeCaller{}
	m.Attach("chan-a", caller)
	lc := &fakeCall{id: "C1", peer: "5511888888888@s.whatsapp.net"}
	caller.fireIncoming(lc)
	lc.fireReady()
	lc.fireEnd("hangup")
	lc.fireEnd("RelayDisconnected")
	ended := pub.typed(call.EventEnded)
	if len(ended) != 1 || ended[0].Reason != "hangup" {
		t.Fatalf("ended = %+v, quer um único ended com hangup", ended)
	}
}
