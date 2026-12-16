package call

import "testing"

func TestNormalizeEndReason(t *testing.T) {
	casos := []struct {
		nome, bruto, direcao string
		atendida             bool
		quer                 string
		conhecido            bool
	}{
		{"recusa do operador", "rejected", DirectionInbound, false, "rejected", true},
		{"ocupado", "busy", DirectionOutbound, false, "busy", true},
		{"timeout vira não atendeu", "timeout", DirectionOutbound, false, "no_answer", true},
		{"enc vira indisponível", "enc", DirectionOutbound, false, "unavailable", true},
		{"atendida em outro aparelho", "accepted_elsewhere", DirectionInbound, false, "accepted_elsewhere", true},
		{"recusada em outro aparelho", "rejected_elsewhere", DirectionInbound, false, "rejected_elsewhere", true},
		{"ligações desligadas", "calls_off", DirectionInbound, false, "calls_off", true},
		{"já normalizado failed", "failed", DirectionOutbound, false, "failed", true},
		{"já normalizado unavailable", "unavailable", DirectionOutbound, false, "unavailable", true},
		{"já normalizado no_answer", "no_answer", DirectionOutbound, false, "no_answer", true},
		{"já normalizado unknown", "unknown", DirectionOutbound, false, "unknown", true},
		{"atendente desliga", "hangup", DirectionOutbound, true, "hangup", true},
		{"fim da chamada em grupo", "group_call_ended", DirectionInbound, true, "hangup", true},
		{"fechamento local", "Local", DirectionOutbound, false, "hangup", true},
		{"ended", "ended", DirectionInbound, false, "hangup", true},
		{"vazio", "", DirectionOutbound, false, "hangup", true},
		{"relay caiu", "RelayDisconnected", DirectionOutbound, true, "failed", true},
		{"falha de envio", "SendFailed(timeout)", DirectionOutbound, false, "failed", true},
		{"falha de preparo", "SetupFailed(x)", DirectionOutbound, false, "failed", true},
		{"gateway desligando", "gateway_shutdown", DirectionOutbound, true, "failed", true},
		{"conta deslogada", "logged_out", DirectionOutbound, false, "failed", true},
		{"stream substituído", "stream_replaced", DirectionOutbound, false, "failed", true},
		{"cliente desatualizado", "client_outdated", DirectionOutbound, false, "failed", true},
		{"falha de conexão", "connect_failure", DirectionOutbound, false, "failed", true},
		{"terminated saída sem conversa", "terminated", DirectionOutbound, false, "no_answer", true},
		{"terminated saída com conversa", "terminated", DirectionOutbound, true, "hangup", true},
		{"terminated entrada não atendida", "terminated", DirectionInbound, false, "no_answer", true},
		{"terminated entrada com conversa", "terminated", DirectionInbound, true, "hangup", true},
		{"texto inédito", "algo_novo", DirectionOutbound, false, "unknown", false},
	}
	for _, c := range casos {
		t.Run(c.nome, func(t *testing.T) {
			got, known := NormalizeEndReason(c.bruto, c.direcao, c.atendida)
			if got != c.quer || known != c.conhecido {
				t.Errorf("NormalizeEndReason(%q) = %q,%v; quer %q,%v", c.bruto, got, known, c.quer, c.conhecido)
			}
		})
	}
}
