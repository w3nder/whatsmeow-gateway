package call

import "strings"

const (
	EndHangup            = "hangup"
	EndBusy              = "busy"
	EndRejected          = "rejected"
	EndNoAnswer          = "no_answer"
	EndUnavailable       = "unavailable"
	EndAcceptedElsewhere = "accepted_elsewhere"
	EndRejectedElsewhere = "rejected_elsewhere"
	EndFailed            = "failed"
	EndCallsOff          = "calls_off"
	EndUnknown           = "unknown"
)

// NormalizeEndReason maps the raw end reason onto the closed list published
// in the ended event. known is false when the text is not mapped.
func NormalizeEndReason(raw, direction string, answered bool) (reason string, known bool) {
	switch raw {
	case EndRejected, EndBusy, EndUnavailable, EndNoAnswer, EndFailed, EndCallsOff,
		EndAcceptedElsewhere, EndRejectedElsewhere, EndUnknown, EndHangup:
		return raw, true
	case "timeout":
		return EndNoAnswer, true
	case "enc":
		return EndUnavailable, true
	case "group_call_ended", "Local", "ended", "":
		return EndHangup, true
	case "RelayDisconnected", "gateway_shutdown", "logged_out", "stream_replaced",
		"client_outdated", "connect_failure":
		return EndFailed, true
	case "terminated":
		if direction == DirectionOutbound && !answered {
			return EndNoAnswer, true
		}
		return EndHangup, true
	}
	if strings.HasPrefix(raw, "SendFailed(") || strings.HasPrefix(raw, "SetupFailed(") {
		return EndFailed, true
	}
	return EndUnknown, false
}
