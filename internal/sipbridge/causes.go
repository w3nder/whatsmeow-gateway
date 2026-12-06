package sipbridge

import (
	"errors"
	"fmt"

	"github.com/emiago/sipgo/sip"
)

var (
	ErrChannelUnavailable = errors.New("sipbridge: no connected channel with the SIP trunk enabled for this number")
	ErrNotOnWhatsApp      = errors.New("sipbridge: the target has no WhatsApp account")
	ErrInvalidTarget      = errors.New("sipbridge: the target is not a phone number")
)

type cause struct {
	status int
	reason string
	q850   int
}

var (
	causeRejected     = cause{status: 486, reason: "Busy Here", q850: 17}
	causeNoAnswer     = cause{status: 480, reason: "Temporarily Unavailable", q850: 19}
	causeUnavailable  = cause{status: 480, reason: "Temporarily Unavailable", q850: 18}
	causeNotFound     = cause{status: 404, reason: "Not Found", q850: 1}
	causeGatewayDown  = cause{status: 503, reason: "Service Unavailable", q850: 38}
	causeGatewayLate  = cause{status: 408, reason: "Request Timeout", q850: 102}
	causeUnsupported  = cause{status: 488, reason: "Not Acceptable Here", q850: 65}
	causeForbidden    = cause{status: 403, reason: "Forbidden", q850: 21}
	causeNormalHangup = cause{status: 200, reason: "OK", q850: 16}
)

func (c cause) header() sip.Header {
	return sip.NewHeader("Reason", fmt.Sprintf("Q.850;cause=%d", c.q850))
}

func causeForEnd(reason string) cause {
	switch reason {
	case "rejected", "busy", "rejected_elsewhere":
		return causeRejected
	case "timeout":
		return causeNoAnswer
	default:
		return causeUnavailable
	}
}

func causeForDial(err error) cause {
	switch {
	case errors.Is(err, ErrNotOnWhatsApp), errors.Is(err, ErrInvalidTarget):
		return causeNotFound
	case errors.Is(err, ErrChannelUnavailable):
		return causeGatewayDown
	default:
		return causeGatewayDown
	}
}
