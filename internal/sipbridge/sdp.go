package sipbridge

import (
	"errors"
	"fmt"
	"net/netip"
	"strconv"
	"strings"

	"github.com/pion/sdp/v3"
)

const (
	opusClockRate   = 48000
	opusOfferedType = 111
	ptimeMillis     = 20
)

var errNoOpus = errors.New("sipbridge: the remote SDP offers no Opus audio over RTP/AVP")

type remoteMedia struct {
	addr        netip.AddrPort
	payloadType uint8
}

func parseRemote(body []byte) (remoteMedia, error) {
	var desc sdp.SessionDescription
	if err := desc.Unmarshal(body); err != nil {
		return remoteMedia{}, fmt.Errorf("sipbridge: parse SDP: %w", err)
	}
	for _, m := range desc.MediaDescriptions {
		if m.MediaName.Media != "audio" || m.MediaName.Port.Value == 0 {
			continue
		}
		if !hasProto(m.MediaName.Protos, "RTP", "AVP") {
			continue
		}
		pt, ok := opusPayloadType(m)
		if !ok {
			continue
		}
		conn := m.ConnectionInformation
		if conn == nil {
			conn = desc.ConnectionInformation
		}
		if conn == nil || conn.Address == nil {
			return remoteMedia{}, errors.New("sipbridge: the remote SDP has no connection address")
		}
		ip, err := netip.ParseAddr(conn.Address.Address)
		if err != nil {
			return remoteMedia{}, fmt.Errorf("sipbridge: remote SDP address %q: %w", conn.Address.Address, err)
		}
		return remoteMedia{addr: netip.AddrPortFrom(ip, uint16(m.MediaName.Port.Value)), payloadType: pt}, nil
	}
	return remoteMedia{}, errNoOpus
}

func hasProto(protos []string, want ...string) bool {
	if len(protos) != len(want) {
		return false
	}
	for i := range want {
		if !strings.EqualFold(protos[i], want[i]) {
			return false
		}
	}
	return true
}

func opusPayloadType(m *sdp.MediaDescription) (uint8, bool) {
	for _, attr := range m.Attributes {
		if attr.Key != "rtpmap" {
			continue
		}
		ptText, codec, ok := strings.Cut(attr.Value, " ")
		if !ok {
			continue
		}
		name, rest, _ := strings.Cut(codec, "/")
		rate, _, _ := strings.Cut(rest, "/")
		if !strings.EqualFold(name, "opus") || rate != strconv.Itoa(opusClockRate) {
			continue
		}
		pt, err := strconv.ParseUint(ptText, 10, 7)
		if err != nil {
			continue
		}
		if !offersFormat(m, ptText) {
			continue
		}
		return uint8(pt), true
	}
	return 0, false
}

func offersFormat(m *sdp.MediaDescription, pt string) bool {
	for _, format := range m.MediaName.Formats {
		if format == pt {
			return true
		}
	}
	return false
}

type localMedia struct {
	sessionID   uint64
	version     uint64
	addr        netip.AddrPort
	payloadType uint8
}

func (l localMedia) marshal() []byte {
	ip := l.addr.Addr().String()
	family := "IP4"
	if l.addr.Addr().Is6() {
		family = "IP6"
	}
	pt := strconv.Itoa(int(l.payloadType))
	var b strings.Builder
	fmt.Fprintf(&b, "v=0\r\n")
	fmt.Fprintf(&b, "o=- %d %d IN %s %s\r\n", l.sessionID, l.version, family, ip)
	fmt.Fprintf(&b, "s=whatsmeow-gateway\r\n")
	fmt.Fprintf(&b, "c=IN %s %s\r\n", family, ip)
	fmt.Fprintf(&b, "t=0 0\r\n")
	fmt.Fprintf(&b, "m=audio %d RTP/AVP %s\r\n", l.addr.Port(), pt)
	fmt.Fprintf(&b, "a=rtpmap:%s opus/%d/2\r\n", pt, opusClockRate)
	fmt.Fprintf(&b, "a=ptime:%d\r\n", ptimeMillis)
	fmt.Fprintf(&b, "a=sendrecv\r\n")
	return []byte(b.String())
}
