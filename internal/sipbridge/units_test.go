package sipbridge

import (
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/emiago/sipgo/sip"
	"github.com/icholy/digest"
)

const pbxOffer = "v=0\r\n" +
	"o=- 1 1 IN IP4 200.141.180.234\r\n" +
	"s=pbx\r\n" +
	"c=IN IP4 200.141.180.234\r\n" +
	"t=0 0\r\n" +
	"m=audio 16500 RTP/AVP 9 96 101\r\n" +
	"a=rtpmap:9 G722/8000\r\n" +
	"a=rtpmap:96 opus/48000/2\r\n" +
	"a=rtpmap:101 telephone-event/8000\r\n" +
	"a=ptime:20\r\n"

func TestParseRemotePicksOpus(t *testing.T) {
	remote, err := parseRemote([]byte(pbxOffer))
	if err != nil {
		t.Fatal(err)
	}
	want := netip.MustParseAddrPort("200.141.180.234:16500")
	if remote.addr != want || remote.payloadType != 96 {
		t.Fatalf("got %v pt %d, want %v pt 96", remote.addr, remote.payloadType, want)
	}
}

func TestParseRemoteRejectsWithoutOpus(t *testing.T) {
	offer := strings.ReplaceAll(pbxOffer, "a=rtpmap:96 opus/48000/2\r\n", "")
	offer = strings.ReplaceAll(offer, " 96 ", " ")
	if _, err := parseRemote([]byte(offer)); !errors.Is(err, errNoOpus) {
		t.Fatalf("got %v, want errNoOpus", err)
	}
}

func TestLocalSDPRoundTrip(t *testing.T) {
	local := localMedia{sessionID: 7, version: 2, addr: netip.MustParseAddrPort("200.152.5.61:33002"), payloadType: 96}
	body := string(local.marshal())
	for _, line := range []string{"c=IN IP4 200.152.5.61", "m=audio 33002 RTP/AVP 96", "a=rtpmap:96 opus/48000/2", "a=ptime:20"} {
		if !strings.Contains(body, line+"\r\n") {
			t.Fatalf("SDP misses %q:\n%s", line, body)
		}
	}
	remote, err := parseRemote(local.marshal())
	if err != nil || remote.addr != local.addr || remote.payloadType != 96 {
		t.Fatalf("round trip got %+v, %v", remote, err)
	}
}

func TestDigestAcceptsTheTrunkSecret(t *testing.T) {
	nonces := newNonceBook(time.Now)
	chal, err := digest.ParseChallenge(nonces.challenge().Value())
	if err != nil {
		t.Fatal(err)
	}
	sign := func(password string) *sip.Request {
		creds, err := digest.Digest(chal, digest.Options{Method: "INVITE", URI: "sip:5511988887777@gateway", Username: "5521989450711", Password: password})
		if err != nil {
			t.Fatal(err)
		}
		req := sip.NewRequest(sip.INVITE, sip.Uri{User: "5511988887777", Host: "gateway"})
		req.AppendHeader(sip.NewHeader("Authorization", creds.String()))
		return req
	}
	if user, ok := authorizedUser(sign("segredo"), "segredo", nonces); !ok || user != "5521989450711" {
		t.Fatalf("valid credentials refused: %q %v", user, ok)
	}
	if _, ok := authorizedUser(sign("errado"), "segredo", nonces); ok {
		t.Fatal("wrong password accepted")
	}
}

func TestDigestRejectsExpiredNonce(t *testing.T) {
	now := time.Now()
	nonces := newNonceBook(func() time.Time { return now })
	chal, _ := digest.ParseChallenge(nonces.challenge().Value())
	creds, _ := digest.Digest(chal, digest.Options{Method: "INVITE", URI: "sip:x@y", Username: "u", Password: "p"})
	req := sip.NewRequest(sip.INVITE, sip.Uri{User: "x", Host: "y"})
	req.AppendHeader(sip.NewHeader("Authorization", creds.String()))
	now = now.Add(nonceLifetime + time.Second)
	if _, ok := authorizedUser(req, "p", nonces); ok {
		t.Fatal("expired nonce accepted")
	}
}

func TestCauses(t *testing.T) {
	cases := []struct {
		got  cause
		want cause
	}{
		{causeForEnd("rejected"), causeRejected},
		{causeForEnd("busy"), causeRejected},
		{causeForEnd("timeout"), causeNoAnswer},
		{causeForEnd("terminated"), causeUnavailable},
		{causeForDial(ErrNotOnWhatsApp), causeNotFound},
		{causeForDial(ErrChannelUnavailable), causeGatewayDown},
	}
	for i, c := range cases {
		if c.got != c.want {
			t.Fatalf("case %d: got %+v, want %+v", i, c.got, c.want)
		}
	}
	if v := causeRejected.header().Value(); v != "Q.850;cause=17" {
		t.Fatalf("reason header %q", v)
	}
}

func TestDigitsOf(t *testing.T) {
	for in, want := range map[string]string{
		"5511999990000@s.whatsapp.net":    "5511999990000",
		"5511999990000:12@s.whatsapp.net": "5511999990000",
		"+55 (11) 99999-0000":             "5511999990000",
		"":                                "",
	} {
		if got := digitsOf(in); got != want {
			t.Fatalf("digitsOf(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestFloatToPCMClamps(t *testing.T) {
	if floatToPCM(2) != 32767 || floatToPCM(-2) != -32767 || floatToPCM(0) != 0 {
		t.Fatal("clamp failed")
	}
}
