package sipbridge

import (
	"crypto/md5"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/emiago/sipgo/sip"
	"github.com/icholy/digest"
)

const (
	digestRealm    = "whatsmeow-gateway"
	nonceLifetime  = 5 * time.Minute
	maxLiveNonces  = 4096
	authHeaderName = "WWW-Authenticate"
)

type nonceBook struct {
	mu     sync.Mutex
	now    func() time.Time
	issued map[string]time.Time
}

func newNonceBook(now func() time.Time) *nonceBook {
	return &nonceBook{now: now, issued: make(map[string]time.Time)}
}

func (b *nonceBook) issue() string {
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	nonce := hex.EncodeToString(raw[:])
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expire()
	if len(b.issued) >= maxLiveNonces {
		for key := range b.issued {
			delete(b.issued, key)
			break
		}
	}
	b.issued[nonce] = b.now().Add(nonceLifetime)
	return nonce
}

func (b *nonceBook) valid(nonce string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expire()
	_, ok := b.issued[nonce]
	return ok
}

func (b *nonceBook) expire() {
	now := b.now()
	for nonce, until := range b.issued {
		if now.After(until) {
			delete(b.issued, nonce)
		}
	}
}

func (b *nonceBook) challenge() sip.Header {
	value := fmt.Sprintf(`Digest realm="%s", nonce="%s", algorithm=MD5, qop="auth"`, digestRealm, b.issue())
	return sip.NewHeader(authHeaderName, value)
}

func authorizedUser(req *sip.Request, secret string, nonces *nonceBook) (string, bool) {
	header := req.GetHeader("Authorization")
	if header == nil {
		return "", false
	}
	creds, err := digest.ParseCredentials(header.Value())
	if err != nil || creds.Username == "" || creds.Realm != digestRealm || !nonces.valid(creds.Nonce) {
		return "", false
	}
	if creds.Algorithm != "" && !strings.EqualFold(creds.Algorithm, "MD5") {
		return "", false
	}
	expected := digestResponse(creds, string(req.Method), secret)
	if subtle.ConstantTimeCompare([]byte(expected), []byte(strings.ToLower(creds.Response))) != 1 {
		return "", false
	}
	return creds.Username, true
}

func digestResponse(creds *digest.Credentials, method, secret string) string {
	ha1 := md5Hex(creds.Username + ":" + creds.Realm + ":" + secret)
	ha2 := md5Hex(method + ":" + creds.URI)
	if creds.QOP == "" {
		return md5Hex(ha1 + ":" + creds.Nonce + ":" + ha2)
	}
	nc := fmt.Sprintf("%08x", creds.Nc)
	return md5Hex(ha1 + ":" + creds.Nonce + ":" + nc + ":" + creds.Cnonce + ":" + creds.QOP + ":" + ha2)
}

func md5Hex(s string) string {
	sum := md5.Sum([]byte(s))
	return hex.EncodeToString(sum[:])
}
