package sipbridge

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
)

func lineSecret(key []byte, number string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(number))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}
