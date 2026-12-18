// Package crypto holds constant-time HMAC helpers for verifying signed requests and webhooks.
package crypto

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
)

var ErrSignatureInvalid = errors.New("invalid signature")

// VerifyHMAC checks hex(HMAC_SHA256(payload, secret)) in constant time.
func VerifyHMAC(payload []byte, signature, secret string) error {
	if signature == "" || secret == "" {
		return ErrSignatureInvalid
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	expected := hex.EncodeToString(mac.Sum(nil))

	if subtle.ConstantTimeCompare([]byte(expected), []byte(signature)) != 1 {
		return ErrSignatureInvalid
	}
	return nil
}
