// Package signing signs webhook requests so receivers can prove they came from
// us and were not changed on the way. It follows the Standard Webhooks format
// (https://www.standardwebhooks.com).
package signing

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	HeaderID        = "Webhook-Id"
	HeaderTimestamp = "Webhook-Timestamp"
	HeaderSignature = "Webhook-Signature"

	secretPrefix = "whsec_"
)

var (
	ErrBadSignature = errors.New("signature does not match")
	ErrTooOld       = errors.New("timestamp is outside the allowed window")
)

// NewSecret returns a random signing secret for one endpoint.
func NewSecret() string {
	b := make([]byte, 32)
	rand.Read(b) // never returns an error since Go 1.24
	return secretPrefix + base64.StdEncoding.EncodeToString(b)
}

// Sign returns the signature header value for one request.
func Sign(secret, id string, ts time.Time, body []byte) (string, error) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, secretPrefix))
	if err != nil {
		return "", fmt.Errorf("decode secret: %w", err)
	}
	mac := hmac.New(sha256.New, key)
	// The ID and timestamp are part of the signed text. Without them, someone
	// could capture a valid request and replay it later with a new timestamp.
	fmt.Fprintf(mac, "%s.%d.", id, ts.Unix())
	mac.Write(body)
	return "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil)), nil
}

// Verify is what a receiver runs. tolerance limits how old a request may be.
func Verify(secret, id, timestamp, signature string, body []byte, now time.Time, tolerance time.Duration) error {
	unix, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return fmt.Errorf("parse timestamp: %w", err)
	}
	ts := time.Unix(unix, 0)
	if now.Sub(ts).Abs() > tolerance {
		return ErrTooOld
	}
	want, err := Sign(secret, id, ts, body)
	if err != nil {
		return err
	}
	// The header may hold several signatures while a secret is being rotated.
	for _, got := range strings.Fields(signature) {
		if hmac.Equal([]byte(got), []byte(want)) {
			return nil
		}
	}
	return ErrBadSignature
}
