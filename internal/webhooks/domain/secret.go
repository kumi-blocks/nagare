package domain

import (
	"encoding/base64"
	"fmt"
	"io"
	"strings"
	"time"
)

const (
	secretPrefix = "whsec_"
	secretBytes  = 32

	DefaultSecretOverlap = 24 * time.Hour
	MaxSecretOverlap     = 7 * 24 * time.Hour
)

// Secret is the HMAC key of a subscription, shown to the client as whsec_<base64> (Standard Webhooks).
type Secret []byte

func GenerateSecret(random io.Reader) (Secret, error) {
	key := make([]byte, secretBytes)
	if _, err := io.ReadFull(random, key); err != nil {
		return nil, fmt.Errorf("webhooks: generate secret: %w", err)
	}
	return key, nil
}

func ParseSecret(value string) (Secret, error) {
	encoded, ok := strings.CutPrefix(value, secretPrefix)
	if !ok {
		return nil, fmt.Errorf("webhooks: secret must start with %s", secretPrefix)
	}
	key, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("webhooks: decode secret: %w", err)
	}
	return key, nil
}

func (s Secret) Format() string {
	return secretPrefix + base64.StdEncoding.EncodeToString(s)
}

type EncryptedSecret struct {
	Version    int
	Ciphertext string
	CreatedAt  time.Time
	ExpiresAt  *time.Time
}

func (s EncryptedSecret) IsActive(now time.Time) bool {
	return s.ExpiresAt == nil || now.Before(*s.ExpiresAt)
}

// SecretRotation is what a rotation leaves: the new secret, and the previous one while it overlaps.
type SecretRotation struct {
	Current  EncryptedSecret
	Previous *EncryptedSecret
}

// BuildRotation keeps the current secret signing for overlap; a zero overlap drops it at once.
func BuildRotation(current EncryptedSecret, next EncryptedSecret, overlap time.Duration, now time.Time) SecretRotation {
	next.Version = current.Version + 1
	next.CreatedAt = now
	next.ExpiresAt = nil
	if overlap <= 0 {
		return SecretRotation{Current: next}
	}
	expires := now.Add(overlap)
	current.ExpiresAt = &expires
	return SecretRotation{Current: next, Previous: &current}
}
