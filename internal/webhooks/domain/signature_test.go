package domain

import (
	"strings"
	"testing"
	"time"
)

func TestSignPayloadMatchesTheStandardWebhooksVector(t *testing.T) {
	secret, err := ParseSecret("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")
	if err != nil {
		t.Fatal(err)
	}
	got := SignPayload("msg_p5jXN8AQM9LWM0D4loKWxJek", time.Unix(1614265330, 0), []byte(`{"test": 2432232314}`), []Secret{secret})
	if want := "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="; got != want {
		t.Fatalf("signature = %q, want %q", got, want)
	}
}

func TestSignPayloadSignsWithEverySecretDuringARotation(t *testing.T) {
	first, second := Secret([]byte("first-secret-of-thirty-two-bytes")), Secret([]byte("other-secret-of-thirty-two-bytes"))
	both := SignPayload("id", time.Unix(1, 0), []byte("{}"), []Secret{first, second})
	parts := strings.Split(both, " ")
	if len(parts) != 2 {
		t.Fatalf("want two signatures, got %q", both)
	}
	if parts[0] != SignPayload("id", time.Unix(1, 0), []byte("{}"), []Secret{first}) {
		t.Errorf("first signature does not match the first secret")
	}
	if parts[1] != SignPayload("id", time.Unix(1, 0), []byte("{}"), []Secret{second}) {
		t.Errorf("second signature does not match the second secret")
	}
}

func TestSecretFormatRoundTrips(t *testing.T) {
	secret, err := GenerateSecret(strings.NewReader(strings.Repeat("k", 32)))
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseSecret(secret.Format())
	if err != nil || string(parsed) != string(secret) {
		t.Fatalf("parse(format) = %v, %v", parsed, err)
	}
	if _, err := ParseSecret("sk_abc"); err == nil {
		t.Error("want an error for a secret without whsec_")
	}
}
