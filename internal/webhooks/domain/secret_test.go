package domain

import (
	"testing"
	"time"
)

func TestBuildRotationKeepsThePreviousSecretForTheOverlap(t *testing.T) {
	current := EncryptedSecret{Version: 3, Ciphertext: "vault:v1:old", CreatedAt: start.Add(-time.Hour)}
	rotation := BuildRotation(current, EncryptedSecret{Ciphertext: "vault:v1:new"}, 24*time.Hour, start)
	if rotation.Current.Version != 4 || rotation.Current.ExpiresAt != nil || !rotation.Current.CreatedAt.Equal(start) {
		t.Errorf("new secret: %+v", rotation.Current)
	}
	if rotation.Previous == nil || !rotation.Previous.ExpiresAt.Equal(start.Add(24*time.Hour)) {
		t.Fatalf("previous secret: %+v", rotation.Previous)
	}
	if !rotation.Previous.IsActive(start.Add(23*time.Hour)) || rotation.Previous.IsActive(start.Add(24*time.Hour)) {
		t.Error("previous secret must sign until the overlap ends, and not after")
	}
}

func TestBuildRotationWithoutOverlapDropsThePreviousSecret(t *testing.T) {
	rotation := BuildRotation(EncryptedSecret{Version: 1}, EncryptedSecret{}, 0, start)
	if rotation.Previous != nil || rotation.Current.Version != 2 {
		t.Fatalf("rotation = %+v", rotation)
	}
}
