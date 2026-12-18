package keyport

import (
	"context"
	"testing"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-keys/go/keys/keystest"
)

func TestCipherRefusesAFormatWithoutAReader(t *testing.T) {
	port, _ := keystest.NewKeys(t, DefaultCipherKey)
	c := NewCipher(port.Cipher(), nil)
	if _, err := c.Decrypt(context.Background(), ids.NewV7(), "vault:v1:abc"); err == nil {
		t.Fatal("a vault: secret opened without a legacy reader")
	}
}
