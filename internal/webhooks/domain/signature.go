package domain

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"strconv"
	"strings"
	"time"
)

const signatureVersion = "v1"

// SignPayload builds the webhook-signature header of Standard Webhooks: one "v1,<base64 HMAC-SHA256>" per
// secret over "<id>.<unix seconds>.<body>", separated by spaces.
func SignPayload(id string, timestamp time.Time, body []byte, secrets []Secret) string {
	signed := make([]byte, 0, len(id)+len(body)+16)
	signed = append(signed, id...)
	signed = append(signed, '.')
	signed = strconv.AppendInt(signed, timestamp.Unix(), 10)
	signed = append(signed, '.')
	signed = append(signed, body...)
	signatures := make([]string, 0, len(secrets))
	for _, secret := range secrets {
		mac := hmac.New(sha256.New, secret)
		mac.Write(signed)
		signatures = append(signatures, signatureVersion+","+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	}
	return strings.Join(signatures, " ")
}
