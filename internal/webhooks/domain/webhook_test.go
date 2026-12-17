package domain

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

func TestBuildWebhookRequestSendsAStructuredCloudEvent(t *testing.T) {
	id := ids.NewV7()
	event := Event{ID: id, Type: "kura.hold.expired.v1", Source: "kumi/core-kura", Subject: "hold/1", Time: start, Data: []byte(`{"cancel_reason":"expired"}`)}
	body, err := EncodeWebhookBody(event)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"specversion": "1.0", "id": id.String(), "type": "kura.hold.expired.v1", "source": "kumi/core-kura", "time": "2026-12-01T10:00:00.000Z"}
	for key, value := range want {
		if decoded[key] != value {
			t.Errorf("%s = %v, want %v", key, decoded[key], value)
		}
	}
	if decoded["data"].(map[string]any)["cancel_reason"] != "expired" {
		t.Errorf("data = %v", decoded["data"])
	}
	secret := Secret([]byte("first-secret-of-thirty-two-bytes"))
	req := BuildWebhookRequest("https://example.com/hook", event, body, []Secret{secret}, start.Add(time.Second), "kumi-nagare/test")
	if req.Headers[HeaderWebhookID] != id.String() || req.Headers[HeaderWebhookTimestamp] != "1796119201" {
		t.Errorf("headers = %v", req.Headers)
	}
	if req.Headers[HeaderWebhookSignature] != SignPayload(id.String(), start.Add(time.Second), body, []Secret{secret}) {
		t.Error("signature does not cover the body sent")
	}
}

func TestEncodeWebhookBodyRefusesDataThatIsNotJSON(t *testing.T) {
	if _, err := EncodeWebhookBody(Event{Data: []byte("not json")}); err == nil {
		t.Fatal("want an error")
	}
}
