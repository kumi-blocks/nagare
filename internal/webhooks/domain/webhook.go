package domain

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"
)

const (
	HeaderWebhookID        = "webhook-id"
	HeaderWebhookTimestamp = "webhook-timestamp"
	HeaderWebhookSignature = "webhook-signature"
	HeaderContentType      = "content-type"
	HeaderUserAgent        = "user-agent"

	WebhookContentType = "application/cloudevents+json"
	dataContentType    = "application/json"
	specVersion        = "1.0"
)

// webhookBody is the structured CloudEvent a subscription receives. The internal extensions (tenantid,
// aggregatetype, aggregateversion) stay out: the resource in data carries its version.
type webhookBody struct {
	SpecVersion     string          `json:"specversion"`
	ID              string          `json:"id"`
	Source          string          `json:"source"`
	Type            string          `json:"type"`
	Subject         string          `json:"subject,omitempty"`
	Time            string          `json:"time"`
	DataContentType string          `json:"datacontenttype"`
	Data            json.RawMessage `json:"data"`
}

func EncodeWebhookBody(e Event) ([]byte, error) {
	if !json.Valid(e.Data) {
		return nil, fmt.Errorf("webhooks: event %s data is not JSON", e.ID)
	}
	return json.Marshal(webhookBody{
		SpecVersion:     specVersion,
		ID:              e.ID.String(),
		Source:          e.Source,
		Type:            e.Type,
		Subject:         e.Subject,
		Time:            e.Time.UTC().Format("2006-01-02T15:04:05.000Z07:00"),
		DataContentType: dataContentType,
		Data:            e.Data,
	})
}

// BuildWebhookRequest signs the body of an event for one attempt with every active secret.
func BuildWebhookRequest(url string, e Event, body []byte, secrets []Secret, now time.Time, userAgent string) WebhookRequest {
	id := e.ID.String()
	return WebhookRequest{
		URL: url,
		Headers: map[string]string{
			HeaderWebhookID:        id,
			HeaderWebhookTimestamp: strconv.FormatInt(now.Unix(), 10),
			HeaderWebhookSignature: SignPayload(id, now, body, secrets),
			HeaderContentType:      WebhookContentType,
			HeaderUserAgent:        userAgent,
		},
		Body: body,
	}
}
