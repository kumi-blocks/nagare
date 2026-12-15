package contract

import (
	"time"

	"github.com/kumi-labs/kumi-core/go/page"
	webhooksrest "github.com/kumi-labs/platform-nagare/api/gen/go/webhooks/v1/rest"

	"github.com/kumi-labs/platform-nagare/internal/platform/contractkit"
	"github.com/kumi-labs/platform-nagare/internal/webhooks/domain"
)

func ToEventTypeList(types []domain.EventType) webhooksrest.EventTypeList {
	data := make([]webhooksrest.EventType, 0, len(types))
	for _, t := range types {
		data = append(data, webhooksrest.EventType{Type: t.Type, Description: t.Description})
	}
	return webhooksrest.EventTypeList{Data: data}
}

func ToSubscription(s domain.Subscription) webhooksrest.Subscription {
	return webhooksrest.Subscription{
		Id:          contractkit.ToID(s.ID),
		Url:         s.URL,
		EventTypes:  s.EventTypes.ToStrings(),
		Description: contractkit.ToOptional(s.Description),
		Status:      webhooksrest.SubscriptionStatus(s.Status),
		Version:     s.Version,
		CreatedAt:   contractkit.ToTimestamp(s.CreatedAt),
		UpdatedAt:   contractkit.ToTimestamp(s.UpdatedAt),
	}
}

func ToSubscriptionWithSecret(s domain.Subscription, secret domain.Secret) webhooksrest.SubscriptionWithSecret {
	return webhooksrest.SubscriptionWithSecret{Subscription: ToSubscription(s), Secret: secret.Format()}
}

func ToSubscriptionList(p page.Page[domain.Subscription]) webhooksrest.SubscriptionList {
	data := make([]webhooksrest.Subscription, 0, len(p.Items))
	for _, s := range p.Items {
		data = append(data, ToSubscription(s))
	}
	return webhooksrest.SubscriptionList{Data: data, Page: contractkit.ToPage(p.Info())}
}

func ToSecretRotation(secret domain.Secret, previousExpiresAt *time.Time) webhooksrest.SecretRotation {
	return webhooksrest.SecretRotation{Secret: secret.Format(), PreviousSecretExpiresAt: contractkit.ToOptionalTimestamp(previousExpiresAt)}
}

func ToDelivery(d domain.Delivery) webhooksrest.Delivery {
	out := webhooksrest.Delivery{
		Id:                 contractkit.ToID(d.ID),
		SubscriptionId:     contractkit.ToID(d.SubscriptionID),
		EventId:            contractkit.ToID(d.EventID),
		EventType:          d.EventType,
		Status:             webhooksrest.DeliveryStatus(d.Status),
		Attempts:           int32(min(d.Attempts, 1<<31-1)),
		LastAttemptAt:      contractkit.ToOptionalTimestamp(d.LastAttemptAt),
		LastResponseStatus: contractkit.ToOptionalInt32(d.LastResponseStatus),
		LastError:          contractkit.ToOptional(d.LastError),
		DeliveredAt:        contractkit.ToOptionalTimestamp(d.DeliveredAt),
		CreatedAt:          contractkit.ToTimestamp(d.CreatedAt),
	}
	if d.Status == domain.DeliveryPending {
		out.NextAttemptAt = contractkit.ToOptionalTimestamp(d.NextAttemptAt)
	}
	return out
}

func ToDeliveryList(p page.Page[domain.Delivery]) webhooksrest.DeliveryList {
	data := make([]webhooksrest.Delivery, 0, len(p.Items))
	for _, d := range p.Items {
		data = append(data, ToDelivery(d))
	}
	return webhooksrest.DeliveryList{Data: data, Page: contractkit.ToPage(p.Info())}
}

func ToDeliveryDetail(d domain.Delivery, attempts []domain.Attempt) webhooksrest.DeliveryDetail {
	out := webhooksrest.DeliveryDetail{Delivery: ToDelivery(d), Attempts: make([]webhooksrest.DeliveryAttempt, 0, len(attempts))}
	for _, a := range attempts {
		out.Attempts = append(out.Attempts, webhooksrest.DeliveryAttempt{
			Number:         int32(min(a.Number, 1<<31-1)),
			AttemptedAt:    contractkit.ToTimestamp(a.AttemptedAt),
			ResponseStatus: contractkit.ToOptionalInt32(a.ResponseStatus),
			DurationMs:     a.Duration.Milliseconds(),
			Error:          contractkit.ToOptional(a.Error),
		})
	}
	return out
}

func ToReplayResult(replayed int) webhooksrest.ReplayResult {
	return webhooksrest.ReplayResult{Replayed: int32(min(replayed, 1<<31-1))}
}
