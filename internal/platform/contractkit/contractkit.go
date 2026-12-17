package contractkit

import (
	"time"

	"github.com/google/uuid"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-core/go/page"
	webhooksrest "github.com/kumi-blocks/nagare/api/gen/go/webhooks/v1/rest"
)

func ToID(id ids.UUID) webhooksrest.Id {
	return uuid.UUID(id)
}

func ToPage(info page.Info) webhooksrest.Page {
	return webhooksrest.Page{HasMore: info.HasMore, NextCursor: info.NextCursor}
}

func ToTimestamp(t time.Time) time.Time {
	return t.UTC().Truncate(time.Millisecond)
}

func ToOptionalTimestamp(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := ToTimestamp(*t)
	return &v
}

func ToOptional(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func ToOptionalInt32(value int) *int32 {
	if value == 0 {
		return nil
	}
	v := int32(value)
	return &v
}
