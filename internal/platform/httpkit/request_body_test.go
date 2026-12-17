package httpkit

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kumi-blocks/libs/kumi-core/go/errs"
)

type decodeTarget struct {
	Code  string `json:"code"`
	Name  string `json:"name"`
	Scale int32  `json:"scale"`
}

func decodeTestBody(body string, required ...string) error {
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
	var dst decodeTarget
	return DecodeBody(httptest.NewRecorder(), req, &dst, required...)
}

func TestDecodeBodyReportsEachInvalidField(t *testing.T) {
	cases := map[string]struct {
		body   string
		fields []string
	}{
		"valid":         {`{"code":"BRL","name":"Real","scale":2}`, nil},
		"unknown":       {`{"code":"BRL","name":"Real","scale":2,"x":1}`, []string{"x"}},
		"missing":       {`{"code":"BRL"}`, []string{"name", "scale"}},
		"null required": {`{"code":"BRL","name":null,"scale":2}`, []string{"name"}},
		"wrong type":    {`{"code":"BRL","name":"Real","scale":"2"}`, []string{"scale"}},
	}
	for label, tc := range cases {
		err := decodeTestBody(tc.body, "code", "name", "scale")
		if tc.fields == nil {
			if err != nil {
				t.Errorf("%s: err = %v", label, err)
			}
			continue
		}
		e, ok := errs.As(err)
		if !ok || e.Code() != errs.ValidationFailed.Code || len(e.Fields()) != len(tc.fields) {
			t.Errorf("%s: err = %v", label, err)
			continue
		}
		for i, field := range e.Fields() {
			if field.Field != tc.fields[i] || field.Code != errs.InvalidField.Code {
				t.Errorf("%s: field %d = %+v", label, i, field)
			}
		}
	}
}

func TestDecodeBodyRejectsNonObjects(t *testing.T) {
	for _, body := range []string{``, `[]`, `null`, `"x"`, `{`} {
		if err := decodeTestBody(body); !errs.HasCode(err, errs.ValidationFailed) {
			t.Errorf("%q: err = %v", body, err)
		}
	}
}
