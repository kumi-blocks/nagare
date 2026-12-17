package httpkit

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/kumi-blocks/libs/kumi-core/go/errs"
)

const maxBodyBytes = 1 << 20

type FieldErrors []errs.FieldError

func (f *FieldErrors) Add(field, message string) {
	*f = append(*f, errs.FieldError{Field: field, Code: errs.InvalidField.Code, Message: message})
}

func (f FieldErrors) ToError() error {
	if len(f) == 0 {
		return nil
	}
	return errs.New(errs.ValidationFailed, "the request has invalid fields").WithFields(f...)
}

func DecodeBody(w http.ResponseWriter, r *http.Request, dst any, required ...string) error {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		return errs.Wrap(errs.ValidationFailed, err, "the body could not be read")
	}
	var present map[string]json.RawMessage
	if err := json.Unmarshal(raw, &present); err != nil || present == nil {
		return errs.New(errs.ValidationFailed, "the body must be a JSON object")
	}
	var problems FieldErrors
	for _, field := range required {
		if value, ok := present[field]; !ok || string(value) == "null" {
			problems.Add(field, "is required")
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		problems = append(problems, readDecodeProblem(err)...)
	}
	slices.SortStableFunc(problems, func(a, b errs.FieldError) int { return strings.Compare(a.Field, b.Field) })
	return problems.ToError()
}

func readDecodeProblem(err error) FieldErrors {
	var problems FieldErrors
	var typeErr *json.UnmarshalTypeError
	switch {
	case errors.As(err, &typeErr):
		problems.Add(typeErr.Field, "must be of type "+typeErr.Type.String())
	case strings.HasPrefix(err.Error(), "json: unknown field "):
		problems.Add(strings.Trim(strings.TrimPrefix(err.Error(), "json: unknown field "), `"`), "is not a known field")
	default:
		problems.Add("", err.Error())
	}
	return problems
}
