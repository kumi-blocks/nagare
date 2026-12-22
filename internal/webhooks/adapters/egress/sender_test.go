package egress

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

func newTestSender(t *testing.T, server *httptest.Server, allowed []string) *Sender {
	t.Helper()
	policy, err := NewPolicy(nil, allowed)
	if err != nil {
		t.Fatal(err)
	}
	return NewSender(policy, SenderConfig{Timeout: 2 * time.Second, TLSConfig: &tls.Config{RootCAs: server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs, MinVersion: tls.VersionTLS12}}, clock.System())
}

func TestSendPostsTheSignedRequest(t *testing.T) {
	var got *http.Request
	var body string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw := make([]byte, r.ContentLength)
		_, _ = r.Body.Read(raw)
		got, body = r, string(raw)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	sender := newTestSender(t, server, []string{"127.0.0.1/32"})
	outcome := sender.Send(context.Background(), domain.WebhookRequest{URL: server.URL + "/hook", Headers: map[string]string{"webhook-id": "abc"}, Body: []byte(`{"a":1}`)})
	if !outcome.IsSuccess() || outcome.ResponseStatus != http.StatusNoContent {
		t.Fatalf("outcome = %+v", outcome)
	}
	if got.Method != http.MethodPost || got.Header.Get("webhook-id") != "abc" || body != `{"a":1}` {
		t.Errorf("request = %s %v %q", got.Method, got.Header, body)
	}
}

func TestSendDoesNotFollowRedirectsAndReadsRetryAfter(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/moved" {
			http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
			return
		}
		if r.URL.Path == "/elsewhere" {
			t.Error("redirect followed")
		}
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	sender := newTestSender(t, server, []string{"127.0.0.1/32"})
	moved := sender.Send(context.Background(), domain.WebhookRequest{URL: server.URL + "/moved"})
	if moved.IsSuccess() || moved.ResponseStatus != http.StatusTemporaryRedirect {
		t.Errorf("redirect: %+v", moved)
	}
	busy := sender.Send(context.Background(), domain.WebhookRequest{URL: server.URL + "/busy"})
	if busy.ResponseStatus != http.StatusServiceUnavailable || busy.RetryAfter != 2*time.Minute {
		t.Errorf("503: %+v", busy)
	}
}

func TestSendRefusesToDialADeniedAddress(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("request reached a denied address")
	}))
	defer server.Close()
	outcome := newTestSender(t, server, nil).Send(context.Background(), domain.WebhookRequest{URL: server.URL})
	if outcome.IsSuccess() || !strings.Contains(outcome.DescribeError(), "does not call") {
		t.Fatalf("outcome = %+v", outcome)
	}
}

func TestSendKeepsTheURLOutOfTheError(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hijacker, _ := w.(http.Hijacker)
		conn, _, _ := hijacker.Hijack()
		_ = conn.Close()
	}))
	defer server.Close()
	sender := newTestSender(t, server, []string{"127.0.0.1/32"})
	outcome := sender.Send(context.Background(), domain.WebhookRequest{URL: server.URL + "/hook?token=s3cr3t"})
	if outcome.Err == nil {
		t.Fatal("a closed connection is not an error")
	}
	if message := outcome.DescribeError(); strings.Contains(message, "s3cr3t") || strings.Contains(message, "/hook") {
		t.Errorf("error %q carries the url", message)
	}
}

func TestSendDescribesABrokenAnswerInTextThatPostgresStores(t *testing.T) {
	for name, line := range map[string]string{
		"invalid bytes and nul":       "caf\xe9 \x00 \xff\xfe",
		"cut in a two byte character": strings.Repeat("é", 400),
		"shifted by one byte":         "x" + strings.Repeat("é", 400),
		"cut in an emoji":             strings.Repeat("🙂", 200),
		"long and invalid":            strings.Repeat("\xff", 2000),
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hijacker, _ := w.(http.Hijacker)
				conn, _, _ := hijacker.Hijack()
				_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\n" + line + "\r\n\r\n"))
				_ = conn.Close()
			}))
			defer server.Close()
			outcome := newTestSender(t, server, []string{"127.0.0.1/32"}).Send(context.Background(), domain.WebhookRequest{URL: server.URL})
			message := outcome.DescribeError()
			if !strings.Contains(message, "malformed MIME header") || !utf8.ValidString(message) || strings.ContainsRune(message, 0) || len(message) > maxErrorLength {
				t.Fatalf("%d bytes: %q", len(message), message)
			}
		})
	}
}

func TestParseRetryAfterReadsSecondsAndDates(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	cases := map[string]time.Duration{
		"":                              0,
		"30":                            30 * time.Second,
		"-5":                            0,
		"Tue, 01 Dec 2026 10:05:00 GMT": 5 * time.Minute,
		"Tue, 01 Dec 2026 09:00:00 GMT": 0,
		"soon":                          0,
	}
	for value, want := range cases {
		if got := parseRetryAfter(value, now); got != want {
			t.Errorf("%q: %v, want %v", value, got, want)
		}
	}
}
