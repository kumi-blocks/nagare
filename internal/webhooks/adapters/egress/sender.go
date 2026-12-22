package egress

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

const (
	DefaultTimeout   = 10 * time.Second
	maxResponseBytes = 64 << 10
	maxErrorLength   = 500
)

type SenderConfig struct {
	Timeout   time.Duration
	TLSConfig *tls.Config
}

type Sender struct {
	client *http.Client
	clock  clock.Clock
}

var _ domain.EndpointSender = (*Sender)(nil)

func NewSender(policy *Policy, cfg SenderConfig, c clock.Clock) *Sender {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	dialer := &net.Dialer{Timeout: 5 * time.Second, Control: policy.controlDial}
	transport := &http.Transport{
		Proxy:                  nil,
		DialContext:            dialer.DialContext,
		TLSClientConfig:        cfg.TLSConfig,
		TLSHandshakeTimeout:    5 * time.Second,
		ResponseHeaderTimeout:  timeout,
		ForceAttemptHTTP2:      true,
		MaxIdleConns:           100,
		MaxIdleConnsPerHost:    4,
		IdleConnTimeout:        90 * time.Second,
		MaxResponseHeaderBytes: 16 << 10,
	}
	return &Sender{
		client: &http.Client{
			Timeout:   timeout,
			Transport: otelhttp.NewTransport(transport),
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		clock: c,
	}
}

func (s *Sender) Send(ctx context.Context, req domain.WebhookRequest) domain.AttemptOutcome {
	start := s.clock.Now()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, req.URL, bytes.NewReader(req.Body))
	if err != nil {
		return domain.AttemptOutcome{Err: fmt.Errorf("build request: %w", describeSendError(err))}
	}
	for name, value := range req.Headers {
		httpReq.Header.Set(name, value)
	}
	resp, err := s.client.Do(httpReq)
	if err != nil {
		return domain.AttemptOutcome{Duration: s.clock.Now().Sub(start), Err: describeSendError(err)}
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBytes))
	_ = resp.Body.Close()
	outcome := domain.AttemptOutcome{
		ResponseStatus: resp.StatusCode,
		Duration:       s.clock.Now().Sub(start),
		RetryAfter:     parseRetryAfter(resp.Header.Get("Retry-After"), s.clock.Now()),
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		outcome.Err = fmt.Errorf("endpoint answered %d", resp.StatusCode)
	}
	return outcome
}

func describeSendError(err error) error {
	switch {
	case errors.Is(err, errDeniedAddress):
		return errDeniedAddress
	case errors.Is(err, context.DeadlineExceeded) || isTimeout(err):
		return errors.New("endpoint did not answer in time")
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		err = urlErr.Err
	}
	return errors.New(cleanMessage(err.Error()))
}

// cleanMessage makes text that may quote the endpoint's bytes safe to store and show: Postgres refuses invalid UTF-8
// and NUL, and an attempt it refuses is sent again.
func cleanMessage(message string) string {
	message = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return utf8.RuneError
		}
		return r
	}, message)
	if len(message) <= maxErrorLength {
		return message
	}
	end := maxErrorLength
	for !utf8.RuneStart(message[end]) {
		end--
	}
	return message[:end]
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil {
		if seconds <= 0 {
			return 0
		}
		return time.Duration(seconds) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil && at.After(now) {
		return at.Sub(now)
	}
	return 0
}
