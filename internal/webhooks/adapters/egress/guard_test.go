package egress

import (
	"context"
	"errors"
	"net/netip"
	"testing"

	"github.com/kumi-labs/kumi-core/go/errs"

	"github.com/kumi-labs/platform-nagare/internal/webhooks/domain"
)

func newTestPolicy(t *testing.T, allowed []string, answers map[string][]string) *Policy {
	t.Helper()
	policy, err := NewPolicy([]string{"203.0.114.0/24"}, allowed)
	if err != nil {
		t.Fatal(err)
	}
	policy.lookup = func(_ context.Context, host string) ([]netip.Addr, error) {
		values, ok := answers[host]
		if !ok {
			return nil, errors.New("no such host")
		}
		addrs := make([]netip.Addr, len(values))
		for i, v := range values {
			addrs[i] = netip.MustParseAddr(v)
		}
		return addrs, nil
	}
	return policy
}

func TestCheckURLAcceptsPublicHTTPSEndpoints(t *testing.T) {
	policy := newTestPolicy(t, nil, map[string][]string{"hooks.example.com": {"93.184.215.14", "2606:2800:21f:cb07:6820:80da:af6b:8b2c"}})
	for _, url := range []string{"https://hooks.example.com/kumi", "https://hooks.example.com:8443/a?b=c", "https://93.184.215.14/x"} {
		if err := policy.CheckURL(context.Background(), url); err != nil {
			t.Errorf("%s: %v", url, err)
		}
	}
}

func TestCheckURLRefusesWhatNagareMustNotCall(t *testing.T) {
	policy := newTestPolicy(t, nil, map[string][]string{
		"internal.example.com": {"10.0.0.7"},
		"mixed.example.com":    {"93.184.215.14", "127.0.0.1"},
		"metadata.example.com": {"169.254.169.254"},
		"denied.example.com":   {"203.0.114.9"},
		"mapped.example.com":   {"::ffff:192.168.0.1"},
	})
	cases := []string{
		"http://hooks.example.com/kumi",
		"https://user:pass@hooks.example.com/kumi",
		"https://hooks.example.com:22/kumi",
		"https://hooks.example.com/kumi#frag",
		"https://internal.example.com/",
		"https://mixed.example.com/",
		"https://metadata.example.com/",
		"https://denied.example.com/",
		"https://mapped.example.com/",
		"https://[::1]/",
		"https://127.0.0.1:8443/",
		"https://unknown.example.com/",
		"https:///nohost",
	}
	for _, url := range cases {
		err := policy.CheckURL(context.Background(), url)
		if e, ok := errs.As(err); !ok || e.Code() != domain.ErrInvalidWebhookURL.Code {
			t.Errorf("%s: want %s, got %v", url, domain.ErrInvalidWebhookURL.Code, err)
		}
	}
}

func TestAllowedRangesOpenPrivateAddressesForLocalRuns(t *testing.T) {
	policy := newTestPolicy(t, []string{"127.0.0.1/32"}, nil)
	if err := policy.CheckURL(context.Background(), "https://127.0.0.1:8443/hook"); err != nil {
		t.Fatal(err)
	}
	if policy.IsAllowed(netip.MustParseAddr("127.0.0.2")) {
		t.Error("only the allowed range opens")
	}
}

func TestControlDialRefusesDeniedAddresses(t *testing.T) {
	policy := newTestPolicy(t, nil, nil)
	if err := policy.controlDial("tcp4", "10.1.2.3:443", nil); !errors.Is(err, errDeniedAddress) {
		t.Errorf("private address: %v", err)
	}
	if err := policy.controlDial("tcp4", "93.184.215.14:443", nil); err != nil {
		t.Errorf("public address: %v", err)
	}
}
