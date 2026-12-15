package egress

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"syscall"

	"github.com/kumi-labs/platform-nagare/internal/webhooks/domain"
)

const (
	minHighPort = 1024
	maxPort     = 65535
)

var defaultDenied = []string{
	"0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12",
	"192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24", "192.168.0.0/16", "198.18.0.0/15", "198.51.100.0/24",
	"203.0.113.0/24", "224.0.0.0/4", "240.0.0.0/4",
	"::/128", "::1/128", "64:ff9b::/96", "64:ff9b:1::/48", "100::/64", "2001::/23", "2001:db8::/32",
	"2002::/16", "fc00::/7", "fe80::/10", "ff00::/8",
}

var errDeniedAddress = errors.New("the endpoint resolves to an address nagare does not call")

type Policy struct {
	denied  []netip.Prefix
	allowed []netip.Prefix
	lookup  func(ctx context.Context, host string) ([]netip.Addr, error)
}

var _ domain.URLGuard = (*Policy)(nil)

func NewPolicy(extraDenied, allowed []string) (*Policy, error) {
	denied, err := parsePrefixes(append(append([]string{}, defaultDenied...), extraDenied...))
	if err != nil {
		return nil, err
	}
	allow, err := parsePrefixes(allowed)
	if err != nil {
		return nil, err
	}
	return &Policy{
		denied:  denied,
		allowed: allow,
		lookup: func(ctx context.Context, host string) ([]netip.Addr, error) {
			return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		},
	}, nil
}

func (p *Policy) CheckURL(ctx context.Context, rawURL string) error {
	u, err := url.Parse(rawURL)
	if err != nil {
		return domain.NewInvalidWebhookURL("it is not a valid url")
	}
	if u.Scheme != "https" {
		return domain.NewInvalidWebhookURL("it must use https")
	}
	if u.User != nil {
		return domain.NewInvalidWebhookURL("it must not carry user info")
	}
	if u.Fragment != "" || u.RawFragment != "" {
		return domain.NewInvalidWebhookURL("it must not carry a fragment")
	}
	host := u.Hostname()
	if host == "" {
		return domain.NewInvalidWebhookURL("it has no host")
	}
	if err = checkPort(u.Port()); err != nil {
		return err
	}
	addrs, err := p.resolve(ctx, host)
	if err != nil {
		return domain.NewInvalidWebhookURL("its host does not resolve")
	}
	for _, addr := range addrs {
		if !p.IsAllowed(addr) {
			return domain.NewInvalidWebhookURL("its host resolves to a private or reserved address")
		}
	}
	return nil
}

func (p *Policy) IsAllowed(addr netip.Addr) bool {
	addr = addr.Unmap()
	for _, prefix := range p.allowed {
		if prefix.Contains(addr) {
			return true
		}
	}
	for _, prefix := range p.denied {
		if prefix.Contains(addr) {
			return false
		}
	}
	return addr.IsGlobalUnicast()
}

func (p *Policy) controlDial(_, address string, _ syscall.RawConn) error {
	addrPort, err := netip.ParseAddrPort(address)
	if err != nil {
		return fmt.Errorf("egress: parse dial address: %w", err)
	}
	if !p.IsAllowed(addrPort.Addr()) {
		return errDeniedAddress
	}
	return nil
}

func (p *Policy) resolve(ctx context.Context, host string) ([]netip.Addr, error) {
	if addr, err := netip.ParseAddr(strings.Trim(host, "[]")); err == nil {
		return []netip.Addr{addr}, nil
	}
	addrs, err := p.lookup(ctx, host)
	if err != nil {
		return nil, err
	}
	if len(addrs) == 0 {
		return nil, errors.New("no addresses")
	}
	return addrs, nil
}

func checkPort(raw string) error {
	if raw == "" {
		return nil
	}
	port, err := strconv.Atoi(raw)
	if err != nil || port <= 0 || port > maxPort {
		return domain.NewInvalidWebhookURL("its port is not valid")
	}
	if port != 443 && port < minHighPort {
		return domain.NewInvalidWebhookURL("its port must be 443 or above 1023")
	}
	return nil
}

func parsePrefixes(values []string) ([]netip.Prefix, error) {
	prefixes := make([]netip.Prefix, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		prefix, err := netip.ParsePrefix(value)
		if err != nil {
			return nil, fmt.Errorf("egress: parse cidr %q: %w", value, err)
		}
		prefixes = append(prefixes, prefix.Masked())
	}
	return prefixes, nil
}
