package bootstrap

import (
	"strings"
	"testing"
	"time"
)

func newValidDeliveryConfig() Config {
	return Config{
		SendTimeout:         10 * time.Second,
		Lease:               30 * time.Second,
		DispatchConcurrency: 32,
		MaxInFlight:         4,
		RetryJitter:         0.2,
		CircuitThreshold:    5,
		CircuitBaseDelay:    30 * time.Second,
		CircuitMaxDelay:     30 * time.Minute,
		DeliveryMaxAge:      72 * time.Hour,
		DisableAfter:        120 * time.Hour,
	}
}

func TestCheckDeliveryConfigAcceptsTheDefaults(t *testing.T) {
	if err := checkDeliveryConfig(newValidDeliveryConfig()); err != nil {
		t.Fatal(err)
	}
}

func TestCheckDeliveryConfigRefusesSettingsThatBreakTheRetries(t *testing.T) {
	cases := map[string]func(*Config){
		"NAGARE_RETRY_JITTER":      func(c *Config) { c.RetryJitter = 1.5 },
		"NAGARE_RETRY_SCHEDULE":    func(c *Config) { c.RetrySchedule = []time.Duration{time.Second, 0} },
		"NAGARE_CIRCUIT_THRESHOLD": func(c *Config) { c.CircuitThreshold = 0 },
		"NAGARE_CIRCUIT_MAX_DELAY": func(c *Config) { c.CircuitMaxDelay = time.Second },
		"NAGARE_DELIVERY_MAX_AGE":  func(c *Config) { c.DeliveryMaxAge = 0 },
		"NAGARE_MAX_IN_FLIGHT":     func(c *Config) { c.MaxInFlight = 0 },
		"NAGARE_LEASE":             func(c *Config) { c.Lease = 5 * time.Second },
		"NAGARE_DISABLE_AFTER":     func(c *Config) { c.DisableAfter = -time.Hour },
	}
	for name, change := range cases {
		cfg := newValidDeliveryConfig()
		change(&cfg)
		err := checkDeliveryConfig(cfg)
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: error = %v", name, err)
		}
	}
}
