package config

import (
	"testing"
	"time"
)

func envOf(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := load(envOf(map[string]string{"RELAY_DOMAIN": "Relay.Example.com"}), true)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Domain != "relay.example.com" {
		t.Errorf("domain should be lower-cased, got %q", cfg.Domain)
	}
	if cfg.ApprovalMode != ApprovalAuto {
		t.Errorf("default approval mode should be auto, got %q", cfg.ApprovalMode)
	}
	if cfg.DeliverConcurrency != 256 || cfg.DeliverTimeout != 15*time.Second {
		t.Errorf("unexpected deliver defaults: %d %s", cfg.DeliverConcurrency, cfg.DeliverTimeout)
	}
	if cfg.ActorURL() != "https://relay.example.com/actor" {
		t.Errorf("unexpected actor url %q", cfg.ActorURL())
	}
}

func TestLoadRejectsInvalidValues(t *testing.T) {
	cases := map[string]map[string]string{
		"missing domain":     {},
		"domain with scheme": {"RELAY_DOMAIN": "https://relay.example.com"},
		"bad approval":       {"RELAY_DOMAIN": "r.example", "RELAY_APPROVAL_MODE": "sometimes"},
		"bad int":            {"RELAY_DOMAIN": "r.example", "RELAY_DELIVER_CONCURRENCY": "-1"},
		"bad bool":           {"RELAY_DOMAIN": "r.example", "RELAY_ALLOWLIST_MODE": "maybe"},
		"bad duration":       {"RELAY_DOMAIN": "r.example", "RELAY_DELIVER_TIMEOUT": "fast"},
		"bad log level":      {"RELAY_DOMAIN": "r.example", "RELAY_LOG_LEVEL": "loud"},
	}
	for name, env := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := load(envOf(env), true); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestLoadDomainOptionalForAdmin(t *testing.T) {
	if _, err := load(envOf(map[string]string{}), false); err != nil {
		t.Fatalf("admin commands must not require RELAY_DOMAIN: %v", err)
	}
}

func TestLoadManualMode(t *testing.T) {
	cfg, err := load(envOf(map[string]string{"RELAY_DOMAIN": "r.example", "RELAY_APPROVAL_MODE": "MANUAL", "RELAY_ALLOWLIST_MODE": "true"}), true)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ApprovalMode != ApprovalManual || !cfg.AllowlistMode {
		t.Errorf("expected manual+allowlist, got %q %v", cfg.ApprovalMode, cfg.AllowlistMode)
	}
}
