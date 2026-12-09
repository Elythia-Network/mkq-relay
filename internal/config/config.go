// Package config loads relay settings from RELAY_* environment variables.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// ApprovalMode controls how incoming Follow requests are handled.
type ApprovalMode string

const (
	// ApprovalAuto accepts every Follow that passes the domain policy.
	ApprovalAuto ApprovalMode = "auto"
	// ApprovalManual stores Follows as pending until an operator accepts them.
	ApprovalManual ApprovalMode = "manual"
)

// Config is the full runtime configuration of the relay.
type Config struct {
	Domain                string
	Listen                string
	MetricsListen         string
	RedisURL              string
	DBPath                string
	KeyPath               string
	ApprovalMode          ApprovalMode
	AllowlistMode         bool
	InboxConcurrency      int
	BroadcastConcurrency  int
	DeliverConcurrency    int
	DeliverTimeout        time.Duration
	DeliverAttempts       int
	AllowPrivateAddress   bool
	LogLevel              slog.Level
	MaxBodyBytes          int64
	SignatureMaxClockSkew time.Duration
	Outbound              Outbound
}

// Load reads the configuration from the environment.
// When requireDomain is false (admin CLI), RELAY_DOMAIN may be empty.
func Load(requireDomain bool) (*Config, error) {
	return load(os.Getenv, requireDomain)
}

func load(getenv func(string) string, requireDomain bool) (*Config, error) {
	var errs []error
	get := func(key, def string) string {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
		return def
	}
	getInt := func(key string, def int) int {
		raw := get(key, "")
		if raw == "" {
			return def
		}
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			errs = append(errs, fmt.Errorf("%s: must be a positive integer, got %q", key, raw))
			return def
		}
		return n
	}
	getBool := func(key string, def bool) bool {
		raw := get(key, "")
		if raw == "" {
			return def
		}
		b, err := strconv.ParseBool(raw)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: must be a boolean, got %q", key, raw))
			return def
		}
		return b
	}
	getDuration := func(key string, def time.Duration) time.Duration {
		raw := get(key, "")
		if raw == "" {
			return def
		}
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%s: must be a positive duration, got %q", key, raw))
			return def
		}
		return d
	}

	cfg := &Config{
		Domain:                strings.ToLower(get("RELAY_DOMAIN", "")),
		Listen:                get("RELAY_LISTEN", ":8080"),
		MetricsListen:         get("RELAY_METRICS_LISTEN", "127.0.0.1:9090"),
		RedisURL:              get("RELAY_REDIS_URL", "redis://localhost:6379/0"),
		DBPath:                get("RELAY_DB_PATH", "./data/relay.db"),
		KeyPath:               get("RELAY_KEY_PATH", "./data/actor.pem"),
		ApprovalMode:          ApprovalMode(strings.ToLower(get("RELAY_APPROVAL_MODE", string(ApprovalAuto)))),
		AllowlistMode:         getBool("RELAY_ALLOWLIST_MODE", false),
		InboxConcurrency:      getInt("RELAY_INBOX_CONCURRENCY", 32),
		BroadcastConcurrency:  getInt("RELAY_BROADCAST_CONCURRENCY", 8),
		DeliverConcurrency:    getInt("RELAY_DELIVER_CONCURRENCY", 256),
		DeliverTimeout:        getDuration("RELAY_DELIVER_TIMEOUT", 15*time.Second),
		DeliverAttempts:       getInt("RELAY_DELIVER_ATTEMPTS", 8),
		AllowPrivateAddress:   getBool("RELAY_ALLOW_PRIVATE_ADDRESS", false),
		MaxBodyBytes:          int64(getInt("RELAY_MAX_BODY_BYTES", 1<<20)),
		SignatureMaxClockSkew: getDuration("RELAY_SIGNATURE_MAX_SKEW", time.Hour),
	}

	switch cfg.ApprovalMode {
	case ApprovalAuto, ApprovalManual:
	default:
		errs = append(errs, fmt.Errorf("RELAY_APPROVAL_MODE: must be auto or manual, got %q", cfg.ApprovalMode))
	}

	out, outErrs := loadOutbound(get)
	cfg.Outbound = out
	errs = append(errs, outErrs...)

	if err := cfg.LogLevel.UnmarshalText([]byte(get("RELAY_LOG_LEVEL", "info"))); err != nil {
		errs = append(errs, fmt.Errorf("RELAY_LOG_LEVEL: %w", err))
	}

	if requireDomain {
		if cfg.Domain == "" {
			errs = append(errs, errors.New("RELAY_DOMAIN: required"))
		} else if strings.ContainsAny(cfg.Domain, "/:@ ") {
			errs = append(errs, fmt.Errorf("RELAY_DOMAIN: must be a bare host name, got %q", cfg.Domain))
		}
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return cfg, nil
}

// ActorURL returns the relay actor's ActivityPub id.
func (c *Config) ActorURL() string { return "https://" + c.Domain + "/actor" }

// InboxURL returns the relay's shared inbox URL.
func (c *Config) InboxURL() string { return "https://" + c.Domain + "/inbox" }

// KeyID returns the keyId used in outgoing HTTP signatures.
func (c *Config) KeyID() string { return c.ActorURL() + "#main-key" }
