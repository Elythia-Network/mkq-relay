package store

import (
	"context"
	"strings"
)

// Snapshot is an immutable view of relay state used on hot paths
// (inbox pre-checks and fan-out). Build a new one after every change.
type Snapshot struct {
	allowlistMode bool
	subscribers   map[string]Subscriber
	accepted      []Subscriber
	blocked       map[string]struct{}
	allowed       map[string]struct{}
}

// LoadSnapshot reads all state from the database.
func (s *Store) LoadSnapshot(ctx context.Context, allowlistMode bool) (*Snapshot, error) {
	subs, err := s.ListSubscribers(ctx, "")
	if err != nil {
		return nil, err
	}
	rules, err := s.ListRules(ctx, "")
	if err != nil {
		return nil, err
	}
	return NewSnapshot(allowlistMode, subs, rules), nil
}

// NewSnapshot builds a Snapshot from raw rows.
func NewSnapshot(allowlistMode bool, subs []Subscriber, rules []DomainRule) *Snapshot {
	snap := &Snapshot{
		allowlistMode: allowlistMode,
		subscribers:   make(map[string]Subscriber, len(subs)),
		blocked:       map[string]struct{}{},
		allowed:       map[string]struct{}{},
	}
	for _, r := range rules {
		switch r.Rule {
		case RuleBlock:
			snap.blocked[r.Domain] = struct{}{}
		case RuleAllow:
			snap.allowed[r.Domain] = struct{}{}
		}
	}
	for _, sub := range subs {
		snap.subscribers[sub.Domain] = sub
		// 既存購読者が後からブロックされた場合でも配送しないよう、ここでも弾く。
		if sub.Status == StatusAccepted && snap.Permitted(sub.Domain) {
			snap.accepted = append(snap.accepted, sub)
		}
	}
	return snap
}

// matchSuffix reports whether a rule in set covers domain. A rule with a
// port ("host:8443") matches only that exact host and port; a rule without
// one matches the host on any port and all of its subdomains.
func matchSuffix(set map[string]struct{}, domain string) bool {
	if len(set) == 0 {
		return false
	}
	full := NormalizeDomain(domain)
	if _, ok := set[full]; ok {
		return true
	}
	host := stripPort(full)
	for {
		if _, ok := set[host]; ok {
			return true
		}
		dot := strings.IndexByte(host, '.')
		if dot < 0 {
			return false
		}
		host = host[dot+1:]
	}
}

// stripPort removes a trailing ":port", leaving bracketed IPv6 intact.
func stripPort(host string) string {
	if i := strings.LastIndexByte(host, ':'); i >= 0 && !strings.Contains(host[i:], "]") {
		return host[:i]
	}
	return host
}

// Blocked reports whether domain (or a parent) is blocked.
func (s *Snapshot) Blocked(domain string) bool { return matchSuffix(s.blocked, domain) }

// Permitted reports whether the domain policy lets domain interact with the
// relay at all: not blocked, and allowed when allowlist mode is on.
func (s *Snapshot) Permitted(domain string) bool {
	if s.Blocked(domain) {
		return false
	}
	if s.allowlistMode && !matchSuffix(s.allowed, domain) {
		return false
	}
	return true
}

// Subscriber returns the subscriber row for domain, if any.
func (s *Snapshot) Subscriber(domain string) (Subscriber, bool) {
	sub, ok := s.subscribers[NormalizeDomain(domain)]
	return sub, ok
}

// IsAcceptedSubscriber reports whether domain may send activities to relay.
func (s *Snapshot) IsAcceptedSubscriber(domain string) bool {
	sub, ok := s.Subscriber(domain)
	return ok && sub.Status == StatusAccepted && s.Permitted(domain)
}

// Accepted returns the accepted, permitted subscribers. The slice is shared;
// callers must not modify it.
func (s *Snapshot) Accepted() []Subscriber { return s.accepted }
