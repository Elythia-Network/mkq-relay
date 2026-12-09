package store

import "testing"

func TestSnapshotPolicy(t *testing.T) {
	rules := []DomainRule{
		{Domain: "bad.example", Rule: RuleBlock},
		{Domain: "friend.example", Rule: RuleAllow},
		{Domain: "port.example:8443", Rule: RuleBlock},
	}
	subs := []Subscriber{
		{Domain: "ok.example", Status: StatusAccepted},
		{Domain: "pending.example", Status: StatusPending},
		{Domain: "sub.bad.example", Status: StatusAccepted}, // 購読後にブロックされたケース
		{Domain: "a.friend.example", Status: StatusAccepted},
	}

	open := NewSnapshot(false, subs, rules)
	for domain, want := range map[string]bool{
		"bad.example":         false,
		"x.sub.bad.example":   false,
		"bad.example:8443":    false,
		"notbad.example":      true,
		"ok.example":          true,
		"unknown.example":     true,
		"example":             true,
		"friend.example":      true,
		"deep.friend.example": true,
		"port.example:8443":   false,
		"port.example:9443":   true,
		"port.example":        true,
	} {
		if got := open.Permitted(domain); got != want {
			t.Errorf("open mode Permitted(%q) = %v, want %v", domain, got, want)
		}
	}
	if got := len(open.Accepted()); got != 2 {
		t.Errorf("open mode: want 2 accepted (ok, a.friend), got %d", got)
	}
	if open.IsAcceptedSubscriber("pending.example") {
		t.Error("pending subscriber must not be accepted")
	}
	if open.IsAcceptedSubscriber("sub.bad.example") {
		t.Error("blocked subscriber must not be accepted")
	}
	if !open.IsAcceptedSubscriber("OK.example") {
		t.Error("lookup must be case-insensitive")
	}

	allow := NewSnapshot(true, subs, rules)
	for domain, want := range map[string]bool{
		"friend.example":      true,
		"deep.friend.example": true,
		"ok.example":          false,
		"bad.example":         false,
	} {
		if got := allow.Permitted(domain); got != want {
			t.Errorf("allowlist mode Permitted(%q) = %v, want %v", domain, got, want)
		}
	}
	if got := len(allow.Accepted()); got != 1 {
		t.Errorf("allowlist mode: want 1 accepted, got %d", got)
	}
}
