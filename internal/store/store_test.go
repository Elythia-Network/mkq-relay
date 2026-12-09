package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func openTest(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "relay.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func sub(domain string, status Status) Subscriber {
	return Subscriber{
		Domain:   domain,
		ActorURL: "https://" + domain + "/actor",
		InboxURL: "https://" + domain + "/inbox",
		Kind:     KindMastodon,
		Status:   status,
		FollowID: "https://" + domain + "/follow/1",
	}
}

func TestSubscriberCRUD(t *testing.T) {
	ctx := context.Background()
	s := openTest(t)

	if err := s.UpsertSubscriber(ctx, sub("A.example", StatusPending)); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetSubscriber(ctx, "a.example")
	if err != nil {
		t.Fatal(err)
	}
	if got.Domain != "a.example" || got.Status != StatusPending {
		t.Errorf("unexpected row: %+v", got)
	}

	if err := s.SetSubscriberStatus(ctx, "a.example", StatusAccepted); err != nil {
		t.Fatal(err)
	}
	accepted, _ := s.ListSubscribers(ctx, StatusAccepted)
	if len(accepted) != 1 {
		t.Fatalf("want 1 accepted, got %d", len(accepted))
	}

	if err := s.DeleteSubscriber(ctx, "a.example"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetSubscriber(ctx, "a.example"); !errors.Is(err, ErrNotFound) {
		t.Errorf("want ErrNotFound, got %v", err)
	}
	if err := s.DeleteSubscriber(ctx, "a.example"); !errors.Is(err, ErrNotFound) {
		t.Errorf("second delete: want ErrNotFound, got %v", err)
	}
	if err := s.SetSubscriberStatus(ctx, "missing.example", StatusAccepted); !errors.Is(err, ErrNotFound) {
		t.Errorf("status on missing: want ErrNotFound, got %v", err)
	}
}

func TestBlockRemovesSubscribersIncludingSubdomains(t *testing.T) {
	ctx := context.Background()
	s := openTest(t)
	for _, d := range []string{"bad.example", "sub.bad.example", "notbad.example", "good.example"} {
		if err := s.UpsertSubscriber(ctx, sub(d, StatusAccepted)); err != nil {
			t.Fatal(err)
		}
	}
	removed, err := s.AddRule(ctx, "bad.example", RuleBlock, "spam")
	if err != nil {
		t.Fatal(err)
	}
	if len(removed) != 2 {
		t.Errorf("want 2 removed (bad, sub.bad), got %v", removed)
	}
	left, _ := s.ListSubscribers(ctx, "")
	if len(left) != 2 || left[0].Domain != "good.example" || left[1].Domain != "notbad.example" {
		t.Errorf("unexpected remaining subscribers: %+v", left)
	}
}

func TestBlockPortSemantics(t *testing.T) {
	ctx := context.Background()
	s := openTest(t)
	for _, d := range []string{"host.example:8443", "host.example:9443", "a_b.example", "aXb.example"} {
		_ = s.UpsertSubscriber(ctx, sub(d, StatusAccepted))
	}
	// ポート付きルールはそのポートだけに効く。
	if removed, _ := s.AddRule(ctx, "host.example:8443", RuleBlock, ""); len(removed) != 1 || removed[0] != "host.example:8443" {
		t.Errorf("port-specific block removed %v", removed)
	}
	// ポートなしルールは全ポートに効く。
	if removed, _ := s.AddRule(ctx, "host.example", RuleBlock, ""); len(removed) != 1 || removed[0] != "host.example:9443" {
		t.Errorf("host block removed %v", removed)
	}
	// "_" はワイルドカードとして扱わない。
	if removed, _ := s.AddRule(ctx, "a_b.example", RuleBlock, ""); len(removed) != 1 || removed[0] != "a_b.example" {
		t.Errorf("underscore must match literally, removed %v", removed)
	}
}

func TestRules(t *testing.T) {
	ctx := context.Background()
	s := openTest(t)
	if _, err := s.AddRule(ctx, "a.example", RuleAllow, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AddRule(ctx, "b.example", RuleBlock, "r"); err != nil {
		t.Fatal(err)
	}
	all, _ := s.ListRules(ctx, "")
	if len(all) != 2 {
		t.Fatalf("want 2 rules, got %d", len(all))
	}
	blocks, _ := s.ListRules(ctx, RuleBlock)
	if len(blocks) != 1 || blocks[0].Reason != "r" {
		t.Errorf("unexpected block list: %+v", blocks)
	}
	if err := s.RemoveRule(ctx, "b.example", RuleBlock); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveRule(ctx, "b.example", RuleBlock); !errors.Is(err, ErrNotFound) {
		t.Errorf("want ErrNotFound, got %v", err)
	}
}

func TestDomainOf(t *testing.T) {
	cases := map[string]string{
		"https://Mastodon.Example/users/a": "mastodon.example",
		"https://host.example:8443/actor":  "host.example:8443",
	}
	for in, want := range cases {
		got, err := DomainOf(in)
		if err != nil || got != want {
			t.Errorf("DomainOf(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"ftp://x.example/a", "https:///nohost", "::"} {
		if _, err := DomainOf(bad); err == nil {
			t.Errorf("DomainOf(%q): expected error", bad)
		}
	}
}
