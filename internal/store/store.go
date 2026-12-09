// Package store persists relay state (subscribers and domain rules) in SQLite
// and exposes an immutable in-memory Snapshot for the delivery hot path.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite" // database/sql driver "sqlite"
)

// Kind is the relay protocol a subscriber speaks.
type Kind string

const (
	// KindMastodon subscribers Follow the Public collection and receive
	// activities forwarded verbatim.
	KindMastodon Kind = "mastodon"
	// KindLitePub subscribers Follow the relay actor and receive Announces.
	KindLitePub Kind = "litepub"
)

// Status is the approval state of a subscription.
type Status string

const (
	// StatusPending awaits operator approval (manual mode).
	StatusPending Status = "pending"
	// StatusAccepted receives relayed activities.
	StatusAccepted Status = "accepted"
)

// Rule is a domain policy entry.
type Rule string

const (
	// RuleBlock rejects the domain and its subdomains.
	RuleBlock Rule = "block"
	// RuleAllow admits the domain (and subdomains) in allowlist mode.
	RuleAllow Rule = "allow"
)

// ErrNotFound is returned when a row does not exist.
var ErrNotFound = errors.New("store: not found")

// Subscriber is one subscribed instance.
type Subscriber struct {
	Domain    string    `json:"domain"`
	ActorURL  string    `json:"actor"`
	InboxURL  string    `json:"inbox"`
	Kind      Kind      `json:"kind"`
	Status    Status    `json:"status"`
	FollowID  string    `json:"followId"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// DomainRule is one block / allow entry.
type DomainRule struct {
	Domain    string    `json:"domain"`
	Rule      Rule      `json:"rule"`
	Reason    string    `json:"reason"`
	CreatedAt time.Time `json:"createdAt"`
}

// Store wraps the SQLite database.
type Store struct {
	db  *sql.DB
	now func() time.Time
}

const schema = `
CREATE TABLE IF NOT EXISTS subscribers (
	domain     TEXT PRIMARY KEY,
	actor_url  TEXT NOT NULL,
	inbox_url  TEXT NOT NULL,
	kind       TEXT NOT NULL CHECK (kind IN ('mastodon', 'litepub')),
	status     TEXT NOT NULL CHECK (status IN ('pending', 'accepted')),
	follow_id  TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS domain_rules (
	domain     TEXT NOT NULL,
	rule       TEXT NOT NULL CHECK (rule IN ('block', 'allow')),
	reason     TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	PRIMARY KEY (domain, rule)
);
`

// Open opens (creating if needed) the database at path.
func Open(path string) (*Store, error) {
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("store: create dir: %w", err)
		}
	}
	// WAL: serve プロセスの読み取りと admin CLI の書き込みを並行させるため。
	// busy_timeout: 書き込み競合時に即 SQLITE_BUSY を返さず待たせる。
	dsn := "file:" + path + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: open: %w", err)
	}
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("store: migrate: %w", err)
	}
	return &Store{db: db, now: time.Now}, nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

// NormalizeDomain lower-cases d and strips surrounding whitespace and dots.
func NormalizeDomain(d string) string {
	return strings.Trim(strings.ToLower(strings.TrimSpace(d)), ".")
}

// DomainOf returns the normalized host (with port, if any) of rawURL.
func DomainOf(rawURL string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}
	if u.Scheme != "https" && u.Scheme != "http" {
		return "", fmt.Errorf("store: unsupported scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return "", errors.New("store: url has no host")
	}
	return NormalizeDomain(u.Host), nil
}

// UpsertSubscriber inserts or replaces the subscriber for s.Domain.
// CreatedAt is preserved on update.
func (s *Store) UpsertSubscriber(ctx context.Context, sub Subscriber) error {
	now := s.now().Unix()
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO subscribers (domain, actor_url, inbox_url, kind, status, follow_id, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (domain) DO UPDATE SET
			actor_url = excluded.actor_url,
			inbox_url = excluded.inbox_url,
			kind = excluded.kind,
			status = excluded.status,
			follow_id = excluded.follow_id,
			updated_at = excluded.updated_at`,
		NormalizeDomain(sub.Domain), sub.ActorURL, sub.InboxURL, sub.Kind, sub.Status, sub.FollowID, now, now)
	if err != nil {
		return fmt.Errorf("store: upsert subscriber: %w", err)
	}
	return nil
}

// GetSubscriber returns the subscriber for domain or ErrNotFound.
func (s *Store) GetSubscriber(ctx context.Context, domain string) (Subscriber, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT domain, actor_url, inbox_url, kind, status, follow_id, created_at, updated_at
		FROM subscribers WHERE domain = ?`, NormalizeDomain(domain))
	sub, err := scanSubscriber(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Subscriber{}, ErrNotFound
	}
	return sub, err
}

// ListSubscribers returns subscribers ordered by domain. An empty status
// returns all of them.
func (s *Store) ListSubscribers(ctx context.Context, status Status) ([]Subscriber, error) {
	q := `SELECT domain, actor_url, inbox_url, kind, status, follow_id, created_at, updated_at FROM subscribers`
	var args []any
	if status != "" {
		q += ` WHERE status = ?`
		args = append(args, status)
	}
	q += ` ORDER BY domain`
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("store: list subscribers: %w", err)
	}
	defer rows.Close()
	var out []Subscriber
	for rows.Next() {
		sub, err := scanSubscriber(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sub)
	}
	return out, rows.Err()
}

// SetSubscriberStatus changes the status of an existing subscriber.
func (s *Store) SetSubscriberStatus(ctx context.Context, domain string, status Status) error {
	res, err := s.db.ExecContext(ctx, `UPDATE subscribers SET status = ?, updated_at = ? WHERE domain = ?`,
		status, s.now().Unix(), NormalizeDomain(domain))
	if err != nil {
		return fmt.Errorf("store: set status: %w", err)
	}
	return requireAffected(res)
}

// DeleteSubscriber removes a subscriber. It returns ErrNotFound if absent.
func (s *Store) DeleteSubscriber(ctx context.Context, domain string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM subscribers WHERE domain = ?`, NormalizeDomain(domain))
	if err != nil {
		return fmt.Errorf("store: delete subscriber: %w", err)
	}
	return requireAffected(res)
}

// AddRule records a block or allow rule. Blocking also removes any
// subscription of that domain or its subdomains.
func (s *Store) AddRule(ctx context.Context, domain string, rule Rule, reason string) (removed []string, err error) {
	domain = NormalizeDomain(domain)
	if domain == "" {
		return nil, errors.New("store: empty domain")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO domain_rules (domain, rule, reason, created_at) VALUES (?, ?, ?, ?)
		ON CONFLICT (domain, rule) DO UPDATE SET reason = excluded.reason`,
		domain, rule, reason, s.now().Unix()); err != nil {
		return nil, fmt.Errorf("store: add rule: %w", err)
	}
	if rule == RuleBlock {
		// 照合規則 (ポート・サブドメイン) を Snapshot と一致させるため、SQL ではなく
		// matchSuffix で判定する。購読者数は多くても数千なので全件走査で足りる。
		rows, err := tx.QueryContext(ctx, `SELECT domain FROM subscribers`)
		if err != nil {
			return nil, err
		}
		set := map[string]struct{}{domain: {}}
		for rows.Next() {
			var d string
			if err := rows.Scan(&d); err != nil {
				rows.Close()
				return nil, err
			}
			if matchSuffix(set, d) {
				removed = append(removed, d)
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
		for _, d := range removed {
			if _, err := tx.ExecContext(ctx, `DELETE FROM subscribers WHERE domain = ?`, d); err != nil {
				return nil, err
			}
		}
	}
	return removed, tx.Commit()
}

// RemoveRule deletes a rule. It returns ErrNotFound if absent.
func (s *Store) RemoveRule(ctx context.Context, domain string, rule Rule) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM domain_rules WHERE domain = ? AND rule = ?`, NormalizeDomain(domain), rule)
	if err != nil {
		return fmt.Errorf("store: remove rule: %w", err)
	}
	return requireAffected(res)
}

// ListRules returns rules ordered by domain. An empty rule returns all.
func (s *Store) ListRules(ctx context.Context, rule Rule) ([]DomainRule, error) {
	q := `SELECT domain, rule, reason, created_at FROM domain_rules`
	var args []any
	if rule != "" {
		q += ` WHERE rule = ?`
		args = append(args, rule)
	}
	q += ` ORDER BY domain, rule`
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("store: list rules: %w", err)
	}
	defer rows.Close()
	var out []DomainRule
	for rows.Next() {
		var r DomainRule
		var created int64
		if err := rows.Scan(&r.Domain, &r.Rule, &r.Reason, &created); err != nil {
			return nil, err
		}
		r.CreatedAt = time.Unix(created, 0)
		out = append(out, r)
	}
	return out, rows.Err()
}

type scanner interface{ Scan(dest ...any) error }

func scanSubscriber(r scanner) (Subscriber, error) {
	var sub Subscriber
	var created, updated int64
	if err := r.Scan(&sub.Domain, &sub.ActorURL, &sub.InboxURL, &sub.Kind, &sub.Status, &sub.FollowID, &created, &updated); err != nil {
		return Subscriber{}, err
	}
	sub.CreatedAt = time.Unix(created, 0)
	sub.UpdatedAt = time.Unix(updated, 0)
	return sub, nil
}

func requireAffected(res sql.Result) error {
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}
