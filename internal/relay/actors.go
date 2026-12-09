package relay

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/elythia-network/mkq-relay/internal/activitypub"
	"github.com/elythia-network/mkq-relay/internal/store"
)

const (
	keyCachePrefix = "relay:key:"
	keyCacheTTL    = 24 * time.Hour
	// keyRefreshMinAge: 検証失敗時の鍵再取得はキャッシュがこれより古いときだけ。
	// 不正署名を大量に送られても、相手サーバーへの再取得が増幅しないように。
	keyRefreshMinAge = 5 * time.Minute
)

// errGone marks a remote object that no longer exists (404 / 410).
var errGone = errors.New("remote object gone")

// resolvedKey is a verified mapping keyId -> (PEM, owning actor).
type resolvedKey struct {
	PEM       string `json:"pem"`
	Owner     string `json:"owner"`
	FetchedAt int64  `json:"fetchedAt"`
}

// RemoteActor is the subset of a remote actor document the relay uses.
type RemoteActor struct {
	ID        string          `json:"id"`
	Type      json.RawMessage `json:"type"`
	Inbox     string          `json:"inbox"`
	Endpoints struct {
		SharedInbox string `json:"sharedInbox"`
	} `json:"endpoints"`
	PublicKey       json.RawMessage `json:"publicKey"`
	AssertionMethod json.RawMessage `json:"assertionMethod"`

	// key object form (keyId URL serving a bare Key)
	Owner        string `json:"owner"`
	PublicKeyPem string `json:"publicKeyPem"`
}

// DeliveryInbox prefers the shared inbox.
func (a *RemoteActor) DeliveryInbox() string {
	if a.Endpoints.SharedInbox != "" {
		return a.Endpoints.SharedInbox
	}
	return a.Inbox
}

type publicKeyEntry struct {
	ID                 string `json:"id"`
	Owner              string `json:"owner"`
	Controller         string `json:"controller"`
	PublicKeyPem       string `json:"publicKeyPem"`
	PublicKeyMultibase string `json:"publicKeyMultibase"`
}

func decodeKeyEntries(raw json.RawMessage) []publicKeyEntry {
	if len(raw) == 0 {
		return nil
	}
	var many []publicKeyEntry
	if json.Unmarshal(raw, &many) == nil {
		return many
	}
	var one publicKeyEntry
	if json.Unmarshal(raw, &one) == nil {
		return []publicKeyEntry{one}
	}
	return nil
}

// findKey returns the PEM for keyID declared by the actor document.
func (a *RemoteActor) findKey(keyID string) (string, bool) {
	for _, k := range decodeKeyEntries(a.PublicKey) {
		if k.ID == keyID && k.PublicKeyPem != "" {
			return k.PublicKeyPem, true
		}
	}
	for _, k := range decodeKeyEntries(a.AssertionMethod) {
		if k.ID != keyID || k.PublicKeyMultibase == "" {
			continue
		}
		pub, err := activitypub.DecodeEd25519Multikey(k.PublicKeyMultibase)
		if err != nil {
			continue
		}
		pemStr, err := activitypub.MarshalEd25519PublicKeyPEM(pub)
		if err != nil {
			continue
		}
		return pemStr, true
	}
	return "", false
}

// fetchObject performs a signed GET that refuses cross-host redirects and
// checks the document id stays on the requested host.
func (r *Relay) fetchObject(url string) (*RemoteActor, error) {
	if err := r.checkRemoteURL(url); err != nil {
		return nil, err
	}
	body, _, err := r.fetcher.FetchJSONWithURLSameHost(url, r.key.Signing)
	if err != nil {
		var se *activitypub.StatusError
		if errors.As(err, &se) && (se.StatusCode == 404 || se.StatusCode == 410) {
			return nil, fmt.Errorf("%w: %s", errGone, url)
		}
		return nil, err
	}
	var doc RemoteActor
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("decode %s: %w", url, err)
	}
	if err := sameHost(url, doc.ID); err != nil {
		return nil, err
	}
	return &doc, nil
}

// FetchActor fetches an actor document.
func (r *Relay) FetchActor(ctx context.Context, url string) (*RemoteActor, error) {
	_ = ctx
	a, err := r.fetchObject(url)
	if err != nil {
		return nil, err
	}
	if a.ID != url {
		return nil, fmt.Errorf("actor id %q does not match %q", a.ID, url)
	}
	if a.Inbox == "" {
		return nil, fmt.Errorf("actor %s has no inbox", url)
	}
	if err := r.checkRemoteURL(a.DeliveryInbox()); err != nil {
		return nil, err
	}
	if err := sameHost(url, a.DeliveryInbox()); err != nil {
		return nil, fmt.Errorf("actor inbox: %w", err)
	}
	return a, nil
}

// resolveKey returns the PEM and owner for keyID. With refresh, a cache
// entry older than keyRefreshMinAge is bypassed. cached reports whether the
// result came from a cache (so a failed verification may retry fresh).
func (r *Relay) resolveKey(ctx context.Context, keyID string, refresh bool) (k resolvedKey, cached bool, err error) {
	sum := sha256.Sum256([]byte(keyID))
	redisKey := keyCachePrefix + hex.EncodeToString(sum[:])
	now := time.Now()

	if hit, ok := r.lookupKey(ctx, keyID, redisKey); ok {
		if !refresh || now.Sub(time.Unix(hit.FetchedAt, 0)) < keyRefreshMinAge {
			return hit, true, nil
		}
	}

	doc, err := r.fetchObject(activitypub.ResolveKeyURL(keyID))
	if err != nil {
		return resolvedKey{}, false, err
	}
	k = resolvedKey{FetchedAt: now.Unix()}
	if pemStr, ok := doc.findKey(keyID); ok {
		k.PEM, k.Owner = pemStr, doc.ID
	} else if doc.PublicKeyPem != "" && doc.ID == keyID && doc.Owner != "" {
		// keyId が鍵オブジェクト単体を返す実装 (owner は同一ホストに限る)。
		if err := sameHost(keyID, doc.Owner); err != nil {
			return resolvedKey{}, false, err
		}
		k.PEM, k.Owner = doc.PublicKeyPem, doc.Owner
	} else {
		return resolvedKey{}, false, fmt.Errorf("key %s not declared by %s", keyID, doc.ID)
	}

	r.keys.Add(keyID, k)
	if raw, err := json.Marshal(k); err == nil {
		_ = r.rdb.Set(ctx, redisKey, raw, keyCacheTTL).Err()
	}
	return k, false, nil
}

func (r *Relay) lookupKey(ctx context.Context, keyID, redisKey string) (resolvedKey, bool) {
	if k, ok := r.keys.Get(keyID); ok {
		return k, true
	}
	raw, err := r.rdb.Get(ctx, redisKey).Bytes()
	if err != nil {
		return resolvedKey{}, false
	}
	var k resolvedKey
	if json.Unmarshal(raw, &k) != nil || k.PEM == "" {
		return resolvedKey{}, false
	}
	r.keys.Add(keyID, k)
	return k, true
}

// checkRemoteURL enforces https unless private addresses are allowed (tests).
func (r *Relay) checkRemoteURL(raw string) error {
	if _, err := store.DomainOf(raw); err != nil {
		return err
	}
	if !r.cfg.AllowPrivateAddress && !hasHTTPSScheme(raw) {
		return fmt.Errorf("refusing non-https url %q", raw)
	}
	return nil
}

func hasHTTPSScheme(raw string) bool {
	return len(raw) > 8 && raw[:8] == "https://"
}

func sameHost(a, b string) error {
	ha, err := store.DomainOf(a)
	if err != nil {
		return err
	}
	hb, err := store.DomainOf(b)
	if err != nil {
		return err
	}
	if ha != hb {
		return fmt.Errorf("host mismatch: %s vs %s", ha, hb)
	}
	return nil
}
