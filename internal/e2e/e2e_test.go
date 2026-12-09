// Package e2e exercises the relay end to end against fake instances and a
// real Redis (mkq needs Redis 7 Lua semantics).
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/elythia-network/mkq"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/elythia-network/mkq-relay/internal/activitypub"
	"github.com/elythia-network/mkq-relay/internal/config"
	"github.com/elythia-network/mkq-relay/internal/relay"
	"github.com/elythia-network/mkq-relay/internal/server"
	"github.com/elythia-network/mkq-relay/internal/store"
)

const relayDomain = "relay.test"

// skipOrFail skips the test, or fails it when RELAY_TEST_REQUIRE_REDIS is set.
//
// skip は成功扱いなので、CI で Redis の設定が壊れると結合テストが丸ごと無検証の
// まま緑になる。CI ではこの変数を立てて、skip の代わりに落とす。
func skipOrFail(t *testing.T, format string, args ...any) {
	t.Helper()
	if os.Getenv("RELAY_TEST_REQUIRE_REDIS") != "" {
		t.Fatalf("RELAY_TEST_REQUIRE_REDIS is set: "+format, args...)
	}
	t.Skipf(format, args...)
}

// prepareRedis returns a URL to an empty Redis database. It refuses to
// touch a database holding keys other than ones this test creates.
func prepareRedis(t *testing.T) string {
	t.Helper()
	url := os.Getenv("RELAY_TEST_REDIS_URL")
	if url == "" {
		url = "redis://127.0.0.1:6379/15"
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opts)
	defer rdb.Close()
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		skipOrFail(t, "redis not available at %s: %v", url, err)
	}
	keys, err := rdb.Keys(ctx, "*").Result()
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		if !strings.HasPrefix(k, "bull:relay-") && !strings.HasPrefix(k, "relay:") && !strings.HasPrefix(k, "apDeliveryBreaker") {
			skipOrFail(t, "redis db %s holds foreign key %q; set RELAY_TEST_REDIS_URL to an empty db", url, k)
		}
	}
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := redis.NewClient(opts)
		defer c.Close()
		_ = c.FlushDB(context.Background()).Err()
	})
	return url
}

type harness struct {
	t      *testing.T
	relay  *relay.Relay
	store  *store.Store
	srv    *httptest.Server
	cfg    *config.Config
	cancel context.CancelFunc
	reg    *prometheus.Registry
}

func newHarness(t *testing.T, mutate func(*config.Config)) *harness {
	t.Helper()
	dir := t.TempDir()
	cfg := &config.Config{
		Domain:                relayDomain,
		RedisURL:              prepareRedis(t),
		DBPath:                filepath.Join(dir, "relay.db"),
		KeyPath:               filepath.Join(dir, "actor.pem"),
		ApprovalMode:          config.ApprovalAuto,
		InboxConcurrency:      4,
		BroadcastConcurrency:  2,
		DeliverConcurrency:    8,
		DeliverTimeout:        5 * time.Second,
		DeliverAttempts:       3,
		AllowPrivateAddress:   true,
		MaxBodyBytes:          1 << 20,
		SignatureMaxClockSkew: time.Hour,
	}
	if mutate != nil {
		mutate(cfg)
	}
	st, err := store.Open(cfg.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	key, err := relay.LoadOrCreateKey(cfg.KeyPath, cfg.KeyID())
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if testing.Verbose() {
		log = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	ctx, cancel := context.WithCancel(context.Background())
	reg := prometheus.NewRegistry()
	r, err := relay.New(ctx, cfg, st, key, log, relay.Options{Metrics: reg})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(ctx, true); err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, relay: r, store: st, cfg: cfg, cancel: cancel, reg: reg, srv: httptest.NewServer(server.Handler(r))}
	t.Cleanup(func() {
		h.srv.Close()
		stopCtx, c := context.WithTimeout(context.Background(), 10*time.Second)
		defer c()
		_ = r.Stop(stopCtx)
		cancel()
		_ = r.Close()
		_ = st.Close()
	})
	return h
}

// instance is a fake fediverse server with one or more actors.
type instance struct {
	t        *testing.T
	srv      *httptest.Server
	relayPEM string
	keys     map[string]*activitypub.PrivateKey
	pems     map[string]string

	mu       sync.Mutex
	received []delivery
}

type delivery struct {
	body  []byte
	doc   map[string]any
	sigOK bool
}

func newInstance(t *testing.T, relayPEM string, users ...string) *instance {
	t.Helper()
	inst := &instance{t: t, relayPEM: relayPEM, keys: map[string]*activitypub.PrivateKey{}, pems: map[string]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /users/{name}", func(w http.ResponseWriter, req *http.Request) {
		name := req.PathValue("name")
		pemStr, ok := inst.pems[name]
		if !ok {
			http.NotFound(w, req)
			return
		}
		id := inst.actor(name)
		w.Header().Set("Content-Type", activitypub.MimeType)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"@context":  []string{activitypub.ContextURL, activitypub.SecurityContextURL},
			"id":        id,
			"type":      "Application",
			"inbox":     inst.srv.URL + "/inbox",
			"endpoints": map[string]string{"sharedInbox": inst.srv.URL + "/inbox"},
			"publicKey": map[string]string{"id": id + "#main-key", "owner": id, "publicKeyPem": pemStr},
		})
	})
	mux.HandleFunc("POST /inbox", func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		var doc map[string]any
		_ = json.Unmarshal(body, &doc)
		sigOK := activitypub.VerifyRequest(req, inst.relayPEM) == nil &&
			req.Header.Get("Digest") == activitypub.SHA256Digest(body)
		inst.mu.Lock()
		inst.received = append(inst.received, delivery{body: body, doc: doc, sigOK: sigOK})
		inst.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	})
	inst.srv = httptest.NewServer(mux)
	t.Cleanup(inst.srv.Close)
	if len(users) == 0 {
		users = []string{"relay"}
	}
	for _, u := range users {
		priv, pub, err := activitypub.GenerateRSAKeypair()
		if err != nil {
			t.Fatal(err)
		}
		k, err := activitypub.NewPrivateKey(inst.actor(u)+"#main-key", priv)
		if err != nil {
			t.Fatal(err)
		}
		inst.keys[u], inst.pems[u] = k, pub
	}
	return inst
}

func (i *instance) actor(name string) string { return i.srv.URL + "/users/" + name }
func (i *instance) domain() string           { return strings.TrimPrefix(i.srv.URL, "http://") }

// post signs body as user and POSTs it to the relay inbox.
func (i *instance) post(h *harness, user string, body []byte) int {
	i.t.Helper()
	return i.postWith(h, user, body, nil)
}

func (i *instance) postWith(h *harness, user string, body []byte, tamper func(*http.Request)) int {
	i.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, h.srv.URL+"/inbox", bytes.NewReader(body))
	req.Header.Set("Content-Type", activitypub.MimeType)
	req.Header.Set("Host", relayDomain)
	req.Host = relayDomain
	if err := activitypub.SignRequest(req, i.keys[user], activitypub.SHA256Digest(body),
		[]string{"(request-target)", "host", "date", "digest"}); err != nil {
		i.t.Fatal(err)
	}
	if tamper != nil {
		tamper(req)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		i.t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func (i *instance) find(pred func(delivery) bool) []delivery {
	i.mu.Lock()
	defer i.mu.Unlock()
	var out []delivery
	for _, d := range i.received {
		if pred(d) {
			out = append(out, d)
		}
	}
	return out
}

func (i *instance) waitFor(what string, pred func(delivery) bool) delivery {
	i.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if got := i.find(pred); len(got) > 0 {
			return got[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	i.t.Fatalf("%s: timed out waiting for %s", i.domain(), what)
	return delivery{}
}

func ofType(typ string) func(delivery) bool {
	return func(d delivery) bool { return d.doc["type"] == typ }
}

func withID(id string) func(delivery) bool {
	return func(d delivery) bool { return d.doc["id"] == id }
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

var seq int

func follow(i *instance, user, object string) (id string, body []byte) {
	seq++
	id = fmt.Sprintf("%s/follows/%d", i.actor(user), seq)
	return id, mustJSON(map[string]any{
		"@context": activitypub.ContextURL, "id": id, "type": "Follow",
		"actor": i.actor(user), "object": object,
	})
}

func create(i *instance, user string, public bool) (id, noteID string, body []byte) {
	seq++
	noteID = fmt.Sprintf("%s/notes/%d", i.actor(user), seq)
	id = noteID + "/activity"
	to := []string{i.actor(user) + "/followers"}
	if public {
		to = append(to, activitypub.PublicCollection)
	}
	return id, noteID, mustJSON(map[string]any{
		"@context": activitypub.ContextURL, "id": id, "type": "Create",
		"actor": i.actor(user), "to": to,
		"object": map[string]any{"id": noteID, "type": "Note", "content": "hello", "attributedTo": i.actor(user), "to": to},
	})
}

// subscribe performs a Mastodon-style Follow and waits for the Accept.
func subscribe(t *testing.T, h *harness, i *instance) {
	t.Helper()
	id, body := follow(i, "relay", activitypub.PublicCollection)
	if code := i.post(h, "relay", body); code != http.StatusAccepted {
		t.Fatalf("follow: status %d", code)
	}
	acc := i.waitFor("Accept", ofType("Accept"))
	if !acc.sigOK {
		t.Error("Accept was not signed by the relay key")
	}
	obj, _ := acc.doc["object"].(map[string]any)
	if obj["id"] != id {
		t.Errorf("Accept object id = %v, want %s", obj["id"], id)
	}
}

func TestMastodonRelayFlow(t *testing.T) {
	h := newHarness(t, nil)
	a := newInstance(t, h.relay.Key().PublicKeyPEM, "relay")
	b := newInstance(t, h.relay.Key().PublicKeyPEM, "relay")
	subscribe(t, h, a)
	subscribe(t, h, b)

	subs, _ := h.store.ListSubscribers(context.Background(), store.StatusAccepted)
	if len(subs) != 2 {
		t.Fatalf("want 2 accepted subscribers, got %d", len(subs))
	}

	// 公開投稿は送信元以外に原文のまま届く。
	id, _, body := create(a, "relay", true)
	if code := a.post(h, "relay", body); code != http.StatusAccepted {
		t.Fatalf("create: status %d", code)
	}
	got := b.waitFor("relayed Create", withID(id))
	if !bytes.Equal(got.body, body) {
		t.Errorf("relayed body differs from original\n got: %s\nwant: %s", got.body, body)
	}
	if !got.sigOK {
		t.Error("relayed Create was not signed by the relay")
	}

	// 同じアクティビティの再送は 1 回しか配られない。非公開投稿は配られない。
	if code := a.post(h, "relay", body); code != http.StatusAccepted {
		t.Fatalf("duplicate create: status %d", code)
	}
	privID, _, privBody := create(a, "relay", false)
	a.post(h, "relay", privBody)
	// 後続の公開投稿が届くまで待ってから、重複・非公開が届いていないことを確認する。
	id2, _, body2 := create(a, "relay", true)
	a.post(h, "relay", body2)
	b.waitFor("second Create", withID(id2))
	time.Sleep(300 * time.Millisecond)
	if n := len(b.find(withID(id))); n != 1 {
		t.Errorf("duplicate Create delivered %d times, want 1", n)
	}
	if n := len(b.find(withID(privID))); n != 0 {
		t.Errorf("non-public Create was relayed")
	}
	if n := len(a.find(withID(id))); n != 0 {
		t.Errorf("Create was echoed back to its origin")
	}

	// Follow 以外の取り消し (object が ID だけ) では購読は解除されない。
	unrelated := mustJSON(map[string]any{
		"@context": activitypub.ContextURL, "id": b.actor("relay") + "/undo/like", "type": "Undo",
		"actor": b.actor("relay"), "object": b.actor("relay") + "/likes/1",
	})
	if code := b.post(h, "relay", unrelated); code != http.StatusAccepted {
		t.Fatalf("unrelated undo: status %d", code)
	}
	idProbe, _, probe := create(a, "relay", true)
	a.post(h, "relay", probe)
	b.waitFor("Create after unrelated Undo", withID(idProbe))
	if _, err := h.store.GetSubscriber(context.Background(), b.domain()); err != nil {
		t.Fatalf("unrelated Undo removed the subscription: %v", err)
	}

	// Undo すると以後は配られない。
	followID := subs[0].FollowID
	if subs[0].Domain != b.domain() {
		followID = subs[1].FollowID
	}
	undo := mustJSON(map[string]any{
		"@context": activitypub.ContextURL, "id": b.actor("relay") + "/undo/1", "type": "Undo",
		"actor":  b.actor("relay"),
		"object": map[string]any{"id": followID, "type": "Follow", "actor": b.actor("relay"), "object": activitypub.PublicCollection},
	})
	if code := b.post(h, "relay", undo); code != http.StatusAccepted {
		t.Fatalf("undo: status %d", code)
	}
	waitUntil(t, "unsubscribe", func() bool {
		_, err := h.store.GetSubscriber(context.Background(), b.domain())
		return err == store.ErrNotFound
	})
	id3, _, body3 := create(a, "relay", true)
	// 購読解除済みのドメインからの投稿は inbox で拒否される。
	if code := b.post(h, "relay", mustJSON(map[string]any{"type": "Create", "actor": b.actor("relay"), "id": "x"})); code != http.StatusForbidden {
		t.Errorf("post from unsubscribed domain: status %d, want 403", code)
	}
	a.post(h, "relay", body3)
	time.Sleep(500 * time.Millisecond)
	if n := len(b.find(withID(id3))); n != 0 {
		t.Errorf("Create delivered after Undo")
	}
}

func TestInboxRejectsBadRequests(t *testing.T) {
	h := newHarness(t, nil)
	a := newInstance(t, h.relay.Key().PublicKeyPEM, "relay", "other")
	b := newInstance(t, h.relay.Key().PublicKeyPEM, "relay")
	subscribe(t, h, a)
	subscribe(t, h, b)
	_, _, body := create(a, "relay", true)

	// 未署名
	resp, err := http.Post(h.srv.URL+"/inbox", activitypub.MimeType, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("unsigned: status %d, want 401", resp.StatusCode)
	}

	// 署名後に本文を差し替え (Digest 不一致)
	code := a.postWith(h, "relay", body, func(req *http.Request) {
		forged := bytes.Replace(body, []byte("hello"), []byte("HACKD"), 1)
		req.Body = io.NopCloser(bytes.NewReader(forged))
		req.ContentLength = int64(len(forged))
	})
	if code != http.StatusUnauthorized {
		t.Errorf("tampered body: status %d, want 401", code)
	}

	// 他ホストのアクターを名乗る (署名者と actor のホストが違う)
	_, _, bodyAsB := create(b, "relay", true)
	if code := a.post(h, "relay", bodyAsB); code != http.StatusUnauthorized {
		t.Errorf("cross-host impersonation: status %d, want 401", code)
	}

	// 非購読者の Create
	c := newInstance(t, h.relay.Key().PublicKeyPEM, "relay")
	_, _, bodyC := create(c, "relay", true)
	if code := c.post(h, "relay", bodyC); code != http.StatusForbidden {
		t.Errorf("non-subscriber create: status %d, want 403", code)
	}

	// 同一ホストの別アクターの鍵で署名 (inbox は通るが、ワーカーで鍵所有者不一致として破棄)
	forgedID, _, forged := create(a, "relay", true)
	if code := a.post(h, "other", forged); code != http.StatusAccepted {
		t.Fatalf("same-host other key: status %d, want 202 (checked asynchronously)", code)
	}
	// 署名の正しい後続投稿が届いた後で、偽装分が届いていないことを確認する。
	// keyId は正規アクターの鍵を名乗るが、実際は別の鍵で署名したもの。
	// Host / Date / Digest は正しいので inbox は通り、暗号検証でのみ弾ける。
	badSigID, _, badSig := create(a, "relay", true)
	code = a.postWith(h, "other", badSig, func(req *http.Request) {
		req.Header.Set("Signature", strings.Replace(req.Header.Get("Signature"),
			a.actor("other")+"#main-key", a.actor("relay")+"#main-key", 1))
	})
	if code != http.StatusAccepted {
		t.Fatalf("mismatched key: status %d, want 202 (checked asynchronously)", code)
	}

	// 署名の正しい後続投稿が届いた後で、偽装分が届いていないことを確認する。
	okID, _, okBody := create(a, "relay", true)
	a.post(h, "relay", okBody)
	b.waitFor("legit Create", withID(okID))
	time.Sleep(300 * time.Millisecond)
	if n := len(b.find(withID(forgedID))); n != 0 {
		t.Error("activity signed by a non-owner key was relayed")
	}
	if n := len(b.find(withID(badSigID))); n != 0 {
		t.Error("activity with an invalid signature was relayed")
	}
}

// TestFollowRecheckedInWorker covers a domain blocked after its Follow was
// admitted but before the worker processed it.
func TestFollowRecheckedInWorker(t *testing.T) {
	h := newHarness(t, nil)
	c := newInstance(t, h.relay.Key().PublicKeyPEM, "relay")
	ctx := context.Background()

	opts, _ := redis.ParseURL(h.cfg.RedisURL)
	mc, err := mkq.NewClient(ctx, mkq.Config{Redis: redis.UniversalOptions{Addrs: []string{opts.Addr}, DB: opts.DB}})
	if err != nil {
		t.Fatal(err)
	}
	defer mc.Close()
	inboxQ := mkq.Define[relay.InboxJob](mc, relay.QueueInbox)
	if err := inboxQ.Pause(ctx); err != nil {
		t.Fatal(err)
	}

	_, body := follow(c, "relay", activitypub.PublicCollection)
	if code := c.post(h, "relay", body); code != http.StatusAccepted {
		t.Fatalf("follow: status %d", code)
	}
	if _, err := h.relay.BlockDomain(ctx, c.domain(), "raced"); err != nil {
		t.Fatal(err)
	}
	if err := inboxQ.Resume(ctx); err != nil {
		t.Fatal(err)
	}

	c.waitFor("Reject from worker", ofType("Reject"))
	if n := len(c.find(ofType("Accept"))); n != 0 {
		t.Error("blocked domain received Accept")
	}
	if _, err := h.store.GetSubscriber(ctx, c.domain()); err != store.ErrNotFound {
		t.Errorf("blocked domain was recorded as subscriber: %v", err)
	}
}

func TestLitePubFlow(t *testing.T) {
	h := newHarness(t, nil)
	a := newInstance(t, h.relay.Key().PublicKeyPEM, "relay")
	p := newInstance(t, h.relay.Key().PublicKeyPEM, "relay")
	subscribe(t, h, a)

	_, body := follow(p, "relay", h.cfg.ActorURL())
	if code := p.post(h, "relay", body); code != http.StatusAccepted {
		t.Fatalf("litepub follow: status %d", code)
	}
	p.waitFor("Accept", ofType("Accept"))
	back := p.waitFor("follow-back", ofType("Follow"))
	if back.doc["object"] != p.actor("relay") || back.doc["actor"] != h.cfg.ActorURL() {
		t.Errorf("unexpected follow-back: %v", back.doc)
	}
	sub, err := h.store.GetSubscriber(context.Background(), p.domain())
	if err != nil || sub.Kind != store.KindLitePub {
		t.Fatalf("want litepub subscriber, got %+v %v", sub, err)
	}

	_, noteID, cbody := create(a, "relay", true)
	a.post(h, "relay", cbody)
	ann := p.waitFor("Announce", ofType("Announce"))
	if ann.doc["object"] != noteID || ann.doc["actor"] != h.cfg.ActorURL() {
		t.Errorf("unexpected Announce: %v", ann.doc)
	}
	if !ann.sigOK {
		t.Error("Announce not signed by relay")
	}
}

func TestManualApprovalAndBlock(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.ApprovalMode = config.ApprovalManual })
	a := newInstance(t, h.relay.Key().PublicKeyPEM, "relay")
	b := newInstance(t, h.relay.Key().PublicKeyPEM, "relay")
	ctx := context.Background()

	for _, i := range []*instance{a, b} {
		_, body := follow(i, "relay", activitypub.PublicCollection)
		if code := i.post(h, "relay", body); code != http.StatusAccepted {
			t.Fatalf("follow: status %d", code)
		}
	}
	waitUntil(t, "pending subscriptions", func() bool {
		subs, _ := h.store.ListSubscribers(ctx, store.StatusPending)
		return len(subs) == 2
	})
	time.Sleep(300 * time.Millisecond)
	if len(a.find(ofType("Accept"))) != 0 {
		t.Fatal("Accept sent before approval in manual mode")
	}
	// 保留中のドメインからの Create は受け付けない。
	_, _, early := create(a, "relay", true)
	if code := a.post(h, "relay", early); code != http.StatusForbidden {
		t.Errorf("create while pending: status %d, want 403", code)
	}

	for _, i := range []*instance{a, b} {
		if _, err := h.relay.AcceptSubscriber(ctx, i.domain()); err != nil {
			t.Fatal(err)
		}
		i.waitFor("Accept after approval", ofType("Accept"))
	}

	removed, err := h.relay.BlockDomain(ctx, b.domain(), "test")
	if err != nil {
		t.Fatal(err)
	}
	if len(removed) != 1 || removed[0] != b.domain() {
		t.Errorf("block removed %v, want [%s]", removed, b.domain())
	}
	b.waitFor("Reject on block", ofType("Reject"))

	// ブロック後はファンアウトの対象外になり、Follow し直しても Reject される。
	id, _, body := create(a, "relay", true)
	a.post(h, "relay", body)
	_, fbody := follow(b, "relay", activitypub.PublicCollection)
	if code := b.post(h, "relay", fbody); code != http.StatusForbidden {
		t.Errorf("follow from blocked domain: status %d, want 403", code)
	}
	time.Sleep(500 * time.Millisecond)
	if n := len(b.find(withID(id))); n != 0 {
		t.Error("Create delivered to blocked domain")
	}
}

func TestActorAndDiscoveryEndpoints(t *testing.T) {
	h := newHarness(t, nil)
	get := func(path string) (int, map[string]any) {
		resp, err := http.Get(h.srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var doc map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&doc)
		return resp.StatusCode, doc
	}
	code, actor := get("/actor")
	if code != 200 || actor["id"] != h.cfg.ActorURL() || actor["inbox"] != h.cfg.InboxURL() {
		t.Errorf("actor: %d %v", code, actor)
	}
	pk, _ := actor["publicKey"].(map[string]any)
	if pk["publicKeyPem"] != h.relay.Key().PublicKeyPEM {
		t.Error("actor publicKeyPem does not match the signing key")
	}
	if code, wf := get("/.well-known/webfinger?resource=acct:relay@" + relayDomain); code != 200 || wf["subject"] != "acct:relay@"+relayDomain {
		t.Errorf("webfinger: %d %v", code, wf)
	}
	if code, _ := get("/.well-known/webfinger?resource=acct:someone@" + relayDomain); code != 404 {
		t.Errorf("webfinger unknown: %d, want 404", code)
	}
	if code, ni := get("/nodeinfo/2.1"); code != 200 || ni["version"] != "2.1" {
		t.Errorf("nodeinfo: %d %v", code, ni)
	}
	resp, err := http.Get(h.srv.URL + "/healthz")
	if err != nil || resp.StatusCode != 200 {
		t.Errorf("healthz: %v %v", resp, err)
	}
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
