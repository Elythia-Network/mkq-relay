// Package relay implements the ActivityPub relay: inbox admission, signature
// verification, subscription handling, fan-out and delivery on top of mkq.
package relay

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/elythia-network/mkq"
	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/elythia-network/mkq-relay/internal/activitypub"
	"github.com/elythia-network/mkq-relay/internal/config"
	"github.com/elythia-network/mkq-relay/internal/deliveryhealth"
	"github.com/elythia-network/mkq-relay/internal/store"
)

const (
	// eventsChannel notifies every process that SQLite state changed.
	eventsChannel = "relay:events"
	bodyKeyPrefix = "relay:body:"
	// bodyTTL bounds how long a relayed body can be delivered. 配送ジョブも
	// この期間を超えたら保留せず破棄する (古い投稿を今さら流しても意味がない)。
	bodyTTL = 24 * time.Hour
	// snapshotRefresh is the fallback reload interval when a Pub/Sub
	// notification is missed.
	snapshotRefresh = 30 * time.Second
	// bodyCacheMaxBytes: これより大きい本文はプロセス内キャッシュに載せない。
	bodyCacheMaxBytes = 64 << 10
)

// UserAgent is sent with every outgoing request.
var UserAgent = "mkq-relay/" + Version

// Version is the relay version, overridable at link time.
var Version = "0.1.0"

// Relay wires the queues, state and HTTP clients together.
type Relay struct {
	cfg   *config.Config
	store *store.Store
	snap  atomic.Pointer[store.Snapshot]
	log   *slog.Logger

	rdb       redis.UniversalClient
	mq        *mkq.Client
	inbox     *mkq.Queue[InboxJob]
	broadcast *mkq.Queue[BroadcastJob]
	deliver   *mkq.Queue[DeliverJob]
	workers   []*mkq.Worker

	key *ActorKey
	// fetcher と sender は Transport (接続プール) を共有し、用途の印だけが違う。
	fetcher   *activitypub.Client
	sender    *activitypub.Client
	verifier  *activitypub.PublicKeyCache
	keys      *expirable.LRU[string, resolvedKey]
	bodies    *expirable.LRU[string, storedBody]
	breaker   *deliveryhealth.Breaker
	metrics   *metrics
	stopWatch context.CancelFunc
	watchDone chan struct{}
}

type storedBody struct {
	body   []byte
	digest string
}

// Options carries dependencies that tests may want to override.
type Options struct {
	// Metrics overrides the Prometheus registerer. Nil uses the default.
	Metrics MetricsRegisterer
	// MkqConfig is merged into the mkq client config (Logger / Metrics / Tracer).
	MkqConfig mkq.Config
}

// New builds a Relay. It does not start workers; call Start for that.
func New(ctx context.Context, cfg *config.Config, st *store.Store, key *ActorKey, log *slog.Logger, opts Options) (*Relay, error) {
	ropts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		return nil, fmt.Errorf("relay: RELAY_REDIS_URL: %w", err)
	}
	// BZPopMin がワーカー枠ごとに接続を握るので、合計並列度 + 余裕を確保する。
	poolSize := cfg.InboxConcurrency + cfg.BroadcastConcurrency + cfg.DeliverConcurrency + 32

	mqCfg := opts.MkqConfig
	mqCfg.Redis = redis.UniversalOptions{
		Addrs:     []string{ropts.Addr},
		DB:        ropts.DB,
		Username:  ropts.Username,
		Password:  ropts.Password,
		TLSConfig: ropts.TLSConfig,
		PoolSize:  poolSize,
	}
	mq, err := mkq.NewClient(ctx, mqCfg)
	if err != nil {
		return nil, fmt.Errorf("relay: connect redis: %w", err)
	}
	rdb := redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs:     []string{ropts.Addr},
		DB:        ropts.DB,
		Username:  ropts.Username,
		Password:  ropts.Password,
		TLSConfig: ropts.TLSConfig,
		PoolSize:  64,
	})

	out, err := newOutbound(cfg, rdb)
	if err != nil {
		_ = mq.Close()
		_ = rdb.Close()
		return nil, fmt.Errorf("relay: %w", err)
	}
	ua := UserAgent + " (+https://" + cfg.Domain + "/)"
	reg := opts.Metrics
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}
	if err := reg.Register(newOutboundCollector(out)); err != nil {
		log.Warn("register outbound metrics", "err", err)
	}

	r := &Relay{
		cfg:       cfg,
		store:     st,
		log:       log,
		rdb:       rdb,
		mq:        mq,
		inbox:     mkq.Define[InboxJob](mq, QueueInbox),
		broadcast: mkq.Define[BroadcastJob](mq, QueueBroadcast),
		deliver:   mkq.Define[DeliverJob](mq, QueueDeliver),
		key:       key,
		fetcher:   activitypub.NewClient(&http.Client{Transport: out.fetch, Timeout: cfg.DeliverTimeout}, ua),
		sender:    activitypub.NewClient(&http.Client{Transport: out.deliver, Timeout: cfg.DeliverTimeout}, ua),
		verifier:  activitypub.NewPublicKeyCache(10000),
		keys:      expirable.NewLRU[string, resolvedKey](10000, nil, time.Hour),
		bodies:    expirable.NewLRU[string, storedBody](1024, nil, 10*time.Minute),
		breaker:   deliveryhealth.NewBreaker(rdb),
		metrics:   newMetrics(opts.Metrics),
	}
	if err := r.Reload(ctx); err != nil {
		_ = r.Close()
		return nil, err
	}
	return r, nil
}

// Config returns the relay configuration.
func (r *Relay) Config() *config.Config { return r.cfg }

// Key returns the relay actor key.
func (r *Relay) Key() *ActorKey { return r.key }

// Snapshot returns the current state snapshot.
func (r *Relay) Snapshot() *store.Snapshot { return r.snap.Load() }

// Reload rebuilds the snapshot from SQLite.
func (r *Relay) Reload(ctx context.Context) error {
	snap, err := r.store.LoadSnapshot(ctx, r.cfg.AllowlistMode)
	if err != nil {
		return fmt.Errorf("relay: load state: %w", err)
	}
	r.snap.Store(snap)
	r.metrics.subscribers.Set(float64(len(snap.Accepted())))
	return nil
}

// stateChanged reloads locally and tells other processes to reload.
func (r *Relay) stateChanged(ctx context.Context) {
	if err := r.Reload(ctx); err != nil {
		r.log.Error("reload state", "err", err)
	}
	if err := r.rdb.Publish(ctx, eventsChannel, "reload").Err(); err != nil {
		// 通知に失敗しても他プロセスは定期再読込で追いつく。
		r.log.Warn("publish state change", "err", err)
	}
}

// NotifyStateChanged is used by admin commands after editing the database.
func (r *Relay) NotifyStateChanged(ctx context.Context) { r.stateChanged(ctx) }

// watchState reloads on Pub/Sub notifications and periodically.
func (r *Relay) watchState(ctx context.Context) {
	defer close(r.watchDone)
	sub := r.rdb.Subscribe(ctx, eventsChannel)
	defer sub.Close()
	ch := sub.Channel()
	ticker := time.NewTicker(snapshotRefresh)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ch:
		case <-ticker.C:
		}
		if err := r.Reload(ctx); err != nil && ctx.Err() == nil {
			r.log.Error("reload state", "err", err)
		}
	}
}

// Start launches the state watcher and, when withWorkers is true, the queue
// workers.
func (r *Relay) Start(ctx context.Context, withWorkers bool) error {
	wctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r.stopWatch = cancel
	r.watchDone = make(chan struct{})
	go r.watchState(wctx)
	if !withWorkers {
		return nil
	}

	inboxW, err := mkq.Process(r.inbox, r.handleInbox,
		mkq.WithConcurrency(r.cfg.InboxConcurrency),
		mkq.WithLockDuration(2*time.Minute))
	if err != nil {
		return err
	}
	r.workers = append(r.workers, inboxW)

	bcW, err := mkq.Process(r.broadcast, r.handleBroadcast,
		mkq.WithConcurrency(r.cfg.BroadcastConcurrency),
		mkq.WithLockDuration(2*time.Minute))
	if err != nil {
		return err
	}
	r.workers = append(r.workers, bcW)

	dW, err := mkq.Process(r.deliver, r.handleDeliver,
		mkq.WithConcurrency(r.cfg.DeliverConcurrency),
		mkq.WithLockDuration(r.cfg.DeliverTimeout*4),
		mkq.WithRetryDelayOverride(retryAfterOverride))
	if err != nil {
		return err
	}
	r.workers = append(r.workers, dW)
	return nil
}

// Stop drains workers (finishing in-flight jobs) within ctx, then stops the
// state watcher.
func (r *Relay) Stop(ctx context.Context) error {
	var errs []error
	for _, w := range r.workers {
		if err := w.Drain(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	r.workers = nil
	if r.stopWatch != nil {
		r.stopWatch()
		<-r.watchDone
	}
	return errors.Join(errs...)
}

// Close releases Redis connections.
func (r *Relay) Close() error {
	return errors.Join(r.mq.Close(), r.rdb.Close())
}

// Ping checks Redis connectivity (health endpoint).
func (r *Relay) Ping(ctx context.Context) error { return r.rdb.Ping(ctx).Err() }

// storeBody saves body once and returns its key. Identical bodies share one key.
func (r *Relay) storeBody(ctx context.Context, body []byte) (string, error) {
	sum := sha256.Sum256(body)
	key := bodyKeyPrefix + hex.EncodeToString(sum[:])
	// SET (NX でなく上書き) で TTL を延長する。同じ本文が後から再送されたとき、
	// 先の TTL 切れで後続の配送が本文を失わないように。
	if err := r.rdb.Set(ctx, key, body, bodyTTL).Err(); err != nil {
		return "", fmt.Errorf("store body: %w", err)
	}
	return key, nil
}

// loadBody returns a stored body, using the in-process cache first.
func (r *Relay) loadBody(ctx context.Context, key string) (storedBody, error) {
	if b, ok := r.bodies.Get(key); ok {
		return b, nil
	}
	raw, err := r.rdb.Get(ctx, key).Bytes()
	if err != nil {
		return storedBody{}, err
	}
	b := storedBody{body: raw, digest: activitypub.SHA256Digest(raw)}
	if len(raw) <= bodyCacheMaxBytes {
		r.bodies.Add(key, b)
	}
	return b, nil
}

// enqueueDelivery stores body and queues one delivery to inbox.
func (r *Relay) enqueueDelivery(ctx context.Context, inbox string, body []byte, kind string) error {
	key, err := r.storeBody(ctx, body)
	if err != nil {
		return err
	}
	return r.addDeliver(ctx, DeliverJob{Inbox: inbox, BodyKey: key, Kind: kind})
}

func (r *Relay) addDeliver(ctx context.Context, job DeliverJob) error {
	// 同じ本文を同じ inbox へ二重に積まない (broadcast の再試行で重複しうる)。
	// BullMQ 互換のため ID に ':' は使わない。
	sum := sha256.Sum256([]byte(job.BodyKey + "\x00" + job.Inbox))
	_, err := r.deliver.Add(ctx, job,
		mkq.WithJobID("d-"+hex.EncodeToString(sum[:16])),
		mkq.WithJobName(job.Kind),
		mkq.WithAttempts(r.cfg.DeliverAttempts),
		mkq.WithBackoff(mkq.ExponentialBackoffWithJitter(30*time.Second, 0.2)),
		mkq.WithKeepCompleted(0),
		mkq.WithKeepFailedAge(24*time.Hour),
	)
	if errors.Is(err, mkq.ErrDuplicateJob) {
		return nil
	}
	return err
}
