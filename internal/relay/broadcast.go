package relay

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"time"

	"github.com/elythia-network/mkq"
	"golang.org/x/sync/errgroup"

	"github.com/elythia-network/mkq-relay/internal/store"
)

const (
	// broadcastDedupTTL: 同じアクティビティが複数経路 (再送・LitePub 経由) で
	// 届いても 1 回だけ配る。
	broadcastDedupTTL = 6 * time.Hour
	// fanoutParallelism bounds concurrent Queue.Add calls per broadcast.
	fanoutParallelism = 64
)

// enqueueBroadcast stores the verified body and schedules the fan-out.
func (r *Relay) enqueueBroadcast(ctx context.Context, log *slog.Logger, act *activity, body []byte) error {
	typ := act.typ()
	if (typ == "Create" || typ == "Announce") && !act.isPublic() {
		log.Debug("skipping non-public activity")
		return nil
	}
	origin, err := store.DomainOf(act.actorID())
	if err != nil {
		return unrecoverable("origin: %v", err)
	}
	bodyKey, err := r.storeBody(ctx, body)
	if err != nil {
		return err
	}
	dedup := act.ID
	if dedup == "" {
		dedup = bodyKey
	}
	sum := sha256.Sum256([]byte(dedup))
	_, err = r.broadcast.Add(ctx, BroadcastJob{
		ActivityID: act.ID,
		Type:       typ,
		Origin:     origin,
		ObjectID:   act.objectID(),
		BodyKey:    bodyKey,
	},
		mkq.WithJobName(typ),
		mkq.WithUnique("bc-"+hex.EncodeToString(sum[:16]), broadcastDedupTTL),
		mkq.WithAttempts(5),
		mkq.WithBackoff(mkq.ExponentialBackoff(5*time.Second)),
		mkq.WithKeepCompleted(0),
		mkq.WithKeepFailed(1000),
	)
	if err != nil && err != mkq.ErrDuplicateJob {
		return err
	}
	return nil
}

// handleBroadcast enqueues one delivery per subscriber.
func (r *Relay) handleBroadcast(ctx context.Context, job *mkq.Job[BroadcastJob]) (any, error) {
	j := job.Data
	subs := r.Snapshot().Accepted()

	// LitePub 購読者には、Create / Announce をリレー自身の Announce に包み直して送る。
	var announceKey string
	if (j.Type == "Create" || j.Type == "Announce") && j.ObjectID != "" && hasKind(subs, store.KindLitePub) {
		// Announce の id を元本文のキーから決定的に作る。乱数にすると broadcast の
		// 再試行で本文が変わり、配送ジョブ ID も変わって二重配送になる。
		sum := sha256.Sum256([]byte("announce\x00" + j.BodyKey))
		announceID := "https://" + r.cfg.Domain + "/activities/" + hex.EncodeToString(sum[:16])
		body, err := r.buildAnnounce(announceID, j.ObjectID)
		if err != nil {
			return nil, err
		}
		key, err := r.storeBody(ctx, body)
		if err != nil {
			return nil, err
		}
		announceKey = key
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(fanoutParallelism)
	queued := 0
	for _, sub := range subs {
		if sub.Domain == j.Origin {
			continue
		}
		key := j.BodyKey
		if sub.Kind == store.KindLitePub && announceKey != "" {
			key = announceKey
		}
		queued++
		g.Go(func() error {
			return r.addDeliver(gctx, DeliverJob{Inbox: sub.InboxURL, BodyKey: key, Kind: j.Type})
		})
	}
	if err := g.Wait(); err != nil {
		return nil, fmt.Errorf("fan-out: %w", err)
	}
	r.metrics.relayed.WithLabelValues(j.Type).Inc()
	return map[string]int{"queued": queued}, nil
}

func hasKind(subs []store.Subscriber, k store.Kind) bool {
	for _, s := range subs {
		if s.Kind == k {
			return true
		}
	}
	return false
}
