package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/elythia-network/mkq"
	"github.com/redis/go-redis/v9"

	"github.com/elythia-network/mkq-relay/internal/deliveryhealth"
	"github.com/elythia-network/mkq-relay/internal/store"
)

// retryAfterError carries a server-provided Retry-After.
type retryAfterError struct {
	status int
	after  time.Duration
}

func (e *retryAfterError) Error() string {
	return fmt.Sprintf("rate limited (%d), retry after %s", e.status, e.after)
}

// retryAfterOverride honours Retry-After on 429, capped to one hour;
// otherwise the configured exponential backoff applies.
func retryAfterOverride(bc mkq.BackoffContext) (time.Duration, bool) {
	var ra *retryAfterError
	if errors.As(bc.Err, &ra) && ra.after > 0 {
		return min(ra.after, time.Hour), true
	}
	return 0, false
}

// handleDeliver sends one stored body to one inbox.
func (r *Relay) handleDeliver(ctx context.Context, job *mkq.Job[DeliverJob]) (any, error) {
	j := job.Data
	host, err := store.DomainOf(j.Inbox)
	if err != nil {
		return nil, unrecoverable("inbox url: %v", err)
	}
	// 配送待ちの間にブロック / 購読解除されたホストへは送らない。
	// ただし Accept / Reject / Follow は購読手続きそのものなので対象外。
	if !isHandshake(j.Kind) {
		// 購読時に inbox が actor と同一ホストであることを強制しているので、ホストで判定できる。
		if !r.Snapshot().IsAcceptedSubscriber(host) {
			r.metrics.deliveries.WithLabelValues("skipped_unsubscribed").Inc()
			return nil, nil
		}
	}
	age := time.Since(job.Timestamp)

	b, err := r.loadBody(ctx, j.BodyKey)
	if errors.Is(err, redis.Nil) {
		r.metrics.deliveries.WithLabelValues("expired").Inc()
		return nil, unrecoverable("body %s expired", j.BodyKey)
	}
	if err != nil {
		return nil, err
	}

	var probeToken string
	var hasState bool
	if r.breaker != nil {
		res := r.breaker.Check(ctx, host, job.ID)
		if res.Decision == deliveryhealth.BreakerDelay {
			return nil, r.hold(age, res.Delay, fmt.Errorf("%s held back by breaker", host))
		}
		probeToken = res.ProbeToken
		hasState = res.HasState || res.Decision == deliveryhealth.BreakerProbe
	}

	if err := r.checkRemoteURL(j.Inbox); err != nil {
		return nil, unrecoverable("inbox url: %v", err)
	}
	resp, err := r.client.PostSignedDigest(j.Inbox, b.body, b.digest, r.key.Signing)
	if err != nil {
		r.metrics.deliveries.WithLabelValues("transport_error").Inc()
		return nil, r.recordFailure(ctx, host, probeToken, age, fmt.Errorf("post: %w", err))
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()

	switch code := resp.StatusCode; {
	case code >= 200 && code < 300:
		r.metrics.deliveries.WithLabelValues("success").Inc()
		if hasState {
			r.breaker.RecordSuccess(ctx, host)
		}
		return nil, nil
	case code == http.StatusTooManyRequests:
		r.metrics.deliveries.WithLabelValues("rate_limited").Inc()
		after := parseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
		if r.breaker != nil {
			r.breaker.Throttle(ctx, host, after)
			if hasState {
				r.breaker.RecordSuccess(ctx, host)
			}
		}
		return nil, &retryAfterError{status: code, after: after}
	case code == http.StatusRequestTimeout:
		r.metrics.deliveries.WithLabelValues("client_error_retry").Inc()
		return nil, fmt.Errorf("status %d", code)
	case code >= 400 && code < 500:
		// 4xx は送ったものが受け入れられない。再送しても変わらない。
		r.metrics.deliveries.WithLabelValues("client_error").Inc()
		if hasState {
			r.breaker.RecordSuccess(ctx, host)
		}
		return nil, unrecoverable("status %d from %s", code, j.Inbox)
	default:
		r.metrics.deliveries.WithLabelValues("server_error").Inc()
		return nil, r.recordFailure(ctx, host, probeToken, age, fmt.Errorf("status %d", code))
	}
}

// recordFailure counts a transport / 5xx failure on the breaker; when the
// breaker opens, the job is held without consuming an attempt.
func (r *Relay) recordFailure(ctx context.Context, host, probeToken string, age time.Duration, cause error) error {
	if r.breaker == nil {
		return cause
	}
	open, untilProbe := r.breaker.RecordFailure(ctx, host, probeToken)
	if open {
		return r.hold(age, r.breaker.HoldFor(untilProbe), cause)
	}
	return cause
}

// hold puts the job back without spending an attempt, unless it is already
// older than the body TTL, in which case it is dropped.
func (r *Relay) hold(age, d time.Duration, cause error) error {
	if age+d >= bodyTTL {
		r.metrics.deliveries.WithLabelValues("dropped_stale").Inc()
		return fmt.Errorf("%w (dropped: too old to hold): %w", cause, mkq.ErrUnrecoverable)
	}
	r.metrics.deliveries.WithLabelValues("held").Inc()
	return fmt.Errorf("%w: %w", cause, mkq.Delay(d))
}

func isHandshake(kind string) bool {
	return kind == "Accept" || kind == "Reject" || kind == "Follow"
}

// parseRetryAfter reads delta-seconds or an HTTP date; it falls back to
// the breaker's default when absent or unusable.
func parseRetryAfter(v string, now time.Time) time.Duration {
	if v == "" {
		return deliveryhealth.ThrottleDefault
	}
	if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil && t.After(now) {
		return t.Sub(now)
	}
	return deliveryhealth.ThrottleDefault
}
