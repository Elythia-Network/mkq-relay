package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/elythia-network/mkq"

	"github.com/elythia-network/mkq-relay/internal/activitypub"
	"github.com/elythia-network/mkq-relay/internal/config"
	"github.com/elythia-network/mkq-relay/internal/store"
)

// relayable lists the activity types fanned out to subscribers.
var relayable = map[string]bool{
	"Create":   true,
	"Announce": true,
	"Update":   true,
	"Delete":   true,
	"Move":     true,
}

// subscriptionTypes are accepted from non-subscribers.
var subscriptionTypes = map[string]bool{
	"Follow": true,
	"Undo":   true,
	"Accept": true,
	"Reject": true,
}

// InboxError is an admission failure with the HTTP status to answer.
type InboxError struct {
	Status int
	Reason string
}

func (e *InboxError) Error() string { return e.Reason }

func reject(status int, format string, args ...any) *InboxError {
	return &InboxError{Status: status, Reason: fmt.Sprintf(format, args...)}
}

// ServeInbox answers POST /inbox. Only cheap, local checks run here; the
// signature itself is verified by the inbox worker.
func (r *Relay) ServeInbox(w http.ResponseWriter, req *http.Request) {
	status := http.StatusAccepted
	if err := r.admitInbox(req); err != nil {
		var ie *InboxError
		if errors.As(err, &ie) {
			status = ie.Status
			r.log.Debug("inbox rejected", "status", ie.Status, "reason", ie.Reason, "remote", req.RemoteAddr)
		} else {
			status = http.StatusInternalServerError
			r.log.Error("inbox enqueue failed", "err", err)
		}
	}
	r.metrics.inbox.WithLabelValues(http.StatusText(status)).Inc()
	w.WriteHeader(status)
}

func (r *Relay) admitInbox(req *http.Request) error {
	body, err := io.ReadAll(http.MaxBytesReader(nil, req.Body, r.cfg.MaxBodyBytes))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return reject(http.StatusRequestEntityTooLarge, "body too large")
		}
		return reject(http.StatusBadRequest, "read body: %v", err)
	}

	sigHeader := req.Header.Get("Signature")
	if sigHeader == "" {
		return reject(http.StatusUnauthorized, "missing signature")
	}
	parsed, err := activitypub.ParseSignatureHeader(sigHeader)
	if err != nil {
		return reject(http.StatusUnauthorized, "bad signature header: %v", err)
	}
	// Host 結合・Date の鮮度・Digest 照合はここで済ませる。キューに積んだ後に
	// Date を見ると、滞留しただけの正規リクエストが期限切れで落ちるため。
	if err := activitypub.VerifyInboxAdmission(parsed, req.Host, r.cfg.Domain,
		activitypub.InboxDateHeader(req.Header, parsed.Headers), req.Header.Get("Digest"), body); err != nil {
		return reject(http.StatusUnauthorized, "admission: %v", err)
	}

	act, err := parseActivity(body)
	if err != nil {
		return reject(http.StatusBadRequest, "invalid json")
	}
	typ := act.typ()
	actor := act.actorID()
	if actor == "" || typ == "" {
		return reject(http.StatusBadRequest, "missing actor or type")
	}
	actorDomain, err := store.DomainOf(actor)
	if err != nil {
		return reject(http.StatusBadRequest, "bad actor: %v", err)
	}
	if err := r.checkRemoteURL(actor); err != nil {
		return reject(http.StatusBadRequest, "bad actor: %v", err)
	}
	if err := sameHost(actor, parsed.KeyID); err != nil {
		return reject(http.StatusUnauthorized, "signer is not the actor's host")
	}

	snap := r.Snapshot()
	if !snap.Permitted(actorDomain) {
		return reject(http.StatusForbidden, "domain not permitted")
	}
	switch {
	case subscriptionTypes[typ]:
	case relayable[typ]:
		if !snap.IsAcceptedSubscriber(actorDomain) {
			return reject(http.StatusForbidden, "not a subscriber")
		}
	default:
		// 関係のない種別 (Like など) は受け取ったことにして捨てる。
		return nil
	}

	job := InboxJob{
		Method:     req.Method,
		Target:     req.URL.RequestURI(),
		Host:       req.Host,
		Header:     captureHeaders(req, parsed.Headers),
		Body:       string(body),
		KeyID:      parsed.KeyID,
		ReceivedAt: time.Now().Unix(),
	}
	_, err = r.inbox.Add(req.Context(), job,
		mkq.WithJobName(typ),
		mkq.WithAttempts(4),
		mkq.WithBackoff(mkq.ExponentialBackoff(15*time.Second)),
		mkq.WithKeepCompleted(0),
		mkq.WithKeepFailed(1000),
	)
	return err
}

// handleInbox verifies the signature and dispatches the activity.
func (r *Relay) handleInbox(ctx context.Context, job *mkq.Job[InboxJob]) (any, error) {
	j := &job.Data
	req, err := j.httpRequest()
	if err != nil {
		return nil, unrecoverable("rebuild request: %v", err)
	}

	key, cached, err := r.resolveKey(ctx, j.KeyID, false)
	if err != nil {
		return nil, r.verifyFailure("resolve key", err)
	}
	if _, verr := r.verifier.VerifyRequestCached(req, j.KeyID, key.PEM); verr != nil {
		if !cached {
			return nil, r.verifyFailure("verify", verr)
		}
		// 鍵ローテーション対策: キャッシュ由来なら取り直して 1 回だけ再検証する。
		key, _, err = r.resolveKey(ctx, j.KeyID, true)
		if err != nil {
			return nil, r.verifyFailure("refresh key", err)
		}
		if _, verr := r.verifier.VerifyRequestCached(req, j.KeyID, key.PEM); verr != nil {
			return nil, r.verifyFailure("verify", verr)
		}
	}

	act, err := parseActivity([]byte(j.Body))
	if err != nil {
		return nil, unrecoverable("parse: %v", err)
	}
	if act.actorID() != key.Owner {
		r.metrics.verified.WithLabelValues("actor_mismatch").Inc()
		return nil, unrecoverable("actor %q is not key owner %q", act.actorID(), key.Owner)
	}
	r.metrics.verified.WithLabelValues("ok").Inc()

	log := r.log.With("type", act.typ(), "actor", key.Owner, "id", act.ID)
	switch act.typ() {
	case "Follow":
		return nil, r.handleFollow(ctx, log, act)
	case "Undo":
		return nil, r.handleUndo(ctx, log, act)
	case "Accept", "Reject":
		log.Info("follow-back response received")
		return nil, nil
	default:
		return nil, r.enqueueBroadcast(ctx, log, act, []byte(j.Body))
	}
}

// verifyFailure classifies verification errors: a gone actor or bad
// signature will not improve with retries; network trouble may.
func (r *Relay) verifyFailure(stage string, err error) error {
	var se *activitypub.StatusError
	switch {
	case errors.Is(err, errGone):
		r.metrics.verified.WithLabelValues("gone").Inc()
		return unrecoverable("%s: %v", stage, err)
	case stage == "verify":
		r.metrics.verified.WithLabelValues("bad_signature").Inc()
		return unrecoverable("%s: %v", stage, err)
	case errors.As(err, &se) && se.StatusCode >= 400 && se.StatusCode < 500 && se.StatusCode != 429:
		r.metrics.verified.WithLabelValues("key_fetch_rejected").Inc()
		return unrecoverable("%s: %v", stage, err)
	default:
		r.metrics.verified.WithLabelValues("retry").Inc()
		return fmt.Errorf("%s: %w", stage, err)
	}
}

func unrecoverable(format string, args ...any) error {
	return fmt.Errorf("%s: %w", fmt.Sprintf(format, args...), mkq.ErrUnrecoverable)
}

func (r *Relay) handleFollow(ctx context.Context, log *slog.Logger, act *activity) error {
	var kind store.Kind
	switch act.objectID() {
	case activitypub.PublicCollection, "as:Public", "Public":
		kind = store.KindMastodon
	case r.cfg.ActorURL():
		kind = store.KindLitePub
	default:
		log.Info("ignoring follow of unrelated object", "object", act.objectID())
		return nil
	}

	actor, err := r.FetchActor(ctx, act.actorID())
	if err != nil {
		if errors.Is(err, errGone) {
			return unrecoverable("fetch follower: %v", err)
		}
		return fmt.Errorf("fetch follower: %w", err)
	}
	domain, _ := store.DomainOf(actor.ID)

	if !r.Snapshot().Permitted(domain) {
		log.Info("follow rejected by domain policy", "domain", domain)
		return r.sendResponse(ctx, "Reject", act.ID, actor.ID, act.objectID(), actor.DeliveryInbox())
	}

	status := store.StatusAccepted
	if r.cfg.ApprovalMode == config.ApprovalManual {
		status = store.StatusPending
	}
	// 承認済みの購読者が Follow を送り直してきた場合 (再登録) は保留に戻さない。
	if prev, err := r.store.GetSubscriber(ctx, domain); err == nil && prev.Status == store.StatusAccepted {
		status = store.StatusAccepted
	}
	sub := store.Subscriber{
		Domain:   domain,
		ActorURL: actor.ID,
		InboxURL: actor.DeliveryInbox(),
		Kind:     kind,
		Status:   status,
		FollowID: act.ID,
	}
	if err := r.store.UpsertSubscriber(ctx, sub); err != nil {
		return err
	}
	r.stateChanged(ctx)
	log.Info("subscription recorded", "domain", domain, "kind", kind, "status", status)

	if status == store.StatusPending {
		return nil
	}
	return r.acceptSubscriber(ctx, sub)
}

// acceptSubscriber sends Accept and, for LitePub, follows back.
func (r *Relay) acceptSubscriber(ctx context.Context, sub store.Subscriber) error {
	followObject := activitypub.PublicCollection
	if sub.Kind == store.KindLitePub {
		followObject = r.cfg.ActorURL()
	}
	if err := r.sendResponse(ctx, "Accept", sub.FollowID, sub.ActorURL, followObject, sub.InboxURL); err != nil {
		return err
	}
	if sub.Kind == store.KindLitePub {
		// LitePub のリレーは「互いにフォローする」ことで双方向に流れる。
		body, err := r.buildFollow(sub.ActorURL)
		if err != nil {
			return err
		}
		return r.enqueueDelivery(ctx, sub.InboxURL, body, "Follow")
	}
	return nil
}

func (r *Relay) sendResponse(ctx context.Context, kind, followID, follower, followObject, inbox string) error {
	body, err := r.buildResponse(kind, followID, follower, followObject)
	if err != nil {
		return err
	}
	return r.enqueueDelivery(ctx, inbox, body, kind)
}

func (r *Relay) handleUndo(ctx context.Context, log *slog.Logger, act *activity) error {
	if act.objectType() != "" && act.objectType() != "Follow" {
		return nil
	}
	domain, _ := store.DomainOf(act.actorID())
	sub, err := r.store.GetSubscriber(ctx, domain)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	// 別アクターの Follow を取り消せないように、購読時のアクターと一致させる。
	if sub.ActorURL != act.actorID() {
		log.Info("undo from a different actor of a subscribed domain ignored", "subscriber", sub.ActorURL)
		return nil
	}
	// object が ID だけの Undo は、Like など別のアクティビティの取り消しかもしれない。
	// 購読時の Follow の ID と一致するときだけ購読解除とみなす。
	if act.objectType() == "" && act.objectID() != sub.FollowID {
		log.Debug("undo of an unrelated activity ignored", "object", act.objectID())
		return nil
	}
	if err := r.store.DeleteSubscriber(ctx, domain); err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	r.stateChanged(ctx)
	log.Info("unsubscribed", "domain", domain)
	return nil
}
