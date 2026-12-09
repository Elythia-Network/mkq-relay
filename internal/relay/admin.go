package relay

import (
	"context"
	"fmt"

	"github.com/elythia-network/mkq-relay/internal/activitypub"
	"github.com/elythia-network/mkq-relay/internal/store"
)

// AcceptSubscriber approves a pending subscription and sends Accept.
func (r *Relay) AcceptSubscriber(ctx context.Context, domain string) (store.Subscriber, error) {
	sub, err := r.store.GetSubscriber(ctx, domain)
	if err != nil {
		return sub, err
	}
	if sub.Status == store.StatusAccepted {
		return sub, fmt.Errorf("%s is already accepted", sub.Domain)
	}
	if err := r.store.SetSubscriberStatus(ctx, sub.Domain, store.StatusAccepted); err != nil {
		return sub, err
	}
	sub.Status = store.StatusAccepted
	r.stateChanged(ctx)
	return sub, r.acceptSubscriber(ctx, sub)
}

// RemoveSubscriber deletes a subscription (pending or accepted) and tells
// the remote side with a Reject of its Follow.
func (r *Relay) RemoveSubscriber(ctx context.Context, domain string) (store.Subscriber, error) {
	sub, err := r.store.GetSubscriber(ctx, domain)
	if err != nil {
		return sub, err
	}
	if err := r.store.DeleteSubscriber(ctx, sub.Domain); err != nil {
		return sub, err
	}
	r.stateChanged(ctx)
	return sub, r.rejectSubscriber(ctx, sub)
}

// BlockDomain adds a block rule, removing and rejecting affected subscribers.
func (r *Relay) BlockDomain(ctx context.Context, domain, reason string) ([]string, error) {
	// ブロックで消える購読者に Reject を送るため、削除前に行を控えておく。
	before, err := r.store.ListSubscribers(ctx, "")
	if err != nil {
		return nil, err
	}
	removed, err := r.store.AddRule(ctx, domain, store.RuleBlock, reason)
	if err != nil {
		return nil, err
	}
	r.stateChanged(ctx)
	gone := map[string]bool{}
	for _, d := range removed {
		gone[d] = true
	}
	for _, sub := range before {
		if gone[sub.Domain] {
			if err := r.rejectSubscriber(ctx, sub); err != nil {
				r.log.Warn("send reject", "domain", sub.Domain, "err", err)
			}
		}
	}
	return removed, nil
}

func (r *Relay) rejectSubscriber(ctx context.Context, sub store.Subscriber) error {
	followObject := activitypub.PublicCollection
	if sub.Kind == store.KindLitePub {
		followObject = r.cfg.ActorURL()
	}
	return r.sendResponse(ctx, "Reject", sub.FollowID, sub.ActorURL, followObject, sub.InboxURL)
}
