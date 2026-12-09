package relay

import (
	"net/http"
	"net/url"
	"strings"
)

// Queue names. They are plain BullMQ queues, so bull-board can show them.
const (
	QueueInbox     = "relay-inbox"
	QueueBroadcast = "relay-broadcast"
	QueueDeliver   = "relay-deliver"
)

// InboxJob is a received activity whose signature has passed the cheap,
// local admission checks but not yet the cryptographic verification.
type InboxJob struct {
	Method     string            `json:"method"`
	Target     string            `json:"target"`
	Host       string            `json:"host"`
	Header     map[string]string `json:"header"`
	Body       string            `json:"body"`
	KeyID      string            `json:"keyId"`
	ReceivedAt int64             `json:"receivedAt"`
}

// httpRequest rebuilds the request that the signature was made over.
func (j *InboxJob) httpRequest() (*http.Request, error) {
	u, err := url.ParseRequestURI(j.Target)
	if err != nil {
		return nil, err
	}
	h := make(http.Header, len(j.Header))
	for k, v := range j.Header {
		h.Set(k, v)
	}
	return &http.Request{Method: j.Method, URL: u, Host: j.Host, Header: h}, nil
}

// captureHeaders keeps the headers covered by the signature plus the
// signature itself, so the queued payload stays small.
func captureHeaders(r *http.Request, signed []string) map[string]string {
	out := map[string]string{"signature": r.Header.Get("Signature")}
	for _, name := range signed {
		name = strings.ToLower(name)
		if strings.HasPrefix(name, "(") || name == "host" {
			continue
		}
		if vals := r.Header.Values(name); len(vals) > 0 {
			out[name] = strings.Join(vals, ", ")
		}
	}
	return out
}

// BroadcastJob fans one verified activity out to the subscribers.
type BroadcastJob struct {
	ActivityID string `json:"activityId"`
	Type       string `json:"type"`
	Origin     string `json:"origin"`
	ObjectID   string `json:"objectId"`
	BodyKey    string `json:"bodyKey"`
}

// DeliverJob is one signed POST of a stored body to one inbox.
type DeliverJob struct {
	Inbox   string `json:"inbox"`
	BodyKey string `json:"bodyKey"`
	Kind    string `json:"kind"`
}
