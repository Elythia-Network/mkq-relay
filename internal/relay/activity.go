package relay

import (
	"bytes"
	"encoding/json"
	"slices"

	"github.com/google/uuid"

	"github.com/elythia-network/mkq-relay/internal/activitypub"
)

// activity is the minimal view of an incoming activity the relay needs.
type activity struct {
	Context json.RawMessage `json:"@context,omitempty"`
	ID      string          `json:"id"`
	Type    json.RawMessage `json:"type"`
	Actor   json.RawMessage `json:"actor"`
	Object  json.RawMessage `json:"object"`
	To      json.RawMessage `json:"to"`
	Cc      json.RawMessage `json:"cc"`
}

func parseActivity(body []byte) (*activity, error) {
	var a activity
	if err := json.Unmarshal(body, &a); err != nil {
		return nil, err
	}
	return &a, nil
}

func (a *activity) typ() string     { return firstString(a.Type) }
func (a *activity) actorID() string { return idOf(a.Actor) }
func (a *activity) objectID() string {
	return idOf(a.Object)
}

// objectType returns the type of an embedded object ("" for a bare id).
func (a *activity) objectType() string {
	var obj struct {
		Type json.RawMessage `json:"type"`
	}
	if len(a.Object) == 0 || a.Object[0] != '{' {
		return ""
	}
	if err := json.Unmarshal(a.Object, &obj); err != nil {
		return ""
	}
	return firstString(obj.Type)
}

// isPublic reports whether the activity is addressed to the Public collection.
func (a *activity) isPublic() bool {
	for _, raw := range []json.RawMessage{a.To, a.Cc} {
		if slices.ContainsFunc(stringsOf(raw), isPublicIRI) {
			return true
		}
	}
	return false
}

func isPublicIRI(s string) bool {
	return s == activitypub.PublicCollection || s == "as:Public" || s == "Public"
}

// idOf returns raw when it is a JSON string, or raw.id when it is an object.
func idOf(raw json.RawMessage) string {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return ""
	}
	switch raw[0] {
	case '"':
		var s string
		_ = json.Unmarshal(raw, &s)
		return s
	case '{':
		var o struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(raw, &o)
		return o.ID
	}
	return ""
}

// firstString returns a string value or the first string of an array.
func firstString(raw json.RawMessage) string {
	ss := stringsOf(raw)
	if len(ss) == 0 {
		return ""
	}
	return ss[0]
}

// stringsOf decodes a JSON string or array of strings / objects with id.
func stringsOf(raw json.RawMessage) []string {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return nil
	}
	if raw[0] != '[' {
		if s := idOf(raw); s != "" {
			return []string{s}
		}
		return nil
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil
	}
	out := make([]string, 0, len(items))
	for _, it := range items {
		if s := idOf(it); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// Outgoing activities built by the relay.

func (r *Relay) newActivityID() string {
	return "https://" + r.cfg.Domain + "/activities/" + uuid.NewString()
}

// followRef is the embedded Follow inside Accept / Reject.
type followRef struct {
	ID     string `json:"id,omitempty"`
	Type   string `json:"type"`
	Actor  string `json:"actor"`
	Object string `json:"object"`
}

func (r *Relay) buildResponse(kind, followID, follower, followObject string) ([]byte, error) {
	return json.Marshal(map[string]any{
		"@context": activitypub.ContextURL,
		"id":       r.newActivityID(),
		"type":     kind,
		"actor":    r.cfg.ActorURL(),
		"object":   followRef{ID: followID, Type: "Follow", Actor: follower, Object: followObject},
		"to":       []string{follower},
	})
}

func (r *Relay) buildFollow(target string) ([]byte, error) {
	return json.Marshal(map[string]any{
		"@context": activitypub.ContextURL,
		"id":       r.newActivityID(),
		"type":     "Follow",
		"actor":    r.cfg.ActorURL(),
		"object":   target,
		"to":       []string{target},
	})
}

func (r *Relay) buildAnnounce(id, objectID string) ([]byte, error) {
	return json.Marshal(map[string]any{
		"@context": activitypub.ContextURL,
		"id":       id,
		"type":     "Announce",
		"actor":    r.cfg.ActorURL(),
		"object":   objectID,
		"to":       []string{"https://" + r.cfg.Domain + "/followers"},
		"cc":       []string{activitypub.PublicCollection},
	})
}
