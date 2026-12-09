// Package server exposes the relay over HTTP: the actor document, inbox,
// WebFinger, NodeInfo and health endpoints.
package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/elythia-network/mkq-relay/internal/activitypub"
	"github.com/elythia-network/mkq-relay/internal/relay"
)

// Handler returns the public HTTP handler.
func Handler(r *relay.Relay) http.Handler {
	cfg := r.Config()
	mux := http.NewServeMux()

	actorDoc, err := json.Marshal(map[string]any{
		"@context":          []string{activitypub.ContextURL, activitypub.SecurityContextURL},
		"id":                cfg.ActorURL(),
		"type":              "Service",
		"preferredUsername": "relay",
		"name":              "ActivityPub Relay",
		"summary":           "mkq-relay on " + cfg.Domain,
		"url":               "https://" + cfg.Domain + "/",
		"inbox":             cfg.InboxURL(),
		"outbox":            "https://" + cfg.Domain + "/outbox",
		"followers":         "https://" + cfg.Domain + "/followers",
		"following":         "https://" + cfg.Domain + "/following",
		"endpoints":         map[string]string{"sharedInbox": cfg.InboxURL()},
		"publicKey": map[string]string{
			"id":           cfg.KeyID(),
			"owner":        cfg.ActorURL(),
			"publicKeyPem": r.Key().PublicKeyPEM,
		},
	})
	if err != nil {
		panic(err)
	}

	mux.HandleFunc("GET /actor", func(w http.ResponseWriter, _ *http.Request) {
		writeAP(w, actorDoc)
	})
	mux.HandleFunc("POST /inbox", r.ServeInbox)
	mux.HandleFunc("POST /actor", r.ServeInbox) // 一部実装は actor URL へ直接 POST する
	for _, name := range []string{"outbox", "followers", "following"} {
		doc, _ := json.Marshal(map[string]any{
			"@context":     activitypub.ContextURL,
			"id":           "https://" + cfg.Domain + "/" + name,
			"type":         "OrderedCollection",
			"totalItems":   0,
			"orderedItems": []any{},
		})
		mux.HandleFunc("GET /"+name, func(w http.ResponseWriter, _ *http.Request) { writeAP(w, doc) })
	}

	mux.HandleFunc("GET /.well-known/webfinger", func(w http.ResponseWriter, req *http.Request) {
		res := req.URL.Query().Get("resource")
		if res != "acct:relay@"+cfg.Domain && res != cfg.ActorURL() {
			http.NotFound(w, req)
			return
		}
		w.Header().Set("Content-Type", "application/jrd+json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"subject": "acct:relay@" + cfg.Domain,
			"aliases": []string{cfg.ActorURL()},
			"links": []map[string]string{{
				"rel": "self", "type": activitypub.MimeType, "href": cfg.ActorURL(),
			}},
		})
	})

	mux.HandleFunc("GET /.well-known/nodeinfo", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"links": []map[string]string{
				{"rel": "http://nodeinfo.diaspora.software/ns/schema/2.1", "href": "https://" + cfg.Domain + "/nodeinfo/2.1"},
				{"rel": "http://nodeinfo.diaspora.software/ns/schema/2.0", "href": "https://" + cfg.Domain + "/nodeinfo/2.0"},
			},
		})
	})
	nodeinfo := func(version string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			software := map[string]string{"name": "mkq-relay", "version": relay.Version}
			w.Header().Set("Content-Type", `application/json; profile="http://nodeinfo.diaspora.software/ns/schema/`+version+`#"`)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"version":           version,
				"software":          software,
				"protocols":         []string{"activitypub"},
				"services":          map[string][]string{"inbound": {}, "outbound": {}},
				"openRegistrations": cfg.ApprovalMode == "auto" && !cfg.AllowlistMode,
				"usage":             map[string]any{"users": map[string]int{"total": 1}},
				"metadata": map[string]any{
					"subscribers": len(r.Snapshot().Accepted()),
				},
			})
		}
	}
	mux.HandleFunc("GET /nodeinfo/2.1", nodeinfo("2.1"))
	mux.HandleFunc("GET /nodeinfo/2.0", nodeinfo("2.0"))

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, req *http.Request) {
		ctx, cancel := context.WithTimeout(req.Context(), 2*time.Second)
		defer cancel()
		if err := r.Ping(ctx); err != nil {
			http.Error(w, "redis: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})

	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		var b strings.Builder
		fmt.Fprintf(&b, "ActivityPub relay at %s\n\n", cfg.Domain)
		fmt.Fprintf(&b, "Mastodon / Misskey: add %s\n", cfg.InboxURL())
		fmt.Fprintf(&b, "Pleroma / Akkoma:   add %s\n\n", cfg.ActorURL())
		fmt.Fprintf(&b, "Subscribers: %d\n", len(r.Snapshot().Accepted()))
		_, _ = w.Write([]byte(b.String()))
	})
	return mux
}

func writeAP(w http.ResponseWriter, doc []byte) {
	w.Header().Set("Content-Type", activitypub.MimeType)
	_, _ = w.Write(doc)
}
