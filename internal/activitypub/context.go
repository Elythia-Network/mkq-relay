package activitypub

// JSON-LD context URLs (subset of elythia's types.go).
const (
	// ContextURL is the ActivityStreams 2.0 JSON-LD context.
	ContextURL = "https://www.w3.org/ns/activitystreams"
	// SecurityContextURL is the security vocabulary used for publicKey.
	SecurityContextURL = "https://w3id.org/security/v1"
	// PublicCollection is the special collection addressing every recipient.
	PublicCollection = "https://www.w3.org/ns/activitystreams#Public"
	// MimeType is the canonical Content-Type for ActivityPub objects.
	MimeType = `application/activity+json`
	// LDMimeType is the JSON-LD content type with the ActivityStreams profile.
	LDMimeType = `application/ld+json; profile="https://www.w3.org/ns/activitystreams"`
)
