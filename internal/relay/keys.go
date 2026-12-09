package relay

import (
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/elythia-network/mkq-relay/internal/activitypub"
)

// ActorKey is the relay actor's signing key.
type ActorKey struct {
	Signing      *activitypub.PrivateKey
	PublicKeyPEM string
}

// LoadOrCreateKey reads the RSA private key at path, generating and writing
// a new 2048-bit key (mode 0600) if the file does not exist.
func LoadOrCreateKey(path, keyID string) (*ActorKey, error) {
	raw, err := os.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		priv, _, gerr := activitypub.GenerateRSAKeypair()
		if gerr != nil {
			return nil, fmt.Errorf("relay: generate key: %w", gerr)
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return nil, fmt.Errorf("relay: create key dir: %w", err)
		}
		// O_EXCL: 複数プロセスが同時に起動しても鍵を上書きしない。
		f, ferr := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if ferr != nil {
			if errors.Is(ferr, fs.ErrExist) {
				return LoadOrCreateKey(path, keyID)
			}
			return nil, fmt.Errorf("relay: write key: %w", ferr)
		}
		if _, werr := f.WriteString(priv); werr != nil {
			_ = f.Close()
			return nil, fmt.Errorf("relay: write key: %w", werr)
		}
		if err := f.Close(); err != nil {
			return nil, err
		}
		raw = []byte(priv)
	case err != nil:
		return nil, fmt.Errorf("relay: read key: %w", err)
	}

	rsaKey, err := activitypub.ParseRSAPrivateKey(string(raw))
	if err != nil {
		return nil, fmt.Errorf("relay: parse key %s: %w", path, err)
	}
	signing, err := activitypub.NewPrivateKey(keyID, string(raw))
	if err != nil {
		return nil, fmt.Errorf("relay: load signing key: %w", err)
	}
	der, err := x509.MarshalPKIXPublicKey(&rsaKey.PublicKey)
	if err != nil {
		return nil, err
	}
	pub := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
	return &ActorKey{Signing: signing, PublicKeyPEM: string(pub)}, nil
}
