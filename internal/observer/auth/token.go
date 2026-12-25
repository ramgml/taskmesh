// Package auth implements consumer authentication and the administrative
// credential lifecycle of taskmesh-observer (OBS-016…018, DEP-OBS-011…013,
// OBSSEC-002/003).
//
// A consumer is authenticated only by its bearer token: the raw token is
// shown exactly once and stored only as a SHA-256 hash. The package never
// writes a raw token or a usable prefix of it to a log.
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

const (
	// TokenScheme is the visible prefix of every observer bearer token.
	TokenScheme = "obs_"
	// TokenBytes is the entropy of a generated token: 32 bytes = 256 bits.
	TokenBytes = 32
	// TokenPrefixBytes is the number of random bytes kept in the diagnostic
	// prefix. It is far too short to be used as a credential.
	TokenPrefixBytes = 6
)

// TokenIssuer generates observer bearer tokens and their stored hashes.
type TokenIssuer struct {
	// Bytes is the entropy of a generated token. It MUST be at least 32.
	Bytes int
}

// DefaultTokenIssuer returns an issuer with 256 bits of entropy.
func DefaultTokenIssuer() TokenIssuer {
	return TokenIssuer{Bytes: TokenBytes}
}

// Generate returns a new raw token, the hash that must be stored and the
// short non-secret diagnostic prefix.
//
// The raw token is returned to the caller exactly once (DEP-OBS-013) and
// MUST NOT be written to logs, events or artifacts.
func (t TokenIssuer) Generate() (token, hash, prefix string, err error) {
	size := t.Bytes
	if size == 0 {
		size = TokenBytes
	}
	if size < TokenBytes {
		return "", "", "", fmt.Errorf("observer auth: token entropy must be at least %d bytes", TokenBytes)
	}

	buf := make([]byte, size)
	if _, err := rand.Read(buf); err != nil {
		return "", "", "", fmt.Errorf("observer auth: read random bytes: %w", err)
	}

	token = TokenScheme + base64.RawURLEncoding.EncodeToString(buf)
	return token, HashToken(token), tokenPrefix(buf), nil
}

// HashToken returns the hex SHA-256 hash of a bearer token.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// TokensEqual compares two token hashes in constant time (OBSSEC-002).
func TokensEqual(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// tokenPrefix builds the diagnostic prefix from the random part of the
// token. The prefix is not a credential.
func tokenPrefix(random []byte) string {
	size := TokenPrefixBytes
	if len(random) < size {
		size = len(random)
	}
	return TokenScheme + base64.RawURLEncoding.EncodeToString(random[:size])
}

// ParseBearerToken extracts a bearer token from an Authorization header.
func ParseBearerToken(header string) (string, error) {
	parts := strings.Fields(strings.TrimSpace(header))
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || parts[1] == "" {
		return "", ErrInvalidToken
	}
	return parts[1], nil
}

// ErrInvalidToken is returned when a bearer token does not identify an
// enabled consumer.
var ErrInvalidToken = errors.New("observer auth: invalid bearer token")

// ErrRevoked is returned when the consumer of a valid token is disabled or
// revoked.
var ErrRevoked = errors.New("observer auth: consumer is revoked")

// ErrNotFound is returned when an administrative command names an unknown
// consumer or subscription.
var ErrNotFound = errors.New("observer auth: resource not found")

// ErrInvalidRequest is returned when an administrative input violates the
// allowlist or subscription rules.
var ErrInvalidRequest = errors.New("observer auth: invalid request")
