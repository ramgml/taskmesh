package auth

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestTokenIssuerGeneratesStrongUniqueTokens(t *testing.T) {
	issuer := DefaultTokenIssuer()

	first, hash, prefix, err := issuer.Generate()
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	second, _, _, err := issuer.Generate()
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}

	if first == second {
		t.Fatal("two generated tokens are equal")
	}
	if !strings.HasPrefix(first, TokenScheme) {
		t.Fatalf("token %q does not start with %q", first, TokenScheme)
	}
	// 32 random bytes are 256 bits; the encoded part must be well above the
	// shortest acceptable value.
	if len(first)-len(TokenScheme) < 43 {
		t.Fatalf("token %q carries less than 256 bits of entropy", first)
	}
	if !TokensEqual(hash, HashToken(first)) {
		t.Fatal("the returned hash does not match the token")
	}
	if !strings.HasPrefix(prefix, TokenScheme) || prefix == first {
		t.Fatalf("diagnostic prefix %q is not a short scheme-prefixed value", prefix)
	}
	if strings.Contains(hash, first) {
		t.Fatal("the stored hash contains the raw token")
	}
}

func TestTokenIssuerRejectsShortEntropy(t *testing.T) {
	_, _, _, err := (TokenIssuer{Bytes: 16}).Generate()
	if err == nil {
		t.Fatal("Generate with 128 bits of entropy succeeded")
	}
}

func TestHashTokenIsSHA256(t *testing.T) {
	sum := sha256.Sum256([]byte("obs_example"))
	want := hex.EncodeToString(sum[:])
	if got := HashToken("obs_example"); got != want {
		t.Fatalf("HashToken = %q, want %q", got, want)
	}
}

func TestTokensEqual(t *testing.T) {
	if !TokensEqual("abc", "abc") {
		t.Error("equal hashes are not equal")
	}
	if TokensEqual("abc", "abd") {
		t.Error("different hashes are equal")
	}
	if TokensEqual("abc", "abcd") {
		t.Error("hashes of different lengths are equal")
	}
}

func TestParseBearerToken(t *testing.T) {
	token, err := ParseBearerToken("Bearer obs_value")
	if err != nil {
		t.Fatalf("ParseBearerToken: %v", err)
	}
	if token != "obs_value" {
		t.Fatalf("token = %q", token)
	}

	for _, header := range []string{"", "obs_value", "Basic obs_value", "Bearer"} {
		if _, err := ParseBearerToken(header); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("ParseBearerToken(%q) = %v, want ErrInvalidToken", header, err)
		}
	}
}

func TestConsumerHasProject(t *testing.T) {
	project := uuid.New()
	consumer := Consumer{ProjectAllowlist: []uuid.UUID{project}}
	if !consumer.HasProject(project) {
		t.Error("allowlisted project is not accepted")
	}
	if consumer.HasProject(uuid.New()) {
		t.Error("a foreign project is accepted")
	}
}

func TestNormalizeEventTypes(t *testing.T) {
	got, err := normalizeEventTypes([]string{"review_ready", "failed", "review_ready", "done"})
	if err != nil {
		t.Fatalf("normalizeEventTypes: %v", err)
	}
	want := []string{"review_ready", "failed", "done"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("normalized types = %v, want %v", got, want)
	}

	if _, err := normalizeEventTypes(nil); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("empty event types = %v, want ErrInvalidRequest", err)
	}
	if _, err := normalizeEventTypes([]string{"unknown"}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("unknown event type = %v, want ErrInvalidRequest", err)
	}
}

func TestNormalizeSubscriptionsRejectsOutsideAllowlist(t *testing.T) {
	allowed := uuid.New()
	foreign := uuid.New()

	_, err := normalizeSubscriptions([]SubscriptionOptions{{
		ProjectID:  foreign,
		EventTypes: DefaultEventTypes,
	}}, []uuid.UUID{allowed})
	if !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("subscription outside the allowlist = %v, want ErrInvalidRequest", err)
	}

	_, err = normalizeSubscriptions([]SubscriptionOptions{
		{ProjectID: allowed, EventTypes: DefaultEventTypes},
		{ProjectID: allowed, EventTypes: DefaultEventTypes},
	}, []uuid.UUID{allowed})
	if !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("duplicate subscription = %v, want ErrInvalidRequest", err)
	}
}

func TestUniqueProjectsRejectsNil(t *testing.T) {
	if _, err := uniqueProjects([]uuid.UUID{uuid.Nil}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("nil project id = %v, want ErrInvalidRequest", err)
	}
}
