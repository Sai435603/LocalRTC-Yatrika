package authentication

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"strings"
)

// HashSecret returns a hex-encoded SHA-256 hash of a raw API/device key.
// Only hashes are stored in PostgreSQL — plaintext credentials are never persisted or logged.
func HashSecret(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// ConstantTimeEqual compares two strings safely against timing attacks.
func ConstantTimeEqual(a, b string) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// GenerateCredential creates a new high-entropy credential with a human-identifiable prefix.
// Returns (plaintext, prefix, sha256Hash).
func GenerateCredential(prefix string) (plaintext, keyPrefix, hash string, err error) {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return "", "", "", fmt.Errorf("generate random credential: %w", err)
	}
	token := hex.EncodeToString(b)
	if prefix == "" {
		prefix = "ytk"
	}
	plaintext = fmt.Sprintf("%s_%s", prefix, token)
	keyPrefix = plaintext
	if len(keyPrefix) > 12 {
		keyPrefix = keyPrefix[:12]
	}
	return plaintext, keyPrefix, HashSecret(plaintext), nil
}

// ExtractDeviceKey parses X-Device-Key or Authorization: Device <key>.
func ExtractDeviceKey(xDeviceKey, authHeader string) string {
	if k := strings.TrimSpace(xDeviceKey); k != "" {
		return k
	}
	if strings.HasPrefix(strings.ToLower(authHeader), "device ") {
		return strings.TrimSpace(authHeader[7:])
	}
	return ""
}

// ExtractAdminKey parses X-Admin-Key or Authorization: Bearer <key>.
func ExtractAdminKey(xAdminKey, authHeader string) string {
	if k := strings.TrimSpace(xAdminKey); k != "" {
		return k
	}
	if strings.HasPrefix(strings.ToLower(authHeader), "bearer ") {
		return strings.TrimSpace(authHeader[7:])
	}
	return ""
}
