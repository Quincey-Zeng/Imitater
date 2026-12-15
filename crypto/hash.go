package crypto

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"hash"
	"io"
	"strings"

	"github.com/emmansun/gmsm/sm3"
	"golang.org/x/crypto/sha3"
)

const (
	SHA3_224 = "sha3_224"
	SHA3_256 = "sha3_256"
	SHA3_384 = "sha3_384"
	SHA3_512 = "sha3_512"
	SM3      = "sm3"
	// LegacyKeccak256 uses the original Keccak padding.
	LegacyKeccak256 = "keccak_256"
)

//var hashTypes = []string{SHA3_224, SHA3_256, SHA3_384, SHA3_512}

// Hash is the hash algorithms output types
type Hash []byte

// Equal checks if a hash is equal to a given hash
func (h Hash) Equal(input Hash) bool {
	return bytes.Equal(h, input)
}

// Hex returns the hex string representation of the hash.
func (h Hash) Hex() string {
	return hex.EncodeToString(h)
}

// Hasher interface
type Hasher interface {
	// Size returns the hash output length
	Size() int
	// ComputeHash returns the hash output regardless of the hash state
	ComputeHash([]byte) Hash
	// Write([]bytes) (using the io.Writer interface) adds more bytes to the
	// current hash state
	io.Writer
	// SumHash returns the hash output and resets the hash state
	SumHash() Hash
	// Reset resets the hash state
	Reset()
}

// commonHasher holds the common data for all hashers
type commonHasher struct {
	outputSize int
}

func BytesToHash(b []byte) Hash {
	h := make([]byte, len(b))
	copy(h, b)
	return h
}

// HashesToBytes converts a slice of hashes to a slice of byte slices.
func HashesToBytes(hashes []Hash) [][]byte {
	b := make([][]byte, len(hashes))
	for i, h := range hashes {
		b[i] = h
	}
	return b
}

type hashFactory func() hash.Hash

func identifierHashFactory(scheme string) (hashFactory, error) {
	switch strings.ReplaceAll(strings.ToLower(strings.TrimSpace(scheme)), "-", "_") {
	case SHA3_256:
		return sha3.New256, nil
	case SM3:
		return sm3.New, nil
	case LegacyKeccak256, "legacy_keccak_256":
		return sha3.NewLegacyKeccak256, nil
	default:
		return nil, fmt.Errorf("unsupported hasher %q for identifiers (expected %s, %s or %s)", scheme, SHA3_256, SM3, LegacyKeccak256)
	}
}

type digestHasher struct{ hash.Hash }

func (h digestHasher) ComputeHash(data []byte) Hash {
	h.Reset()
	_, _ = h.Write(data)
	return h.Sum(nil)
}

func (h digestHasher) SumHash() Hash {
	digest := h.Sum(nil)
	h.Reset()
	return digest
}

// NewHasher chooses and initializes a hashing algorithm.
func NewHasher(hashType string) (Hasher, error) {
	switch hashType {
	case SHA3_224:
		return NewSHA3_224(), nil
	case SHA3_384:
		return NewSHA3_384(), nil
	case SHA3_512:
		return NewSHA3_512(), nil
	}
	newHash, err := identifierHashFactory(hashType)
	if err != nil {
		return nil, err
	}
	return digestHasher{newHash()}, nil
}
