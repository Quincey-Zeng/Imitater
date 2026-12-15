package crypto

import (
	"sync/atomic"

	"github.com/gitferry/bamboo/types/encoding"
	"golang.org/x/crypto/sha3"
)

type Identifier [32]byte

var idHasher atomic.Pointer[hashFactory]

func init() {
	defaultHasher := hashFactory(sha3.New256)
	idHasher.Store(&defaultHasher)
}

// SetIDHashScheme selects the 256-bit identifier algorithm at startup.
func SetIDHashScheme(scheme string) error {
	newHash, err := identifierHashFactory(scheme)
	if err != nil {
		return err
	}
	idHasher.Store(&newHash)
	return nil
}

// MakeID hashes the encoded body with the configured identifier algorithm.
func MakeID(body interface{}) Identifier {
	data := encoding.DefaultEncoder.MustEncode(body)
	hasher := (*idHasher.Load())()
	_, _ = hasher.Write(data)
	return HashToID(hasher.Sum(nil))
}

func HashToID(hash []byte) Identifier {
	var id Identifier
	copy(id[:], hash)
	return id
}

func IDToByte(id Identifier) []byte {
	return id[:]
}
