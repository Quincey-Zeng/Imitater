package crypto

import (
	"strings"
	"testing"
)

func TestHashKnownAnswers(t *testing.T) {
	for _, test := range []struct {
		scheme string
		input  string
		digest string
	}{
		// NIST FIPS 202 SHA3-256 empty-message example.
		{SHA3_256, "", "a7ffc6f8bf1ed76651c14756a061d662f580ff4de43b49fa82d80a4b80f8434a"},
		{SHA3_256, "abc", "3a985da74fe225b2045c172d6bd390bd855f086e3e9d525b46bfe24511431532"},
		// GB/T 32905-2016 examples 1 and 2.
		{SM3, "abc", "66c7f0f462eeedd9d1f2d46bdc10e4e24167c4875cf2f7a2297da02b8f4ba8e0"},
		{SM3, strings.Repeat("abcd", 16), "debe9ff92275b8a138604889c18e5a4d6fdb70e5387e5765293dcba39c0c5732"},
		// Original Keccak-256 padding, independently checked with OpenSSL.
		{LegacyKeccak256, "abc", "4e03657aea45a94fc7d47ba826c8d667c0d1e6e33a64a036ec44f58fa12d6c45"},
	} {
		hasher, err := NewHasher(test.scheme)
		if err != nil {
			t.Fatal(err)
		}
		if got := hasher.ComputeHash([]byte(test.input)).Hex(); got != test.digest {
			t.Errorf("%s(%q) = %s, want %s", test.scheme, test.input, got, test.digest)
		}
	}
}

func TestInvalidIdentifierHashScheme(t *testing.T) {
	previous := idHasher.Load()
	t.Cleanup(func() { idHasher.Store(previous) })
	if err := SetIDHashScheme(SM3); err != nil {
		t.Fatal(err)
	}
	want := MakeID("fixture")
	for _, scheme := range []string{"", "keccak", SHA3_512} {
		if err := SetIDHashScheme(scheme); err == nil {
			t.Errorf("accepted unsupported identifier hash %q", scheme)
		}
		if got := MakeID("fixture"); got != want {
			t.Errorf("unsupported scheme %q changed the active identifier hash", scheme)
		}
	}
}
