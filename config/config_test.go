package config

import (
	"encoding/json"
	"testing"
)

func TestHashSchemeFromJSON(t *testing.T) {
	for _, test := range []struct {
		input string
		want  string
	}{
		{`{}`, "sha3_256"},
		{`{"hasher":"sm3"}`, "sm3"},
		{`{"hasher":"keccak_256"}`, "keccak_256"},
	} {
		cfg := MakeDefaultConfig()
		if err := json.Unmarshal([]byte(test.input), &cfg); err != nil {
			t.Fatal(err)
		}
		if got := cfg.GetHashScheme(); got != test.want {
			t.Errorf("config %s loaded hash scheme %q, want %q", test.input, got, test.want)
		}
	}
}
