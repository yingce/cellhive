package bucket

import (
	"errors"
	"strings"
	"testing"
)

func TestPITRKeyClassification(t *testing.T) {
	hash := strings.Repeat("a9", 32)
	base := "pitr/" + hash + "/"
	for _, tc := range []struct {
		key             string
		head, immutable bool
	}{
		{base + "head.json", true, false},
		{base + "data/" + hash + ".ltx", false, true},
		{base + "index/" + hash + ".json", false, true},
		{base + "head.json.g1", false, false},
		{base + "head.json/extra", false, false},
		{base + "other/head.json", false, false},
		{base + "data/head.json", false, false},
		{base + "index/" + hash + ".ltx", false, false},
		{base + "data/" + hash + ".ltx/extra", false, false},
		{base + "data/" + hash[1:] + ".ltx", false, false},
		{base + "data/" + strings.ToUpper(hash) + ".ltx", false, false},
		{"pitr//head.json", false, false},
		{"pitr/../head.json", false, false},
		{"pitr/" + strings.ToUpper(hash) + "/head.json", false, false},
		{"pitr2/" + hash + "/head.json", false, false},
	} {
		if authorityKey(tc.key) != tc.head || s3ControlKey(tc.key) != tc.head || pitrImmutableKey(tc.key) != tc.immutable {
			t.Errorf("wrong PITR routing for %q, want head=%t immutable=%t", tc.key, tc.head, tc.immutable)
		}
	}
}

func TestProviderPITRRejectsEmptyImmutableAppend(t *testing.T) {
	key := "pitr/" + strings.Repeat("1", 64) + "/data/" + strings.Repeat("2", 64) + ".ltx"
	b := NewProviderBucket(nil, etagAppender{})
	if _, err := b.ConditionalCreate(t.Context(), key, nil); err == nil || errors.Is(err, ErrNotSupported) {
		t.Fatalf("expected invalid empty object error, got %v", err)
	}
}

func TestProviderPITRHeadCAS(t *testing.T) {
	raw := newSegmentMem()
	b := &ProviderBucket{authority: NewSegmentedAuthority(raw, raw, AuthorityOptions{})}
	key := "pitr/" + strings.Repeat("a", 64) + "/head.json"
	first, err := b.ConditionalCreate(t.Context(), key, []byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.ConditionalCreate(t.Context(), key, []byte("duplicate")); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("duplicate create: %v", err)
	}
	current, err := b.CAS(t.Context(), key, []byte("updated"), first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.CAS(t.Context(), key, []byte("stale"), first); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("stale CAS: %v", err)
	}
	value, token, err := b.Get(t.Context(), key)
	if err != nil || string(value) != "updated" || token != current {
		t.Fatalf("head %q %q %v", value, token, err)
	}
}
