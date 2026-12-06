package lake

import (
	"bytes"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/olup/porcupine/internal/importer"
)

func directLiveUUIDKeyCases() []string {
	const canonical = "01234567-89ab-cdef-0123-456789abcdef"
	binaryUUID := uuid.MustParse(canonical)
	digest := strings.Repeat("ab", 64)
	return []string{
		canonical, strings.ToUpper(canonical), strings.ReplaceAll(canonical, "-", ""),
		string(binaryUUID[:]), string(directLiveUUIDKey(canonical)),
		SourceEventUUIDPrefix + digest, importer.PostHogPersonUUIDPrefix + digest,
		SourceEventUUIDPrefix + strings.ToUpper(digest),
		string(bytes.Repeat([]byte{0xab}, 64)), string(directLiveUUIDKey(SourceEventUUIDPrefix + digest)),
		"", "\x00", "\x01", "\x02", "\x03", "\x00A\xff",
		"ordinary", strings.Repeat("x", 128), strings.Repeat("x", 200),
	}
}

func TestDirectLiveUUIDKey(t *testing.T) {
	t.Parallel()
	keys := map[string]string{}
	for _, value := range directLiveUUIDKeyCases() {
		key := directLiveUUIDKey(value)
		if previous, exists := keys[string(key)]; exists {
			t.Fatalf("UUID encoding collision between %q and %q", previous, value)
		}
		keys[string(key)] = value
		if decoded, err := directLiveUUIDFromKey(key); err != nil || decoded != value {
			t.Fatalf("UUID round trip %q = %q, %v", value, decoded, err)
		}
	}
	for _, key := range [][]byte{nil, {1}, {2}, {3}, {4}, {255}} {
		if _, err := directLiveUUIDFromKey(key); err == nil {
			t.Fatalf("invalid key %x decoded successfully", key)
		}
	}
	for _, c := range []struct {
		value string
		size  int
	}{
		{"01234567-89ab-cdef-0123-456789abcdef", 17},
		{SourceEventUUIDPrefix + strings.Repeat("a", 128), 65},
		{importer.PostHogPersonUUIDPrefix + strings.Repeat("a", 128), 65},
		{"ordinary", 9},
	} {
		if got := len(directLiveUUIDKey(c.value)); got != c.size {
			t.Fatalf("encoded key size = %d, want %d", got, c.size)
		}
	}
}

func FuzzDirectLiveUUIDKey(f *testing.F) {
	for _, value := range directLiveUUIDKeyCases() {
		f.Add(value)
	}
	f.Fuzz(func(t *testing.T, value string) {
		key := directLiveUUIDKey(value)
		if decoded, err := directLiveUUIDFromKey(key); err != nil || decoded != value {
			t.Fatalf("UUID round trip %q = %q, %v", value, decoded, err)
		}
	})
}
