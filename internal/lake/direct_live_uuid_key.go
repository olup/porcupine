package lake

import (
	"encoding/hex"
	"errors"

	"github.com/google/uuid"
	"github.com/olup/porcupine/internal/importer"
)

// The stored key is injective even for noncanonical and binary UUIDs.
// Keep the tags and canonical forms in sync with the registry migration.
func directLiveUUIDKey(value string) []byte {
	if len(value) == 36 {
		if parsed, err := uuid.Parse(value); err == nil && parsed.String() == value {
			return append([]byte{1}, parsed[:]...)
		}
	}
	for _, digest := range []struct {
		tag    byte
		prefix string
	}{{2, SourceEventUUIDPrefix}, {3, importer.PostHogPersonUUIDPrefix}} {
		if validUUIDDigest(value, digest.prefix) {
			key, _ := hex.AppendDecode([]byte{digest.tag}, []byte(value[len(digest.prefix):]))
			return key
		}
	}
	return append([]byte{0}, value...)
}

func directLiveUUIDFromKey(key []byte) (string, error) {
	if len(key) != 0 {
		switch key[0] {
		case 0:
			return string(key[1:]), nil
		case 1:
			if len(key) == 17 {
				return uuid.UUID(key[1:]).String(), nil
			}
		case 2, 3:
			if len(key) == 65 {
				prefix := SourceEventUUIDPrefix
				if key[0] == 3 {
					prefix = importer.PostHogPersonUUIDPrefix
				}
				return prefix + hex.EncodeToString(key[1:]), nil
			}
		}
	}
	return "", errors.New("invalid direct live UUID key")
}
