package importer

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"runtime"
	"strings"
	"testing"
)

func sourceDigest(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }

func sourceManifestSHA256(m SourceManifest) (string, error) {
	h := sha256.New()
	if err := WriteSourceManifest(h, m); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func sourceGzip(t *testing.T, b []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	w, err := gzip.NewWriterLevel(&out, gzip.BestSpeed)
	if err != nil {
		t.Fatal(err)
	}
	w.Header.OS = 255
	if _, err = w.Write(b); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}
func sourceDescriptor(raw, encoded []byte, encoding string) SourceBlock {
	return SourceBlock{Ordinal: 0, Encoding: encoding, EncodedBytes: int64(len(encoded)), DecodedBytes: int64(len(raw)), EncodedSHA256: sourceDigest(encoded), DecodedSHA256: sourceDigest(raw)}
}
func sourceHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestSourceProtocolVectors(t *testing.T) {
	t.Parallel()
	var vectors struct {
		Codec  string `json:"codec"`
		Blocks []struct {
			Name          string      `json:"name"`
			DecodedHex    string      `json:"decoded_hex"`
			EncodedHex    string      `json:"encoded_hex"`
			DescriptorHex string      `json:"descriptor_hex"`
			Block         SourceBlock `json:"block"`
			Valid         bool        `json:"valid"`
		} `json:"blocks"`
		Manifests []struct {
			Name         string         `json:"name"`
			Manifest     SourceManifest `json:"manifest"`
			CanonicalHex string         `json:"canonical_hex"`
			SHA256       string         `json:"sha256"`
		} `json:"manifests"`
		Recipes []struct {
			Name         string      `json:"name"`
			DecodedByte  byte        `json:"decoded_byte"`
			DecodedBytes int64       `json:"decoded_bytes"`
			Block        SourceBlock `json:"block"`
		} `json:"recipes"`
	}
	data, err := os.ReadFile("../../testdata/import-protocol/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &vectors); err != nil {
		t.Fatal(err)
	}
	if vectors.Codec != SourceCodec {
		t.Fatal("fixture codec mismatch")
	}
	blocksHash, err := SourceBlocksSHA256([]SourceBlock{vectors.Blocks[0].Block})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range vectors.Manifests {
		for _, f := range v.Manifest.Files {
			if f.BlockCount > 0 && f.BlocksSHA256 != blocksHash {
				t.Fatal("file block digest mismatch")
			}
		}
	}
	for _, v := range vectors.Blocks {
		t.Run(v.Name, func(t *testing.T) {
			t.Parallel()
			var descriptor, decoded bytes.Buffer
			if err := WriteBlockDescriptor(&descriptor, v.Block); err != nil || !bytes.Equal(descriptor.Bytes(), sourceHex(t, v.DescriptorHex)) {
				t.Fatal("descriptor mismatch", err)
			}
			encoded := sourceHex(t, v.EncodedHex)
			err := DecodeSourceBlock(context.Background(), bytes.NewReader(encoded), v.Block, &decoded)
			if (err == nil) != v.Valid {
				t.Fatal("validation mismatch", err)
			}
			if v.Valid && !bytes.Equal(decoded.Bytes(), sourceHex(t, v.DecodedHex)) {
				t.Fatal("decoded mismatch")
			}
			if v.Valid && v.Block.Encoding == "gzip" {
				if runtime.Version() != "go1.26.11" {
					t.Fatalf("codec requires pinned Go 1.26.11; got %s", runtime.Version())
				}
				if !bytes.Equal(sourceGzip(t, sourceHex(t, v.DecodedHex)), encoded) {
					t.Fatal("codec output changed")
				}
			}
		})
	}
	for _, v := range vectors.Manifests {
		t.Run(v.Name, func(t *testing.T) {
			t.Parallel()
			var canonical bytes.Buffer
			if err := WriteSourceManifest(&canonical, v.Manifest); err != nil || !bytes.Equal(canonical.Bytes(), sourceHex(t, v.CanonicalHex)) {
				t.Fatal("manifest canonical mismatch", err)
			}
			hash, err := sourceManifestSHA256(v.Manifest)
			if err != nil || hash != v.SHA256 {
				t.Fatal("manifest hash mismatch", err)
			}
			reversed := v.Manifest
			reversed.Files = append([]SourceFile(nil), v.Manifest.Files...)
			for i, j := 0, len(reversed.Files)-1; i < j; i, j = i+1, j-1 {
				reversed.Files[i], reversed.Files[j] = reversed.Files[j], reversed.Files[i]
			}
			if hash2, err := sourceManifestSHA256(reversed); err != nil || hash2 != hash {
				t.Fatal("file sorting changed canonical identity")
			}
		})
	}
	for _, v := range vectors.Recipes {
		t.Run(v.Name, func(t *testing.T) {
			t.Parallel()
			raw := bytes.Repeat([]byte{v.DecodedByte}, int(v.DecodedBytes))
			encoded := sourceGzip(t, raw)
			if got := sourceDescriptor(raw, encoded, "gzip"); got != v.Block {
				t.Fatal("recipe descriptor mismatch")
			}
			if err := VerifySourceBlock(context.Background(), bytes.NewReader(encoded), v.Block); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSourceBlockIntegrityAndExpansion(t *testing.T) {
	t.Parallel()
	raw := []byte("synthetic\n")
	encoded := sourceGzip(t, raw)
	good := sourceDescriptor(raw, encoded, "gzip")
	cases := []struct {
		name  string
		data  []byte
		block SourceBlock
	}{
		{"truncated", encoded[:len(encoded)-1], good}, {"body-extra", append(append([]byte(nil), encoded...), 0), good},
		{"crc", append([]byte(nil), encoded...), good}, {"decoded-hash", encoded, good}, {"encoded-hash", encoded, good}, {"length", encoded, good},
	}
	cases[2].data[len(encoded)-8] ^= 0xff
	cases[2].block.EncodedSHA256 = sourceDigest(cases[2].data)
	cases[3].block.DecodedSHA256 = strings.Repeat("0", 64)
	cases[4].block.EncodedSHA256 = strings.Repeat("0", 64)
	cases[5].block.DecodedBytes++
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := VerifySourceBlock(context.Background(), bytes.NewReader(tc.data), tc.block); err == nil {
				t.Fatal("corruption accepted")
			}
		})
	}
	bomb := bytes.Repeat([]byte{'x'}, int(SourceBlockBytes)+1024)
	zipped := sourceGzip(t, bomb)
	descriptor := sourceDescriptor(bomb, zipped, "gzip")
	descriptor.DecodedBytes = SourceBlockBytes
	dst := &countSourceWriter{}
	if err := DecodeSourceBlock(context.Background(), bytes.NewReader(zipped), descriptor, dst); err == nil || dst.n != SourceBlockBytes+1 {
		t.Fatal("expansion not bounded", dst.n, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := VerifySourceBlock(ctx, bytes.NewReader(encoded), good); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled verification succeeded")
	}
}

type countSourceWriter struct{ n int64 }

func (w *countSourceWriter) Write(b []byte) (int, error) { w.n += int64(len(b)); return len(b), nil }

func TestSourceManifestValidationAndBinding(t *testing.T) {
	t.Parallel()
	empty, _ := SourceBlocksSHA256(nil)
	valid := SourceManifest{FramingVersion: 1, Codec: SourceCodec, Format: "posthog", Files: []SourceFile{{Path: "é.jsonl", Kind: "events", BlocksSHA256: empty}, {Path: "é.jsonl", Kind: "events", BlocksSHA256: empty}}}
	if _, err := NormalizeSourceManifest(valid); err != nil {
		t.Fatal("distinct Unicode labels rejected", err)
	}
	one, _ := SourceRequestSHA256("source-one", valid)
	two, _ := SourceRequestSHA256("source-two", valid)
	if one == two {
		t.Fatal("source binding missing")
	}
	for _, label := range []string{"", "/a", "../a", "a/../b", "a\\b", "a//b", "a/", ".", "..", "a\x00b", string([]byte{0xff})} {
		changed := valid
		changed.Files = append([]SourceFile(nil), valid.Files...)
		changed.Files[0].Path = label
		if _, err := NormalizeSourceManifest(changed); err == nil {
			t.Fatalf("invalid label accepted %q", label)
		}
	}
	changed := valid
	changed.Files = append([]SourceFile(nil), valid.Files...)
	changed.Files[1].Path = changed.Files[0].Path
	if _, err := NormalizeSourceManifest(changed); err == nil {
		t.Fatal("duplicate accepted")
	}
	changed = valid
	changed.Files = append([]SourceFile(nil), valid.Files...)
	changed.Files[0].BlocksSHA256 = strings.ToUpper(empty)
	if _, err := NormalizeSourceManifest(changed); err == nil {
		t.Fatal("noncanonical digest accepted")
	}
	a := sourceDescriptor([]byte("x"), []byte("x"), "identity")
	b := a
	b.Ordinal = 1
	if err := WriteBlockManifest(io.Discard, []SourceBlock{b, a}); err == nil {
		t.Fatal("reordered descriptors accepted")
	}
	if err := WriteBlockManifest(io.Discard, []SourceBlock{a, b}); err == nil {
		t.Fatal("short nonfinal block accepted")
	}
}

func TestSourceVerificationDistinguishesCorruptionAndIO(t *testing.T) {
	t.Parallel()
	raw := []byte("synthetic\n")
	encoded := sourceGzip(t, raw)
	descriptor := sourceDescriptor(raw, encoded, "gzip")
	failure := errors.New("provider unavailable")
	for _, prefix := range [][]byte{nil, encoded[:len(encoded)/2], encoded} {
		reader := io.MultiReader(bytes.NewReader(prefix), sourceFailReader{failure})
		if err := VerifySourceBlock(context.Background(), reader, descriptor); !errors.Is(err, failure) || errors.Is(err, ErrSourceIntegrity) {
			t.Fatal("provider error relabeled", err)
		}
	}
	if err := VerifySourceBlock(context.Background(), bytes.NewReader(encoded[:len(encoded)-1]), descriptor); !errors.Is(err, ErrSourceIntegrity) {
		t.Fatal("truncated member is not permanent corruption", err)
	}
	if err := DecodeSourceBlock(context.Background(), bytes.NewReader(encoded), descriptor, sourceFailWriter{failure}); !errors.Is(err, failure) || errors.Is(err, ErrSourceIntegrity) {
		t.Fatal("destination error relabeled", err)
	}
	bad := descriptor
	bad.DecodedSHA256 = strings.Repeat("0", 64)
	if err := VerifySourceBlock(context.Background(), bytes.NewReader(encoded), bad); !errors.Is(err, ErrSourceIntegrity) {
		t.Fatal("digest mismatch is not permanent corruption", err)
	}
}

type sourceFailReader struct{ err error }

func (r sourceFailReader) Read([]byte) (int, error) { return 0, r.err }

type sourceFailWriter struct{ err error }

func (w sourceFailWriter) Write([]byte) (int, error) { return 0, w.err }
