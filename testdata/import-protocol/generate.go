//go:build ignore

// Run with Go 1.26.11: go run ./testdata/import-protocol/generate.go
package main

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"github.com/olup/porcupine/internal/importer"
)

type blockVector struct {
	Name          string               `json:"name"`
	DecodedHex    string               `json:"decoded_hex"`
	EncodedHex    string               `json:"encoded_hex"`
	DescriptorHex string               `json:"descriptor_hex"`
	Block         importer.SourceBlock `json:"block"`
	Valid         bool                 `json:"valid"`
}
type manifestVector struct {
	Name         string                  `json:"name"`
	Manifest     importer.SourceManifest `json:"manifest"`
	CanonicalHex string                  `json:"canonical_hex"`
	SHA256       string                  `json:"sha256"`
}
type recipe struct {
	Name         string               `json:"name"`
	DecodedByte  int                  `json:"decoded_byte"`
	DecodedBytes int64                `json:"decoded_bytes"`
	Block        importer.SourceBlock `json:"block"`
}

func digest(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func gzipBytes(b []byte) []byte {
	var out bytes.Buffer
	w, e := gzip.NewWriterLevel(&out, gzip.BestSpeed)
	must(e)
	w.Header.OS = 255
	_, e = w.Write(b)
	must(e)
	must(w.Close())
	return out.Bytes()
}
func descriptor(raw, encoded []byte, encoding string) importer.SourceBlock {
	return importer.SourceBlock{Ordinal: 0, Encoding: encoding, EncodedBytes: int64(len(encoded)), DecodedBytes: int64(len(raw)), EncodedSHA256: digest(encoded), DecodedSHA256: digest(raw)}
}
func must(e error) {
	if e != nil {
		panic(e)
	}
}
func write(name string, b []byte) {
	must(os.WriteFile(filepath.Join("testdata/import-protocol", name), b, 0644))
}
func main() {
	if runtime.Version() != "go1.26.11" {
		panic("fixture codec requires go1.26.11")
	}
	raw := []byte(`{"uuid":"fixture-東京","event":"quote\"event","distinct_id":"é","timestamp":"2024-01-02T03:04:05Z","properties":{"text":"é"}}`)
	encoded := gzipBytes(raw)
	vectors := struct {
		Codec     string           `json:"codec"`
		Blocks    []blockVector    `json:"blocks"`
		Manifests []manifestVector `json:"manifests"`
		Recipes   []recipe         `json:"recipes"`
	}{Codec: importer.SourceCodec}
	for _, item := range []struct {
		name, encoding string
		encoded        []byte
		valid          bool
	}{
		{"utf8-gzip", "gzip", encoded, true}, {"utf8-identity", "identity", raw, true},
		{"trailing-member", "gzip", append(append([]byte(nil), encoded...), encoded...), false},
		{"trailing-garbage", "gzip", append(append([]byte(nil), encoded...), []byte("garbage")...), false},
	} {
		block := descriptor(raw, item.encoded, item.encoding)
		var canonical bytes.Buffer
		must(importer.WriteBlockDescriptor(&canonical, block))
		vectors.Blocks = append(vectors.Blocks, blockVector{item.name, hex.EncodeToString(raw), hex.EncodeToString(item.encoded), hex.EncodeToString(canonical.Bytes()), block, item.valid})
		for suffix, data := range map[string][]byte{"decoded": raw, "encoded": item.encoded, "descriptor": canonical.Bytes()} {
			write(item.name+"."+suffix+".hex", []byte(hex.EncodeToString(data)+"\n"))
		}
	}
	empty, _ := importer.SourceBlocksSHA256(nil)
	blocksHash, _ := importer.SourceBlocksSHA256([]importer.SourceBlock{vectors.Blocks[0].Block})
	f := importer.SourceFile{Path: "é/東京.jsonl", Kind: "events", EncodedBytes: int64(len(encoded)), DecodedBytes: int64(len(raw)), BlockCount: 1, BlocksSHA256: blocksHash}
	files := []importer.SourceFile{f, {Path: "empty.jsonl", Kind: "persons", BlocksSHA256: empty}}
	for _, name := range []string{"é.jsonl", "é.jsonl"} {
		copy := f
		copy.Path = name
		files = append(files, copy)
	}
	for _, item := range []struct {
		name  string
		files []importer.SourceFile
	}{{"unicode", files}, {"empty", []importer.SourceFile{{Path: "empty.jsonl", Kind: "events", BlocksSHA256: empty}}}} {
		manifest := importer.SourceManifest{FramingVersion: 1, Codec: importer.SourceCodec, Format: "posthog", Files: item.files}
		manifest, e := importer.NormalizeSourceManifest(manifest)
		must(e)
		var canonical bytes.Buffer
		must(importer.WriteSourceManifest(&canonical, manifest))
		vectors.Manifests = append(vectors.Manifests, manifestVector{item.name, manifest, hex.EncodeToString(canonical.Bytes()), digest(canonical.Bytes())})
		write(item.name+".manifest.hex", []byte(hex.EncodeToString(canonical.Bytes())+"\n"))
	}
	raw = bytes.Repeat([]byte("x"), int(importer.SourceBlockBytes))
	encoded = gzipBytes(raw)
	vectors.Recipes = append(vectors.Recipes, recipe{"exact-eight-mib", int('x'), int64(len(raw)), descriptor(raw, encoded, "gzip")})
	body, e := json.MarshalIndent(vectors, "", "  ")
	must(e)
	write("vectors.json", append(body, '\n'))
	fmt.Println("wrote canonical Go 1.26.11 import protocol fixtures")
}
