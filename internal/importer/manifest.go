package importer

import (
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"errors"
	stdhash "hash"
	"io"
	"path"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

func NormalizeManifest(files []ImportUploadFileSpec) ([]ImportUploadFileSpec, error) {
	if len(files) == 0 || len(files) > MaxFiles {
		return nil, errors.New("manifest must contain 1 to 4096 files")
	}
	files = append([]ImportUploadFileSpec(nil), files...)
	seen := map[string]bool{}
	for i := range files {
		file := &files[i]
		if file.Path == "" || len(file.Path) > 1024 || strings.Contains(file.Path, "\\") || path.IsAbs(file.Path) || path.Clean(file.Path) != file.Path || file.Path == "." || strings.HasPrefix(file.Path, "../") || file.Path == ".." || strings.ContainsFunc(file.Path, unicode.IsControl) {
			return nil, errors.New("manifest paths must be clean relative file labels")
		}
		if file.Kind != "events" && file.Kind != "persons" || file.SizeBytes < 0 || !ValidSHA256(file.SHA256) || seen[file.Path] {
			return nil, errors.New("invalid file kind, size, SHA-256 or duplicate path")
		}
		file.SHA256 = strings.ToLower(file.SHA256)
		seen[file.Path] = true
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].Kind != files[j].Kind {
			return files[i].Kind == "persons"
		}
		return files[i].Path < files[j].Path
	})
	return files, nil
}

func ValidSHA256(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(value) == 64 && len(decoded) == 32
}

func HashState(h stdhash.Hash) ([]byte, error) {
	return h.(encoding.BinaryMarshaler).MarshalBinary()
}
func RestoreHash(state []byte) (stdhash.Hash, error) {
	h := sha256.New()
	if err := h.(encoding.BinaryUnmarshaler).UnmarshalBinary(state); err != nil {
		return nil, err
	}
	return h, nil
}

func NormalizeSourceManifest(m SourceManifest) (SourceManifest, error) {
	if m.FramingVersion != SourceFramingVersion || m.Codec == "" || len(m.Codec) > 128 || !utf8.ValidString(m.Codec) || strings.ContainsFunc(m.Codec, unicode.IsControl) {
		return SourceManifest{}, errors.New("unsupported source framing or invalid codec")
	}
	if m.Format != "posthog" && m.Format != "native" && m.Format != "segment" {
		return SourceManifest{}, errors.New("invalid source format")
	}
	if len(m.Files) == 0 || len(m.Files) > MaxFiles {
		return SourceManifest{}, errors.New("manifest must contain 1 to 4096 files")
	}
	m.Files = append([]SourceFile(nil), m.Files...)
	seen := make(map[string]bool, len(m.Files))
	var blocks, decoded, encoded int64
	emptyHash, _ := SourceBlocksSHA256(nil)
	for _, f := range m.Files {
		if f.Path == "" || len(f.Path) > 1024 || !utf8.ValidString(f.Path) || strings.Contains(f.Path, "\\") || path.IsAbs(f.Path) || path.Clean(f.Path) != f.Path || f.Path == "." || strings.HasPrefix(f.Path, "../") || f.Path == ".." || strings.ContainsFunc(f.Path, unicode.IsControl) || seen[f.Path] {
			return SourceManifest{}, errors.New("invalid or duplicate source file path")
		}
		if f.Kind != "events" && f.Kind != "persons" || f.Kind == "persons" && m.Format != "posthog" || f.BlockCount < 0 || f.BlockCount > MaxSourceBlocks || f.DecodedBytes < 0 || f.DecodedBytes > MaxSourceDecodedBytes || f.EncodedBytes < 0 || f.EncodedBytes > MaxSourceBlocks*MaxEncodedBlockBytes || !validSourceHash(f.BlocksSHA256) {
			return SourceManifest{}, errors.New("invalid source file summary")
		}
		expectedBlocks := (f.DecodedBytes + SourceBlockBytes - 1) / SourceBlockBytes
		if f.BlockCount != expectedBlocks || f.BlockCount == 0 && (f.EncodedBytes != 0 || f.BlocksSHA256 != emptyHash) || f.BlockCount > 0 && (f.EncodedBytes < f.BlockCount || f.EncodedBytes > f.BlockCount*MaxEncodedBlockBytes) {
			return SourceManifest{}, errors.New("inconsistent source file summary")
		}
		seen[f.Path] = true
		blocks += f.BlockCount
		decoded += f.DecodedBytes
		encoded += f.EncodedBytes
		if blocks > MaxSourceBlocks || decoded > MaxSourceDecodedBytes || encoded > MaxSourceBlocks*MaxEncodedBlockBytes {
			return SourceManifest{}, errors.New("source manifest exceeds capacity")
		}
	}
	sort.Slice(m.Files, func(i, j int) bool {
		if m.Files[i].Kind != m.Files[j].Kind {
			return m.Files[i].Kind == "persons"
		}
		return m.Files[i].Path < m.Files[j].Path
	})
	return m, nil
}

func WriteSourceManifest(w io.Writer, m SourceManifest) error {
	m, err := NormalizeSourceManifest(m)
	if err != nil {
		return err
	}
	if err = writeSourceString(w, "porcupine-import-source-v1"); err != nil {
		return err
	}
	if err = writeSourceUint(w, int64(m.FramingVersion)); err != nil {
		return err
	}
	for _, s := range []string{m.Codec, m.Format} {
		if err = writeSourceString(w, s); err != nil {
			return err
		}
	}
	if err = writeSourceUint(w, int64(len(m.Files))); err != nil {
		return err
	}
	for _, f := range m.Files {
		for _, s := range []string{f.Path, f.Kind} {
			if err = writeSourceString(w, s); err != nil {
				return err
			}
		}
		for _, n := range []int64{f.EncodedBytes, f.DecodedBytes, f.BlockCount} {
			if err = writeSourceUint(w, n); err != nil {
				return err
			}
		}
		if err = writeSourceString(w, f.BlocksSHA256); err != nil {
			return err
		}
	}
	return nil
}
