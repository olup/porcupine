package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

const importBlockBytes = 8 << 20
const importMaxEncodedBlockBytes = 9 << 20
const importMaxBlocks = 65536
const importCodec = "gzip-go1.26.11-best-speed-v1"

type importBlock struct {
	Ordinal       int64  `json:"ordinal"`
	Encoding      string `json:"encoding"`
	EncodedBytes  int64  `json:"encoded_bytes"`
	DecodedBytes  int64  `json:"decoded_bytes"`
	EncodedSHA256 string `json:"encoded_sha256"`
	DecodedSHA256 string `json:"decoded_sha256"`
}
type importFileSpec struct {
	Path         string `json:"path"`
	Kind         string `json:"kind"`
	EncodedBytes int64  `json:"encoded_bytes"`
	DecodedBytes int64  `json:"decoded_bytes"`
	BlockCount   int64  `json:"block_count"`
	BlocksSHA256 string `json:"blocks_sha256"`
}
type importManifest struct {
	FramingVersion int              `json:"framing_version"`
	Codec          string           `json:"codec"`
	Format         string           `json:"format"`
	Files          []importFileSpec `json:"files"`
}
type importLocalFile struct {
	importFileSpec
	filename string
	blocks   []importBlock
}

func prepareImportFiles(ctx context.Context, input, format, kind string) ([]importLocalFile, error) {
	return prepareImportPaths(ctx, []string{input}, format, kind)
}
func prepareImportPaths(ctx context.Context, inputs []string, format, kind string) ([]importLocalFile, error) {
	if runtime.Version() != "go1.26.11" {
		return nil, fmt.Errorf("this CLI cannot reproduce codec %s (built with %s); use the released CLI", importCodec, runtime.Version())
	}
	var files []importLocalFile
	seen := map[string]bool{}
	totalBlocks := int64(0)
	add := func(filename, label string) error {
		label = filepath.ToSlash(label)
		if !validImportLabel(label) {
			return fmt.Errorf("invalid source label %q", label)
		}
		if seen[label] {
			return fmt.Errorf("duplicate source label %q; choose paths with distinct labels", label)
		}
		if len(files) >= importFileLimit {
			return fmt.Errorf("import supports at most %d files", importFileLimit)
		}
		fileKind := kind
		if fileKind == "auto" {
			fileKind = "events"
			if format == "posthog" {
				for _, part := range strings.Split(strings.ToLower(label), "/") {
					if part == "persons" || strings.HasPrefix(part, "persons.") || strings.HasPrefix(part, "persons-") {
						fileKind = "persons"
					}
				}
			}
		}
		file := importLocalFile{importFileSpec: importFileSpec{Path: label, Kind: fileKind}, filename: filename}
		if err := preflightImportFile(ctx, &file, importMaxBlocks-totalBlocks); err != nil {
			return fmt.Errorf("%q: %w", label, err)
		}
		totalBlocks += file.BlockCount
		seen[label] = true
		files = append(files, file)
		return nil
	}
	for _, input := range inputs {
		info, err := os.Lstat(input)
		if err != nil {
			return nil, err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("import paths must not be symbolic links")
		}
		if info.IsDir() {
			err = filepath.WalkDir(input, func(filename string, entry os.DirEntry, walkErr error) error {
				if walkErr != nil {
					return walkErr
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if entry.Type()&os.ModeSymlink != 0 {
					return fmt.Errorf("symbolic link %q is not imported", filename)
				}
				if entry.IsDir() {
					return nil
				}
				name := strings.TrimSuffix(strings.ToLower(entry.Name()), ".gz")
				if !strings.HasSuffix(name, ".jsonl") && !strings.HasSuffix(name, ".ndjson") && !strings.HasSuffix(name, ".json") {
					return nil
				}
				label, e := filepath.Rel(input, filename)
				if e != nil {
					return e
				}
				return add(filename, label)
			})
		} else if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("import requires regular files")
		} else {
			err = add(input, filepath.Base(input))
		}
		if err != nil {
			return nil, err
		}
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no JSONL, NDJSON or JSON data files found")
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].Kind != files[j].Kind {
			return files[i].Kind == "persons"
		}
		return files[i].Path < files[j].Path
	})
	return files, nil
}
func validImportLabel(label string) bool {
	if label == "" || len(label) > 1024 || strings.ContainsFunc(label, unicode.IsControl) || !utf8.ValidString(label) || strings.ContainsAny(label, "\\\x00") || path.IsAbs(label) || path.Clean(label) != label || label == "." {
		return false
	}
	for _, part := range strings.Split(label, "/") {
		if part == ".." {
			return false
		}
	}
	return true
}

type importReadCloser struct {
	io.Reader
	close func() error
}

func (r *importReadCloser) Close() error { return r.close() }
func openImportFile(filename string) (io.ReadCloser, error) {
	info, err := os.Lstat(filename)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("import requires a regular file")
	}
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	current, err := file.Stat()
	if err != nil || !os.SameFile(info, current) {
		file.Close()
		return nil, fmt.Errorf("file changed while opening")
	}
	if !strings.HasSuffix(strings.ToLower(filename), ".gz") {
		return file, nil
	}
	reader, err := gzip.NewReader(file)
	if err != nil {
		file.Close()
		return nil, err
	}
	return &importReadCloser{Reader: reader, close: func() error { return errors.Join(reader.Close(), file.Close()) }}, nil
}

func preflightImportFile(ctx context.Context, file *importLocalFile, remaining int64) error {
	file.blocks = nil
	file.EncodedBytes = 0
	file.DecodedBytes = 0
	err := walkImportBlocks(ctx, file.filename, func(block importBlock, _ []byte) error {
		if int64(len(file.blocks)) >= remaining {
			return fmt.Errorf("import supports at most %d blocks (512 GiB decoded)", importMaxBlocks)
		}
		file.blocks = append(file.blocks, block)
		file.EncodedBytes += block.EncodedBytes
		file.DecodedBytes += block.DecodedBytes
		return nil
	})
	if err != nil {
		return err
	}
	file.BlockCount = int64(len(file.blocks))
	digest := sha256.New()
	if err = writeImportString(digest, "porcupine-import-blocks-v1"); err != nil {
		return err
	}
	if err = writeImportUint(digest, file.BlockCount); err != nil {
		return err
	}
	for _, block := range file.blocks {
		if err = writeImportBlock(digest, block); err != nil {
			return err
		}
	}
	file.BlocksSHA256 = hex.EncodeToString(digest.Sum(nil))
	return nil
}
func walkImportBlocks(ctx context.Context, filename string, visit func(importBlock, []byte) error) error {
	reader, err := openImportFile(filename)
	if err != nil {
		return err
	}
	defer reader.Close()
	decoded := make([]byte, importBlockBytes)
	checked := importIntegrityReader{reader}
	for ordinal := int64(0); ; ordinal++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n, readErr := io.ReadFull(checked, decoded)
		if readErr != nil && readErr != io.EOF && readErr != io.ErrUnexpectedEOF {
			return readErr
		}
		if n == 0 {
			return nil
		}
		block, encoded, err := encodeImportBlock(ordinal, decoded[:n])
		if err != nil {
			return err
		}
		if err = visit(block, encoded); err != nil {
			return err
		}
		if readErr != nil {
			return nil
		}
	}
}

// Keep decoder truncation distinct from io.ReadFull's ordinary short final block.
type importIntegrityReader struct{ io.Reader }

func (r importIntegrityReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err != nil && err != io.EOF {
		err = fmt.Errorf("read source: %w", err)
	}
	return n, err
}

func encodeImportBlock(ordinal int64, decoded []byte) (importBlock, []byte, error) {
	var buffer bytes.Buffer
	writer, err := gzip.NewWriterLevel(&buffer, gzip.BestSpeed)
	if err != nil {
		return importBlock{}, nil, err
	}
	writer.Header.OS = 255
	if _, err = writer.Write(decoded); err != nil {
		return importBlock{}, nil, err
	}
	if err = writer.Close(); err != nil {
		return importBlock{}, nil, err
	}
	if buffer.Len() > importMaxEncodedBlockBytes {
		return importBlock{}, nil, fmt.Errorf("encoded source block exceeds 9 MiB")
	}
	encoded := buffer.Bytes()
	return importBlock{ordinal, "gzip", int64(len(encoded)), int64(len(decoded)), importSHA256(encoded), importSHA256(decoded)}, encoded, nil
}
func importSHA256(value []byte) string {
	digest := sha256.Sum256(value)
	return hex.EncodeToString(digest[:])
}
func manifestForImportFiles(format string, files []importLocalFile) importManifest {
	manifest := importManifest{FramingVersion: 1, Codec: importCodec, Format: format, Files: make([]importFileSpec, 0, len(files))}
	for _, file := range files {
		manifest.Files = append(manifest.Files, file.importFileSpec)
	}
	return manifest
}
func writeImportUint(w io.Writer, value int64) error {
	if value < 0 {
		return fmt.Errorf("negative import descriptor integer")
	}
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], uint64(value))
	_, err := w.Write(encoded[:])
	return err
}
func writeImportString(w io.Writer, value string) error {
	if !utf8.ValidString(value) {
		return fmt.Errorf("import string is not UTF-8")
	}
	if err := writeImportUint(w, int64(len(value))); err != nil {
		return err
	}
	_, err := io.WriteString(w, value)
	return err
}
func writeImportBlock(w io.Writer, block importBlock) error {
	if err := writeImportUint(w, block.Ordinal); err != nil {
		return err
	}
	if err := writeImportString(w, block.Encoding); err != nil {
		return err
	}
	if err := writeImportUint(w, block.EncodedBytes); err != nil {
		return err
	}
	if err := writeImportUint(w, block.DecodedBytes); err != nil {
		return err
	}
	if err := writeImportString(w, block.EncodedSHA256); err != nil {
		return err
	}
	return writeImportString(w, block.DecodedSHA256)
}
func writeImportManifest(w io.Writer, manifest importManifest) error {
	if err := writeImportString(w, "porcupine-import-source-v1"); err != nil {
		return err
	}
	if err := writeImportUint(w, int64(manifest.FramingVersion)); err != nil {
		return err
	}
	if err := writeImportString(w, manifest.Codec); err != nil {
		return err
	}
	if err := writeImportString(w, manifest.Format); err != nil {
		return err
	}
	if err := writeImportUint(w, int64(len(manifest.Files))); err != nil {
		return err
	}
	for _, file := range manifest.Files {
		if err := writeImportString(w, file.Path); err != nil {
			return err
		}
		if err := writeImportString(w, file.Kind); err != nil {
			return err
		}
		for _, n := range []int64{file.EncodedBytes, file.DecodedBytes, file.BlockCount} {
			if err := writeImportUint(w, n); err != nil {
				return err
			}
		}
		if err := writeImportString(w, file.BlocksSHA256); err != nil {
			return err
		}
	}
	return nil
}
func importManifestDigest(manifest importManifest) (string, error) {
	digest := sha256.New()
	if err := writeImportManifest(digest, manifest); err != nil {
		return "", err
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}
