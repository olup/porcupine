# Import protocol vectors

These synthetic fixtures use the canonical binary encoding in
`docs/design/async-import-contracts.md`. Integers are unsigned 64-bit big-endian;
strings are a byte length followed by UTF-8 bytes without Unicode normalization.
SHA-256 strings are lowercase hexadecimal. File ordering is persons first, then
events, then path byte order.

`vectors.json` contains block descriptors, their decoded and encoded bytes, their
canonical descriptor bytes, and source manifests with expected hashes. The
separate `.hex` files contain identical bytes for simple non-Go consumers.
`valid: false` marks valid descriptors whose bytes must fail gzip validation.
The two bad gzip vectors append a second member or garbage and recompute the
encoded digest, so checking only the encoded digest cannot pass this suite.

The `recipes` section specifies an exact 8 MiB final block without storing an
8 MiB fixture. Repeat `decoded_byte` exactly `decoded_bytes` times, encode with
the fixed codec and compare the resulting descriptor. No extra empty block is
emitted at that boundary. The empty-file manifest has zero blocks and hashes the
canonical empty descriptor sequence. The UTF-8 payload has no final newline and
contains escaped quotes. The Unicode manifest contains both composed `é.jsonl`
and decomposed `é.jsonl`, which are distinct labels, plus `é/東京.jsonl`.

Regenerate from the repository root with Go **1.26.11**:

```sh
go run ./testdata/import-protocol/generate.go
```

The generator refuses a different Go runtime. Codec
`gzip-go1.26.11-best-speed-v1` uses gzip BestSpeed, zero ModTime, empty optional
header fields, OS 255 and one independent member per source block. Consumers of
canonical hashes do not need to reproduce compression; they can verify the
included encoded bytes. The CLI's compression tests must reproduce those bytes
before using this codec identifier.
