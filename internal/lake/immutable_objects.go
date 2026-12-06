package lake

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func describeImmutableObject(prefix string, body []byte) ImmutableObjectRef {
	digest := sha256.Sum256(body)
	hash := hex.EncodeToString(digest[:])
	return ImmutableObjectRef{Key: prefix + hash + ".json", SHA256: hash, Bytes: int64(len(body))}
}

func validImmutableObjectRef(ref ImmutableObjectRef, maxBytes int64) bool {
	digest, err := hex.DecodeString(ref.SHA256)
	return len(ref.VersionID) <= 1024 && err == nil && len(digest) == sha256.Size && ref.Bytes > 0 && ref.Bytes <= maxBytes
}

// putImmutableObject requires a content address freshly described by a caller
// that has validated the namespace and body bounds.
func (s *DuckLakeObjectStore) putImmutableObject(ctx context.Context, ref ImmutableObjectRef, body []byte, description string, sendChecksum bool) (ImmutableObjectRef, error) {
	input := &s3.PutObjectInput{
		Bucket:        aws.String(s.Config.Bucket),
		Key:           aws.String(ref.Key),
		Body:          bytes.NewReader(body),
		ContentLength: aws.Int64(int64(len(body))),
		ContentType:   aws.String("application/json"),
		IfNoneMatch:   aws.String("*"),
	}
	if sendChecksum {
		// Effect uploads require S3 to check the content-addressed digest.
		digest, _ := hex.DecodeString(ref.SHA256)
		input.ChecksumSHA256 = aws.String(base64.StdEncoding.EncodeToString(digest))
	}
	out, putErr := s.client.PutObject(ctx, input)
	if putErr == nil {
		ref.VersionID = aws.ToString(out.VersionId)
		if len(ref.VersionID) > 1024 {
			return ImmutableObjectRef{}, errors.New(description + " version identifier exceeds bound")
		}
		return ref, nil
	}
	// A lost successful response or an immutable-key collision is resolved by
	// reading the same content address, never by replacing its bytes.
	existing, version, readErr := s.readImmutableObject(ctx, ref, description)
	if readErr == nil && bytes.Equal(existing, body) {
		ref.VersionID = version
		return ref, nil
	}
	return ImmutableObjectRef{}, analyticalS3Error(ctx)
}

// readImmutableObject requires the caller to validate the reference's scope and bounds.
func (s *DuckLakeObjectStore) readImmutableObject(ctx context.Context, ref ImmutableObjectRef, description string) ([]byte, string, error) {
	input := &s3.GetObjectInput{Bucket: aws.String(s.Config.Bucket), Key: aws.String(ref.Key)}
	if ref.VersionID != "" {
		input.VersionId = aws.String(ref.VersionID)
	}
	out, err := s.client.GetObject(ctx, input)
	if err != nil {
		return nil, "", analyticalS3Error(ctx)
	}
	defer out.Body.Close()
	version := aws.ToString(out.VersionId)
	if ref.VersionID != "" && version != ref.VersionID {
		return nil, "", errors.New(description + " version pin mismatch")
	}
	raw, err := io.ReadAll(io.LimitReader(out.Body, ref.Bytes+1))
	if err != nil || int64(len(raw)) != ref.Bytes {
		return nil, "", errors.New(description + " object size mismatch")
	}
	actual := sha256.Sum256(raw)
	if hex.EncodeToString(actual[:]) != ref.SHA256 {
		return nil, "", errors.New(description + " object checksum mismatch")
	}
	return raw, version, nil
}
