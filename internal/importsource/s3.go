package importsource

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/olup/porcupine/internal/s3client"
)

type S3Config struct {
	Region, Bucket, Prefix, Endpoint                       string
	AccessKeyID, SecretAccessKey, SessionToken, CACertFile string
	UsePathStyle                                           bool
}
type S3 struct {
	client             *s3.Client
	transport          *http.Transport
	bucket, prefix, id string
}

func NewS3(ctx context.Context, c S3Config) (*S3, error) {
	c.Prefix = strings.TrimSuffix(c.Prefix, "/")
	if c.Region == "" || c.Bucket == "" || strings.ContainsAny(c.Bucket, "/\\\x00") || c.Prefix == "" || len(c.Prefix) > 400 || path.Clean(c.Prefix) != c.Prefix || strings.HasPrefix(c.Prefix, "/") || strings.ContainsAny(c.Prefix, "\\\x00") {
		return nil, ErrInvalid
	}
	for _, p := range strings.Split(c.Prefix, "/") {
		if p == "." || p == ".." {
			return nil, ErrInvalid
		}
	}
	if (c.AccessKeyID == "") != (c.SecretAccessKey == "") || c.SessionToken != "" && c.AccessKeyID == "" {
		return nil, ErrInvalid
	}
	if c.Endpoint != "" {
		u, err := url.Parse(c.Endpoint)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" {
			return nil, ErrInvalid
		}
		ip := net.ParseIP(u.Hostname())
		local := u.Hostname() == "localhost" || u.Hostname() == "minio" || strings.HasSuffix(u.Hostname(), ".internal") || strings.HasSuffix(u.Hostname(), ".local") || ip != nil && (ip.IsPrivate() || ip.IsLoopback())
		if u.Scheme != "https" && (u.Scheme != "http" || !local) {
			return nil, ErrInvalid
		}
	}
	client, transport, err := s3client.New(ctx, s3client.Config{Region: c.Region, Endpoint: c.Endpoint, AccessKeyID: c.AccessKeyID, SecretAccessKey: c.SecretAccessKey, SessionToken: c.SessionToken, UsePathStyle: c.UsePathStyle, CACertFile: c.CACertFile, Timeout: 60 * time.Second, ResponseBytes: 2 << 20, GetResponseBytes: MaxEncodedBytes + 1})
	if err != nil {
		return nil, storageError(ctx)
	}
	return &S3{client: client, transport: transport, bucket: c.Bucket, prefix: c.Prefix + "/", id: "s3:" + namespace(c.Endpoint, c.Region, c.Bucket, c.Prefix)}, nil
}
func (s *S3) ID() string   { return s.id }
func (s *S3) Close() error { s.transport.CloseIdleConnections(); return nil }

func (s *S3) PutImmutable(ctx context.Context, w Write, body io.Reader) (Ref, error) {
	ref, err := writeRef(w)
	if err != nil || body == nil {
		return Ref{}, ErrInvalid
	}
	r := newVerifiedReader(ctx, body, ref.Bytes)
	digest, _ := hex.DecodeString(ref.SHA256)
	out, putErr := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + ref.Key), Body: io.LimitReader(r, ref.Bytes), ContentLength: aws.Int64(ref.Bytes), ContentType: aws.String("application/octet-stream"), IfNoneMatch: aws.String("*"), ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(digest)),
	}, func(o *s3.Options) {
		// One network attempt: this reader cannot rewind, and intent-based caller
		// retries must verify bytes even when S3's successful response was lost.
		o.Retryer = retry.NewStandard(func(o *retry.StandardOptions) { o.MaxAttempts = 1 })
		o.APIOptions = append(o.APIOptions, v4.SwapComputePayloadSHA256ForUnsignedPayloadMiddleware)
	})
	// Content-Length limits the network body, not the incoming body. Always
	// inspect the bounded remainder to reject an extra byte or a truncated PUT.
	if err = r.finish(ref); err != nil {
		return Ref{}, err
	}
	if putErr == nil {
		ref.VersionID = aws.ToString(out.VersionId)
		return ref, nil
	}
	if s3Code(putErr, "PreconditionFailed", "ConditionalRequestConflict") {
		return s.existing(ctx, w.Scope, ref)
	}
	return Ref{}, storageError(ctx)
}

func (s *S3) existing(ctx context.Context, scope Scope, ref Ref) (Ref, error) {
	out, err := s.get(ctx, scope, ref)
	if err != nil {
		return Ref{}, err
	}
	defer out.Body.Close()
	if err = newVerifiedReader(ctx, out.Body, ref.Bytes).finish(ref); err != nil {
		return Ref{}, ErrConflict
	}
	ref.VersionID = aws.ToString(out.VersionId)
	return ref, nil
}
func (s *S3) get(ctx context.Context, scope Scope, ref Ref) (*s3.GetObjectOutput, error) {
	if err := validateRef(scope, ref); err != nil {
		return nil, err
	}
	in := &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + ref.Key)}
	if ref.VersionID != "" {
		in.VersionId = aws.String(ref.VersionID)
	}
	out, err := s.client.GetObject(ctx, in)
	if s3Code(err, "NoSuchKey", "NoSuchVersion", "NotFound") {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, storageError(ctx)
	}
	if out.Body == nil || out.ContentLength == nil || aws.ToInt64(out.ContentLength) != ref.Bytes || ref.VersionID != "" && aws.ToString(out.VersionId) != ref.VersionID {
		if out.Body != nil {
			_ = out.Body.Close()
		}
		return nil, ErrIntegrity
	}
	return out, nil
}
func (s *S3) Open(ctx context.Context, scope Scope, ref Ref) (io.ReadCloser, error) {
	out, err := s.get(ctx, scope, ref)
	if err != nil {
		return nil, err
	}
	return out.Body, nil
}

type inventoryCursor struct{ Scope, Phase, Key, Marker string }

func (s *S3) Inventory(ctx context.Context, scope Scope, after string) (Page, error) {
	prefix, err := scopeKey(scope)
	if err != nil {
		return Page{}, err
	}
	return s.inventory(ctx, scope, prefix, after)
}
func (s *S3) InventoryIntent(ctx context.Context, scope Scope, intentID, after string) (Page, error) {
	prefix, err := intentKey(scope, intentID)
	if err != nil {
		return Page{}, err
	}
	return s.inventory(ctx, scope, prefix, after)
}
func (s *S3) inventory(ctx context.Context, scope Scope, prefix, after string) (Page, error) {
	c := inventoryCursor{Scope: prefix, Phase: "versions"}
	if after != "" {
		if len(after) > 8192 {
			return Page{}, ErrInvalid
		}
		data, err := base64.RawURLEncoding.DecodeString(after)
		if err != nil || json.Unmarshal(data, &c) != nil || c.Scope != prefix || c.Phase != "versions" && c.Phase != "uploads" {
			return Page{}, ErrInvalid
		}
		if c.Key != "" {
			if _, err = ownedKey(scope, strings.TrimPrefix(c.Key, s.prefix), false); err != nil || !strings.HasPrefix(c.Key, s.prefix+prefix) {
				return Page{}, ErrInvalid
			}
		}
	}
	page := Page{}
	if c.Phase == "versions" {
		in := &s3.ListObjectVersionsInput{Bucket: aws.String(s.bucket), Prefix: aws.String(s.prefix + prefix), MaxKeys: aws.Int32(pageSize)}
		if c.Key != "" {
			in.KeyMarker = aws.String(c.Key)
		}
		if c.Marker != "" {
			in.VersionIdMarker = aws.String(c.Marker)
		}
		out, err := s.client.ListObjectVersions(ctx, in)
		if err != nil {
			return Page{}, storageError(ctx)
		}
		if len(out.Versions)+len(out.DeleteMarkers) > pageSize {
			return Page{}, ErrStorage
		}
		for _, v := range out.Versions {
			ref, err := s.inventoryRef(scope, prefix, aws.ToString(v.Key), aws.ToString(v.VersionId))
			if err != nil {
				return Page{}, err
			}
			// Report physical size for quota/cleanup even if an interrupted or
			// externally-corrupted write differs from the intended key digest.
			ref.Bytes = aws.ToInt64(v.Size)
			page.Artifacts = append(page.Artifacts, Artifact{Ref: ref})
		}
		for _, v := range out.DeleteMarkers {
			ref, err := s.inventoryRef(scope, prefix, aws.ToString(v.Key), aws.ToString(v.VersionId))
			if err != nil {
				return Page{}, err
			}
			ref.Bytes = 0
			page.Artifacts = append(page.Artifacts, Artifact{Ref: ref})
		}
		if aws.ToBool(out.IsTruncated) {
			c.Key = aws.ToString(out.NextKeyMarker)
			c.Marker = aws.ToString(out.NextVersionIdMarker)
			if c.Key == "" {
				return Page{}, ErrStorage
			}
		} else {
			c = inventoryCursor{Scope: prefix, Phase: "uploads"}
		}
		page.Next = encodeCursor(c)
		return page, nil
	}
	in := &s3.ListMultipartUploadsInput{Bucket: aws.String(s.bucket), Prefix: aws.String(s.prefix + prefix), MaxUploads: aws.Int32(pageSize)}
	if c.Key != "" {
		in.KeyMarker = aws.String(c.Key)
	}
	if c.Marker != "" {
		in.UploadIdMarker = aws.String(c.Marker)
	}
	out, err := s.client.ListMultipartUploads(ctx, in)
	if err != nil {
		return Page{}, storageError(ctx)
	}
	if len(out.Uploads) > pageSize {
		return Page{}, ErrStorage
	}
	for _, u := range out.Uploads {
		ref, err := s.inventoryRef(scope, prefix, aws.ToString(u.Key), "")
		if err != nil || aws.ToString(u.UploadId) == "" {
			return Page{}, ErrInvalid
		}
		ref.Bytes = 0
		page.Artifacts = append(page.Artifacts, Artifact{Ref: ref, UploadID: aws.ToString(u.UploadId)})
	}
	if aws.ToBool(out.IsTruncated) {
		c.Key = aws.ToString(out.NextKeyMarker)
		c.Marker = aws.ToString(out.NextUploadIdMarker)
		if c.Key == "" || c.Marker == "" {
			return Page{}, ErrStorage
		}
		page.Next = encodeCursor(c)
	}
	return page, nil
}
func encodeCursor(c inventoryCursor) string {
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}
func (s *S3) inventoryRef(scope Scope, prefix, key, version string) (Ref, error) {
	if !strings.HasPrefix(key, s.prefix+prefix) {
		return Ref{}, ErrInvalid
	}
	ref, err := ownedKey(scope, strings.TrimPrefix(key, s.prefix), false)
	if err != nil {
		return Ref{}, err
	}
	ref.VersionID = version
	return ref, nil
}
func (s *S3) Delete(ctx context.Context, scope Scope, a Artifact) error {
	if _, err := ownedKey(scope, a.Ref.Key, false); err != nil {
		return err
	}
	if a.UploadID != "" {
		if a.Ref.VersionID != "" {
			return ErrInvalid
		}
		_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + a.Ref.Key), UploadId: aws.String(a.UploadID)})
		if err != nil && !s3Code(err, "NoSuchUpload") {
			return storageError(ctx)
		}
		return nil
	}
	in := &s3.DeleteObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + a.Ref.Key)}
	if a.Ref.VersionID != "" {
		in.VersionId = aws.String(a.Ref.VersionID)
	} else {
		// Explicit null version is idempotent and never manufactures a delete
		// marker if bucket versioning is enabled after an unversioned write.
		in.VersionId = aws.String("null")
	}
	_, err := s.client.DeleteObject(ctx, in)
	if err != nil && !s3Code(err, "NoSuchKey", "NoSuchVersion", "NotFound") {
		return storageError(ctx)
	}
	return nil
}
func s3Code(err error, codes ...string) bool {
	var api smithy.APIError
	if !errors.As(err, &api) {
		return false
	}
	for _, code := range codes {
		if api.ErrorCode() == code {
			return true
		}
	}
	return false
}
