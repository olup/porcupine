package s3client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestReadProgressAllowsTransferLongerThanTimeout(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "5")
		for i := 0; i < 5; i++ {
			if i > 0 {
				time.Sleep(60 * time.Millisecond)
			}
			_, _ = w.Write([]byte("x"))
			w.(http.Flusher).Flush()
		}
	}))
	defer server.Close()
	c, transport, err := New(t.Context(), Config{
		Region: "us-east-1", Endpoint: server.URL, UsePathStyle: true, AccessKeyID: "key", SecretAccessKey: "secret",
		Timeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer transport.CloseIdleConnections()
	o, err := c.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String("object")}, ReadProgressOption(180*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer o.Body.Close()
	body, err := io.ReadAll(o.Body)
	if err != nil || string(body) != "xxxxx" {
		t.Fatalf("progressing transfer = %q, error %v", body, err)
	}
	if c.Options().HTTPClient.(*http.Client).Timeout != 100*time.Millisecond {
		t.Fatal("operation changed underlying client timeout")
	}
}

func TestReadProgressBoundsHeadersAndBodyIdle(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		headers        bool
		firstByte      bool
		parentDeadline bool
	}{
		{name: "headers"},
		{name: "first-byte", headers: true},
		{name: "body", headers: true, firstByte: true},
		{name: "parent", headers: true, firstByte: true, parentDeadline: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if tc.headers {
					w.Header().Set("Content-Length", "2")
					if tc.firstByte {
						_, _ = w.Write([]byte("x"))
					}
					w.(http.Flusher).Flush()
				}
				<-r.Context().Done()
			}))
			defer server.Close()
			client, transport, err := New(t.Context(), Config{
				Region: "us-east-1", Endpoint: server.URL, UsePathStyle: true, AccessKeyID: "key", SecretAccessKey: "secret",
				Timeout: 3 * time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer transport.CloseIdleConnections()
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			if tc.parentDeadline {
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, 75*time.Millisecond)
				defer stop()
			}
			o, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String("object")}, ReadProgressOption(200*time.Millisecond))
			if err == nil {
				defer o.Body.Close()
				_, err = io.ReadAll(o.Body)
			}
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("timeout error = %v", err)
			}
			if !tc.parentDeadline && ctx.Err() != nil {
				t.Fatal("outer context expired before the read timeout")
			}
			if calls.Load() < 1 || calls.Load() > 3 {
				t.Fatalf("SDK request attempts = %d", calls.Load())
			}
		})
	}
}
