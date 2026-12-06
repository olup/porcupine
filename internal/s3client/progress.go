package s3client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// ReadProgressOption applies to one analytical GET or HEAD operation. Each
// SDK attempt has a bounded header wait and body read inactivity, rather than
// a fixed deadline for the complete transfer. Transport-specific connect and
// response-header limits still apply.
func ReadProgressOption(timeout time.Duration) func(*s3.Options) {
	return func(o *s3.Options) {
		if client, ok := o.HTTPClient.(*http.Client); ok && timeout > 0 {
			copy := *client
			copy.Timeout = 0
			o.HTTPClient = progressReadClient{client: &copy, timeout: timeout}
		}
	}
}

type progressReadClient struct {
	client  *http.Client
	timeout time.Duration
}

func (c progressReadClient) Do(req *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancelCause(req.Context())
	watch := readProgress{ctx: ctx, cancel: cancel, timeout: c.timeout}
	stop := watch.start()
	response, err := c.client.Do(req.WithContext(ctx))
	stop()
	if err == nil && ctx.Err() != nil {
		if response.Body != nil {
			_ = response.Body.Close()
		}
		err = ctx.Err()
	}
	if err != nil {
		err = watch.err(err)
		cancel(context.Canceled)
		return nil, err
	}
	if response.Body == nil {
		cancel(context.Canceled)
	} else {
		response.Body = &progressBody{ReadCloser: response.Body, watch: watch}
	}
	return response, nil
}

type readProgress struct {
	ctx     context.Context
	cancel  context.CancelCauseFunc
	timeout time.Duration
}

// Wait for a concurrently firing timeout before starting the next phase, so
// a stale header/read timer cannot cancel a later read with fresh progress.
func (w readProgress) start() func() {
	fired := make(chan struct{})
	timer := time.AfterFunc(w.timeout, func() {
		w.cancel(context.DeadlineExceeded)
		close(fired)
	})
	return func() {
		if !timer.Stop() {
			<-fired
		}
	}
}

func (w readProgress) err(err error) error {
	if errors.Is(context.Cause(w.ctx), context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return err
}

type progressBody struct {
	io.ReadCloser
	watch readProgress
}

func (b *progressBody) Read(p []byte) (int, error) {
	// Time spent by the consumer processing a previous chunk is not S3
	// inactivity. Only time spent blocked awaiting data counts.
	stop := b.watch.start()
	n, err := b.ReadCloser.Read(p)
	for len(p) > 0 && n == 0 && err == nil && b.watch.ctx.Err() == nil {
		n, err = b.ReadCloser.Read(p)
	}
	stop()
	if err == nil && b.watch.ctx.Err() != nil {
		err = b.watch.ctx.Err()
	}
	err = b.watch.err(err)
	if err != nil {
		b.watch.cancel(context.Canceled)
	}
	return n, err
}

func (b *progressBody) Close() error {
	b.watch.cancel(context.Canceled)
	return b.ReadCloser.Close()
}
