package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type importClient struct {
	origin string
	apiKey string
	client *http.Client
}
type importHTTPError struct {
	status int
	delay  time.Duration
	err    error
}

func (e *importHTTPError) Error() string { return e.err.Error() }
func (i *importClient) call(ctx context.Context, id string, parameters map[string]string, headers map[string]string, body []byte, result any) error {
	return i.callQuery(ctx, id, parameters, nil, headers, body, result)
}
func (i *importClient) callQuery(ctx context.Context, id string, parameters map[string]string, query url.Values, headers map[string]string, body []byte, result any) error {
	var op operation
	for _, candidate := range operations {
		if candidate.ID == id {
			op = candidate
			break
		}
	}
	if op.ID == "" {
		return fmt.Errorf("unknown API operation %s", id)
	}
	path := op.Path
	for key, value := range parameters {
		if !importPathSegment(value) {
			return fmt.Errorf("invalid import path parameter")
		}
		path = strings.ReplaceAll(path, "{"+key+"}", url.PathEscape(value))
	}
	if strings.Contains(path, "{") {
		return fmt.Errorf("missing import path parameter")
	}
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	var last error
	for attempt := 0; attempt < 8; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		token := i.apiKey
		var err error
		if token == "" {
			token, err = accessToken(ctx, i.origin)
			if err != nil {
				return err
			}
		}
		req, err := http.NewRequestWithContext(ctx, op.Method, i.origin+path, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Accept", "application/json")
		if len(body) > 0 {
			req.Header.Set("Content-Type", op.ContentType)
		}
		for name, value := range headers {
			req.Header.Set(name, value)
		}
		response, err := i.client.Do(req)
		delay := min(time.Duration(1<<attempt)*200*time.Millisecond, 5*time.Second)
		if err == nil {
			if response.StatusCode >= 200 && response.StatusCode < 300 {
				raw, readErr := io.ReadAll(io.LimitReader(response.Body, 8<<20+1))
				response.Body.Close()
				if readErr == nil && len(raw) <= 8<<20 {
					if err := json.Unmarshal(raw, result); err != nil {
						return fmt.Errorf("invalid import response")
					}
					return nil
				}
				err = fmt.Errorf("incomplete or oversized import response")
			} else {
				failure := &importHTTPError{status: response.StatusCode, err: responseError(op, response, req.Header.Get("Authorization"))}
				if seconds, e := strconv.Atoi(response.Header.Get("Retry-After")); e == nil && seconds > 0 {
					failure.delay = time.Duration(seconds) * time.Second
				}
				response.Body.Close()
				if failure.status != 408 && failure.status != 429 && failure.status != 500 && failure.status != 502 && failure.status != 503 && failure.status != 504 {
					return failure
				}
				if failure.delay > 30*time.Second {
					return failure
				}
				if failure.delay > delay {
					delay = failure.delay
				}
				err = failure
			}
		}
		last = err
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt == 7 {
			break
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return last
}

type importBlockPage struct {
	Blocks    []importBlock `json:"blocks"`
	NextAfter *int64        `json:"next_after,omitempty"`
}

func (i *importClient) uploadedBlocks(ctx context.Context, parameters map[string]string, local importLocalFile) (map[int64]importBlock, error) {
	blocks := make(map[int64]importBlock)
	after := int64(-1)
	for {
		var page importBlockPage
		if err := i.callQuery(ctx, "list-import-blocks", parameters, url.Values{"after": {strconv.FormatInt(after, 10)}, "limit": {"1000"}}, nil, nil, &page); err != nil {
			return nil, err
		}
		if len(page.Blocks) > 1000 {
			return nil, fmt.Errorf("server returned an oversized import block page")
		}
		previous := after
		for _, block := range page.Blocks {
			if block.Ordinal <= previous || block.Ordinal >= int64(len(local.blocks)) {
				return nil, fmt.Errorf("server returned an invalid source block ordinal")
			}
			if block != local.blocks[block.Ordinal] {
				return nil, fmt.Errorf("server source block %d conflicts with local descriptor", block.Ordinal)
			}
			blocks[block.Ordinal] = block
			previous = block.Ordinal
		}
		if page.NextAfter == nil {
			return blocks, nil
		}
		if len(page.Blocks) == 0 || *page.NextAfter != previous || *page.NextAfter <= after {
			return nil, fmt.Errorf("server returned an invalid source block page cursor")
		}
		after = *page.NextAfter
	}
}
func (i *importClient) upload(ctx context.Context, output io.Writer, parameters map[string]string, local importLocalFile, file importFileProgress) error {
	parameters["file_id"] = file.ID
	defer delete(parameters, "file_id")
	uploaded, err := i.uploadedBlocks(ctx, parameters, local)
	if err != nil {
		return err
	}
	seen := int64(0)
	err = walkImportBlocks(ctx, local.filename, func(block importBlock, encoded []byte) error {
		if block.Ordinal >= int64(len(local.blocks)) || block != local.blocks[block.Ordinal] {
			return fmt.Errorf("local source changed after preflight")
		}
		seen++
		if _, ok := uploaded[block.Ordinal]; ok {
			return nil
		}
		parameters["ordinal"] = strconv.FormatInt(block.Ordinal, 10)
		defer delete(parameters, "ordinal")
		headers := map[string]string{
			"Content-Type":            "application/octet-stream",
			"X-Import-Encoding":       block.Encoding,
			"X-Import-Encoded-Bytes":  strconv.FormatInt(block.EncodedBytes, 10),
			"X-Import-Decoded-Bytes":  strconv.FormatInt(block.DecodedBytes, 10),
			"X-Import-Encoded-SHA256": block.EncodedSHA256,
			"X-Import-Decoded-SHA256": block.DecodedSHA256,
		}
		var response struct {
			Block importBlock `json:"block"`
		}
		if err := i.call(ctx, "put-import-block", parameters, headers, encoded, &response); err != nil {
			return err
		}
		if response.Block != block {
			return fmt.Errorf("server acknowledgement differs from the submitted block; resume to reload authoritative descriptors")
		}
		fmt.Fprintf(output, "%q: uploaded block %d/%d (%d encoded bytes); event acceptance is pending.\n", local.Path, block.Ordinal+1, local.BlockCount, block.EncodedBytes)
		return nil
	})
	if err != nil {
		return err
	}
	if seen != local.BlockCount {
		return fmt.Errorf("local source became shorter after preflight")
	}
	return nil
}
func (i *importClient) wait(ctx context.Context, parameters map[string]string, job *importJob, until string, timeout time.Duration) error {
	if err := validateImportWait(until, timeout); err != nil {
		return err
	}
	wait, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		switch job.State {
		case "cancelled", "failed", "expired":
			return fmt.Errorf("import %s is %s; accepted=%d; inspect import status", job.ID, job.State, job.Counts.Accepted)
		}
		if until == "uploaded" && job.Source.Complete && job.State != "uploading" {
			return nil
		}
		if until == "delivered" && job.Processing.Complete && job.Delivery != nil && job.Delivery.Ready && job.Delivery.Pending == 0 {
			return nil
		}
		if until == "delivered" && job.Processing.Complete && job.Delivery != nil && !job.Delivery.Enabled {
			return fmt.Errorf("import %s processed; analytical storage is not configured; inspect import status for acceptance counts", job.ID)
		}
		if until == "delivered" && job.Delivery != nil && job.Delivery.Quarantined > 0 {
			return fmt.Errorf("import %s delivery is blocked by quarantined events; the job was not cancelled", job.ID)
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-wait.Done():
			timer.Stop()
			return importWaitError(job, until, wait.Err())
		case <-timer.C:
		}
		var next importJob
		if err := i.call(wait, "get-import", parameters, nil, nil, &next); err != nil {
			if wait.Err() != nil {
				return importWaitError(job, until, wait.Err())
			}
			return fmt.Errorf("import %s status unavailable; the job was not cancelled: %w", job.ID, err)
		}
		if next.ID != parameters["import_id"] || next.Project != parameters["id"] {
			return fmt.Errorf("server returned a different import job")
		}
		*job = next
	}
}
func importWaitError(job *importJob, until string, err error) error {
	return fmt.Errorf("import %s wait for %s stopped (state=%s, wait_reason=%s, uploaded=%d bytes, processed=%d rows, accepted=%d); the job was not cancelled; use import wait %s --project %s: %w", job.ID, until, job.State, job.WaitReason, job.Source.UploadedEncodedBytes, job.Processing.Rows, job.Counts.Accepted, job.ID, job.Project, err)
}
