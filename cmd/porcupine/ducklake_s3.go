package main

import (
	"errors"
	"strconv"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

var lakeS3Environment = []string{"BUCKET", "PREFIX", "REGION", "ENDPOINT", "ACCESS_KEY_ID", "SECRET_ACCESS_KEY", "SESSION_TOKEN", "PATH_STYLE", "CA_CERT_FILE", "REQUEST_TIMEOUT_SECONDS"}

func (s settings) duckLakeS3Configuration() (*lakeapi.DuckLakeS3Config, error) {
	return s.lakeS3Configuration("PORCUPINE_DUCKLAKE_S3_", "analytical")
}

func (s settings) lakeS3Configuration(prefix, name string) (*lakeapi.DuckLakeS3Config, error) {
	configured := false
	for _, suffix := range lakeS3Environment {
		if s.get(prefix+suffix) != "" {
			configured = true
		}
	}
	if !configured {
		return nil, nil
	}
	c := &lakeapi.DuckLakeS3Config{
		Bucket: s.get(prefix + "BUCKET"), Prefix: s.get(prefix + "PREFIX"), Region: s.get(prefix + "REGION"),
		Endpoint: s.get(prefix + "ENDPOINT"), CACertFile: s.get(prefix + "CA_CERT_FILE"),
		AccessKeyID: s.get(prefix + "ACCESS_KEY_ID"), SecretAccessKey: s.get(prefix + "SECRET_ACCESS_KEY"),
		SessionToken: s.get(prefix + "SESSION_TOKEN"),
	}
	if c.Bucket == "" || c.Prefix == "" || c.Region == "" {
		return nil, errors.New(name + " S3 requires " + prefix + "BUCKET, PREFIX and REGION")
	}
	if raw := s.get(prefix + "PATH_STYLE"); raw != "" {
		value, err := strconv.ParseBool(raw)
		if err != nil {
			return nil, errors.New("invalid " + prefix + "PATH_STYLE")
		}
		c.UsePathStyle = value
	}
	requestTimeout, err := s.analyticsInteger(prefix+"REQUEST_TIMEOUT_SECONDS", 0, 1, 30)
	if err != nil {
		return nil, err
	}
	c.RequestTimeoutSeconds = requestTimeout
	return c, nil
}

func analyticsHTTPWriteTimeout(lake *lakeapi.DuckLakeConfig) time.Duration {
	timeout := 30 * time.Second
	if lake != nil && lake.S3 != nil {
		requestTimeout := lake.S3.RequestTimeoutSeconds
		if requestTimeout == 0 {
			requestTimeout = 5
		}
		timeout = max(timeout, time.Duration(15+requestTimeout)*time.Second)
	}
	if lake != nil && lake.PostgresURL != "" {
		metadataTimeout := lake.MetadataTimeoutSeconds
		if metadataTimeout == 0 {
			metadataTimeout = 10
		}
		timeout += time.Duration(metadataTimeout) * time.Second
	}
	return timeout
}
