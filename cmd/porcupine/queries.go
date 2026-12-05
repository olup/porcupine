package main

import (
	"errors"
	"strconv"

	"github.com/olup/porcupine/internal/query"
)

func (s settings) interactiveQueryConfiguration() (*query.InteractiveQueryConfig, error) {
	c := &query.InteractiveQueryConfig{}
	for _, field := range []struct {
		name     string
		target   *int
		min, max int
	}{
		{"PORCUPINE_QUERY_MAX_CONCURRENT", &c.MaxConcurrent, 2, 64},
		{"PORCUPINE_QUERY_TIMEOUT_MS", &c.TimeoutMS, 1, 60000},
		{"PORCUPINE_QUERY_MAX_ROWS", &c.MaxRows, 1, 100000},
		{"PORCUPINE_QUERY_MAX_RESULT_BYTES", &c.MaxResultBytes, 256, 64 << 20},
	} {
		value, err := s.analyticsInteger(field.name, 0, field.min, field.max)
		if err != nil {
			return nil, err
		}
		*field.target = value
	}
	return c, nil
}

func (s settings) hostedResultSettings() (query.HostedResultSettings, error) {
	var c query.HostedResultSettings
	const coalesce = "PORCUPINE_QUERY_COALESCE"
	if raw := s.get(coalesce); raw != "" {
		value, err := strconv.ParseBool(raw)
		if err != nil {
			return c, errors.New("invalid " + coalesce)
		}
		c.Coalesce = &value
	}
	for _, field := range []struct {
		name     string
		target   **int
		min, max int
	}{
		{"PORCUPINE_QUERY_RESULT_CACHE_MB", &c.CacheMB, 0, query.MaxHostedResultCacheMB},
		{"PORCUPINE_QUERY_RESULT_CACHE_MAX_BYTES", &c.MaxResultBytes, 256, query.MaxHostedCachedResultBytes},
	} {
		if s.get(field.name) == "" {
			continue
		}
		value, err := s.analyticsInteger(field.name, 0, field.min, field.max)
		if err != nil {
			return c, err
		}
		*field.target = &value
	}
	return c, nil
}
