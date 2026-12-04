package porcupine

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/olup/porcupine/internal/auth"
)

var errInvalidCaptureKey = errors.New("invalid ingestion key")

func (s *Service) authenticateCapturePrincipal(ctx context.Context, bearer, selector string) (auth.Principal, bool, time.Time, error) {
	if bearer == "" {
		a, err := s.authenticateIngestionKey(ctx, selector)
		return a, false, time.Time{}, err
	}
	var a auth.Principal
	var expires time.Time
	var err error
	api := false
	if strings.HasPrefix(bearer, clientIngestionKeyPrefix) {
		a, err = s.authenticateIngestionKey(ctx, bearer)
	} else {
		resource := ""
		if s.resources != nil {
			resource = s.resources.apiResource
		}
		if s.resources != nil && !s.externalAuthEnabled() && strings.HasPrefix(bearer, "pc_at_") {
			a, expires, err = s.authenticateOAuthTokenWithExpiry(ctx, bearer, resource)
		} else {
			a, err = s.authenticateResource(ctx, bearer, resource)
		}
		if a.External != nil {
			expires = a.External.Expires()
		}
		api = err == nil && s.resources != nil && (a.ServiceKey || a.External != nil || strings.HasPrefix(bearer, "pc_at_"))
	}
	if err != nil || selector == "" {
		return a, api, expires, err
	}
	projectKey, err := s.authenticateIngestionKey(ctx, selector)
	if err != nil {
		return auth.Principal{}, false, time.Time{}, err
	}
	if !projectKey.Can("events:write") || len(projectKey.Projects) != 1 || projectKey.Projects[0] == "*" ||
		!auth.Authorize(a, "events:write", projectKey.Projects[0]) ||
		a.SourceID != "" && projectKey.SourceID != "" && a.SourceID != projectKey.SourceID {
		return auth.Principal{}, false, time.Time{}, errors.New("project key outside token scope")
	}
	a.Projects = []string{projectKey.Projects[0]}
	if projectKey.SourceID != "" {
		a.SourceID = projectKey.SourceID
	}
	return a, api, expires, nil
}
