package porcupine

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"sync"

	"github.com/jackc/pgx/v5"
)

type hostedCookielessKeys struct {
	db      *sql.DB
	capture *hostedCaptureCache

	mu     sync.Mutex
	day    string
	secret []byte
}

func (k *hostedCookielessKeys) CookielessKey(ctx context.Context, day string) ([]byte, error) {
	k.capture.mu.RLock()
	latestSharedDay := k.capture.cookielessDay
	k.capture.mu.RUnlock()

	k.mu.Lock()
	defer k.mu.Unlock()
	if day < latestSharedDay || day < k.day {
		return nil, errors.New("cookieless clock moved before the active identity day")
	}
	if k.day == day {
		return k.secret, nil
	}
	var candidate [32]byte
	if _, err := rand.Read(candidate[:]); err != nil {
		return nil, err
	}
	var secret []byte
	ctx = context.WithValue(ctx, hostedCaptureQueryKey{}, true)
	if err := k.db.QueryRowContext(ctx, `SELECT hosted_cookieless_key($1,$2)`, pgx.QueryExecModeExec, day, candidate[:]).Scan(&secret); err != nil {
		return nil, err
	}
	if secret == nil {
		return nil, errors.New("cookieless clock moved before the active identity day")
	}
	k.day, k.secret = day, secret
	return secret, nil
}
