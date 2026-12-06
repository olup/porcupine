package auth

import (
	"testing"

	"github.com/olup/porcupine/internal/testfixtures/postgresfixture"
)

func sharedPostgresDSN(t *testing.T) string {
	t.Helper()
	return postgresfixture.DSN(t)
}
