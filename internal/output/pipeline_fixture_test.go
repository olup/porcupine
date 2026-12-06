package output

import (
	"testing"

	"github.com/olup/porcupine/internal/testfixtures/postgresfixture"
)

func pipelinePostgresDSN(t *testing.T) string {
	t.Helper()
	return postgresfixture.DSN(t)
}
