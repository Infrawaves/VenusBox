//go:build linux

package server

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/layerstore"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
)

func TestPmemRefusal(t *testing.T) {
	t.Parallel()

	// The error template.Metadata() returns for a metadata file whose pmem field has the wrong type.
	path := filepath.Join(t.TempDir(), "metadata.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"version":2,"template":{"build_id":"b"},"pmem":{"layers":"oops"}}`), 0o644))
	_, decodeErr := metadata.FromFile(path)
	require.Error(t, decodeErr)
	decodeErr = fmt.Errorf("failed to get metafile: %w", decodeErr)

	for name, tc := range map[string]struct {
		err     error
		code    codes.Code
		refused bool
	}{
		"pmem decode error": {err: decodeErr, code: codes.FailedPrecondition, refused: true},
		"invalid layout":    {err: fmt.Errorf("build b: %w: no layers", metadata.ErrInvalidPmemLayout), code: codes.FailedPrecondition, refused: true},
		"build id mismatch": {err: fmt.Errorf("%w: x", sandbox.ErrPmemBuildIDMismatch), code: codes.FailedPrecondition, refused: true},
		"team layer missing": {
			err:  fmt.Errorf("failed to create sandbox: acquire layer 0: %w: /x", layerstore.ErrLayerNotFound),
			code: codes.FailedPrecondition, refused: true,
		},
		"corrupt layer": {err: fmt.Errorf("acquire layer 0: %w", layerstore.ErrLayerCorrupt), code: codes.DataLoss, refused: true},
		// Another node may have the platform layer: placement retries elsewhere.
		"platform layer missing": {err: fmt.Errorf("acquire layer 0: %w", layerstore.ErrLayerUnavailable), code: codes.Unavailable, refused: false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			refusal := pmemRefusal(t.Context(), tc.err)
			require.Error(t, refusal)
			st, ok := status.FromError(refusal)
			require.True(t, ok)
			assert.Equal(t, tc.code, st.Code())
			assert.Equal(t, tc.refused, hasCreateRefusalDetail(st))
		})
	}

	// Errors that are not pmem's keep the existing handling.
	path2 := filepath.Join(t.TempDir(), "metadata.json")
	require.NoError(t, os.WriteFile(path2, []byte(`{"version":2,"vcpu_count":"two"}`), 0o644))
	_, otherDecodeErr := metadata.FromFile(path2)
	require.Error(t, otherDecodeErr)
	for _, err := range []error{errors.New("envd did not start"), otherDecodeErr, fmt.Errorf("%w", layerstore.ErrNoSpace)} {
		assert.NoError(t, pmemRefusal(t.Context(), err), err.Error())
	}
}
