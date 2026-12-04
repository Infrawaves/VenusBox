package layerstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

const (
	testTeam   = "8d1c4f6e-2b3a-4c5d-9e8f-0a1b2c3d4e5f"
	testDigest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

func teamRef() LayerRef {
	return LayerRef{Scope: testTeam, Digest: testDigest, Length: LayerAlignment, LayerRowID: "f47ac10b-58cc-4372-a567-0e02b2c3d479"}
}

func with(r LayerRef, mutate func(*LayerRef)) LayerRef {
	mutate(&r)

	return r
}

func sandboxHolder() Holder {
	return Holder{Kind: HolderSandbox, ID: "sbx-1", ExecutionID: "exec-1"}
}

func TestLayerRefValidate(t *testing.T) {
	t.Parallel()

	platform := LayerRef{Scope: ScopePlatform, Digest: testDigest, Length: 2 * LayerAlignment}

	tests := []struct {
		name    string
		ref     LayerRef
		wantErr bool
	}{
		{name: "team layer", ref: teamRef()},
		{name: "platform layer", ref: platform},
		{name: "empty scope", ref: with(teamRef(), func(r *LayerRef) { r.Scope = "" }), wantErr: true},
		{name: "scope with path separator", ref: with(teamRef(), func(r *LayerRef) { r.Scope = "../etc" }), wantErr: true},
		{name: "uppercase digest", ref: with(teamRef(), func(r *LayerRef) { r.Digest = strings.ToUpper(testDigest) }), wantErr: true},
		{name: "short digest", ref: with(teamRef(), func(r *LayerRef) { r.Digest = "abc" }), wantErr: true},
		{name: "zero length", ref: with(teamRef(), func(r *LayerRef) { r.Length = 0 }), wantErr: true},
		{name: "unaligned length", ref: with(teamRef(), func(r *LayerRef) { r.Length = LayerAlignment + 4096 }), wantErr: true},
		{name: "team layer without row id", ref: with(teamRef(), func(r *LayerRef) { r.LayerRowID = "" }), wantErr: true},
		{name: "platform layer with row id", ref: with(platform, func(r *LayerRef) { r.LayerRowID = "x" }), wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.ref.Validate()
			if tt.wantErr {
				require.ErrorIs(t, err, ErrInvalidRef)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestCode(t *testing.T) {
	t.Parallel()

	assert.Equal(t, codes.OK, Code(nil))
	assert.Equal(t, codes.FailedPrecondition, Code(fmt.Errorf("wrap: %w", ErrLayerNotFound)))
	assert.Equal(t, codes.DataLoss, Code(fmt.Errorf("wrap: %w", ErrLayerCorrupt)))
	assert.Equal(t, codes.Unavailable, Code(fmt.Errorf("wrap: %w", ErrLayerUnavailable)))
	assert.Equal(t, codes.ResourceExhausted, Code(fmt.Errorf("wrap: %w", ErrNoSpace)))
	assert.Equal(t, codes.InvalidArgument, Code(fmt.Errorf("wrap: %w", ErrInvalidRef)))
	assert.Equal(t, codes.Internal, Code(errors.New("something else")))
}

func TestPaths(t *testing.T) {
	t.Parallel()

	p := Paths{TeamRoot: "/cache/shared-layers", PlatformRoot: "/fc-tool-layers"}

	assert.Equal(t, "/cache/shared-layers/"+testTeam+"/"+testDigest+".erofs", p.LocalPath(teamRef()))
	assert.Equal(t, "/fc-tool-layers/"+testDigest+".erofs", p.LocalPath(LayerRef{Scope: ScopePlatform, Digest: testDigest}))
	assert.Equal(t, "/sbx/shared-layers/"+testTeam+"/"+testDigest+".erofs", SandboxPath("/sbx", teamRef()))
}

func newStaticStore(t *testing.T) (*StaticLayerStore, Paths) {
	t.Helper()

	root := t.TempDir()
	paths := Paths{TeamRoot: filepath.Join(root, "shared-layers"), PlatformRoot: filepath.Join(root, "fc-tool-layers")}

	return NewStaticLayerStore(paths), paths
}

func placeLayer(t *testing.T, paths Paths, ref LayerRef, size int64) {
	t.Helper()

	path := paths.LocalPath(ref)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	f, err := os.Create(path)
	require.NoError(t, err)
	require.NoError(t, f.Truncate(size))
	require.NoError(t, f.Close())
}

func TestStaticLayerStoreAcquireRelease(t *testing.T) {
	t.Parallel()

	store, paths := newStaticStore(t)
	ref := teamRef()
	placeLayer(t, paths, ref, ref.Length)

	h1, path1, err := store.Acquire(t.Context(), ref, sandboxHolder())
	require.NoError(t, err)
	h2, path2, err := store.Acquire(t.Context(), ref, Holder{Kind: HolderSandbox, ID: "sbx-2"})
	require.NoError(t, err)

	assert.Equal(t, paths.LocalPath(ref), path1)
	assert.Equal(t, path1, path2)
	assert.Equal(t, 2, store.HolderCount())

	require.NoError(t, store.Release(h1))
	require.NoError(t, store.Release(h1), "Release must be idempotent")
	assert.Equal(t, 1, store.HolderCount())

	require.NoError(t, store.Release(h2))
	assert.Equal(t, 0, store.HolderCount())
}

func TestStaticLayerStoreErrors(t *testing.T) {
	t.Parallel()

	t.Run("missing file", func(t *testing.T) {
		t.Parallel()

		store, _ := newStaticStore(t)
		_, _, err := store.Acquire(t.Context(), teamRef(), sandboxHolder())
		require.ErrorIs(t, err, ErrLayerNotFound)
		assert.Equal(t, codes.FailedPrecondition, Code(err))
	})

	t.Run("missing platform layer", func(t *testing.T) {
		t.Parallel()

		store, _ := newStaticStore(t)
		ref := LayerRef{Scope: ScopePlatform, Digest: teamRef().Digest, Length: teamRef().Length}
		_, _, err := store.Acquire(t.Context(), ref, sandboxHolder())
		require.ErrorIs(t, err, ErrLayerUnavailable)
		require.NotErrorIs(t, err, ErrLayerNotFound)
		assert.Equal(t, codes.Unavailable, Code(err))
		assert.Equal(t, 0, store.HolderCount())
	})

	t.Run("wrong length", func(t *testing.T) {
		t.Parallel()

		store, paths := newStaticStore(t)
		ref := teamRef()
		placeLayer(t, paths, ref, ref.Length-4096)

		_, _, err := store.Acquire(t.Context(), ref, sandboxHolder())
		require.ErrorIs(t, err, ErrLayerCorrupt)
		assert.Equal(t, codes.DataLoss, Code(err))
		assert.Equal(t, 0, store.HolderCount())
	})

	t.Run("invalid holder", func(t *testing.T) {
		t.Parallel()

		store, paths := newStaticStore(t)
		ref := teamRef()
		placeLayer(t, paths, ref, ref.Length)

		_, _, err := store.Acquire(t.Context(), ref, Holder{Kind: "unknown", ID: "x"})
		require.ErrorIs(t, err, ErrInvalidRef)
	})

	t.Run("canceled context", func(t *testing.T) {
		t.Parallel()

		store, paths := newStaticStore(t)
		ref := teamRef()
		placeLayer(t, paths, ref, ref.Length)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, _, err := store.Acquire(ctx, ref, sandboxHolder())
		require.ErrorIs(t, err, context.Canceled)
	})
}
