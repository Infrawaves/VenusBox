//go:build linux

package base

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/layerstore"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/buildcontext"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/config"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/phases"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/storage/cache"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	templatemanager "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

const (
	pmemParentKernel = "vmlinux-parent"
	pmemChildKernel  = "vmlinux-child"
	pmemParentBuild  = "11111111-0000-0000-0000-000000000001"
)

func pmemTestLayout(kernel string) *metadata.PmemLayout {
	return &metadata.PmemLayout{
		RootFormat: metadata.PmemRootFormatErofs,
		Layers: []metadata.PmemLayer{{
			Digest:        strings.Repeat("a", 64),
			Length:        layerstore.LayerAlignment,
			Role:          metadata.PmemLayerRoleBase,
			Scope:         "team-1",
			FormatVersion: metadata.PmemLayerFormatVersion,
			LayerRowID:    "row-1",
			DeviceID:      "layer0",
			FsUUID:        "11111111-2222-3333-4444-555555555555",
		}},
		Initramfs:          &metadata.PmemInitramfs{Version: kernel, Digest: strings.Repeat("f", 64)},
		WritableDiskLayout: metadata.PmemWritableDiskLayoutV1,
	}
}

// kernelsDir is a /fc-kernels with an initramfs for each kernel given, returning their digests.
func kernelsDir(t *testing.T, kernels ...string) (string, map[string]string) {
	t.Helper()

	dir := t.TempDir()
	digests := map[string]string{}
	for _, k := range kernels {
		content := []byte("initramfs of " + k)
		require.NoError(t, os.MkdirAll(filepath.Join(dir, k), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, k, "initramfs"), content, 0o644))
		sum := sha256.Sum256(content)
		digests[k] = hex.EncodeToString(sum[:])
	}

	return dir, digests
}

type fakeIndex struct {
	byHash  map[string]string
	byBuild map[string]metadata.Template
}

func (f fakeIndex) LayerMetaFromHash(_ context.Context, hash string) (cache.LayerMetadata, error) {
	id, ok := f.byHash[hash]
	if !ok {
		return cache.LayerMetadata{}, errors.New("not found")
	}

	return cache.LayerMetadata{Template: cache.Template{BuildID: id}}, nil
}

func (f fakeIndex) SaveLayerMeta(context.Context, string, cache.LayerMetadata) error { return nil }

func (f fakeIndex) Cached(_ context.Context, buildID string) (metadata.Template, error) {
	m, ok := f.byBuild[buildID]
	if !ok {
		return metadata.Template{}, fmt.Errorf("no metadata for %s", buildID)
	}

	return m, nil
}

func (f fakeIndex) Version() string { return "v2" }

func derivedBuilder(kernelsDir string, index cache.Index) *BaseBuilder {
	return &BaseBuilder{
		BuildContext: buildcontext.BuildContext{
			BuilderConfig: cfg.BuilderConfig{HostKernelsDir: kernelsDir},
			Config: config.TemplateConfig{
				KernelVersion: pmemChildKernel,
				FromTemplate:  &templatemanager.FromTemplateConfig{Alias: "parent", BuildID: pmemParentBuild},
			},
		},
		logger: logger.NewNopLogger(),
		index:  index,
	}
}

func TestBaseLayerKeyPmem(t *testing.T) {
	t.Parallel()

	withPmem := func(fromTemplate bool, layout *metadata.PmemLayout, kernel string) buildcontext.BuildContext {
		bc := cmdlineContext(nil)
		bc.Config.Pmem = layout
		bc.Config.KernelVersion = kernel
		if fromTemplate {
			bc.Config.FromTemplate = &templatemanager.FromTemplateConfig{BuildID: pmemParentBuild}
		}

		return bc
	}

	none := testLayerKey(withPmem(false, nil, pmemChildKernel))
	assert.Equal(t, legacyLayerKey(), none, "no layout: the key every cached base layer is under")

	layered := testLayerKey(withPmem(false, pmemTestLayout(pmemChildKernel), pmemChildKernel))
	assert.NotEqual(t, none, layered)
	assert.NotEqual(t, layered, testLayerKey(withPmem(false, pmemTestLayout(pmemChildKernel), pmemParentKernel)), "the kernel is in the key")

	other := pmemTestLayout(pmemChildKernel)
	other.Layers[0].Scope = "team-2"
	assert.NotEqual(t, layered, testLayerKey(withPmem(false, other, pmemChildKernel)), "the scope is in the key")

	assert.Equal(t, testLayerKey(withPmem(true, nil, pmemChildKernel)), testLayerKey(withPmem(true, pmemTestLayout(pmemChildKernel), pmemChildKernel)),
		"a build from another template never adds to its key")
}

func TestDerivedPmem(t *testing.T) {
	t.Parallel()

	dir, digests := kernelsDir(t, pmemParentKernel, pmemChildKernel)
	parent := metadata.Template{
		Version:  metadata.CurrentVersion,
		Template: metadata.TemplateMetadata{BuildID: pmemParentBuild, KernelVersion: pmemParentKernel},
		Pmem:     pmemTestLayout(pmemParentKernel),
	}
	parent.Pmem.Initramfs.Digest = digests[pmemParentKernel]

	t.Run("records the child kernel's initramfs", func(t *testing.T) {
		t.Parallel()

		index := fakeIndex{byBuild: map[string]metadata.Template{pmemParentBuild: parent}}
		res, err := derivedBuilder(dir, index).Layer(t.Context(), phases.LayerResult{}, "hash")
		require.NoError(t, err)
		require.NotNil(t, res.Metadata.Pmem)
		assert.Equal(t, metadata.PmemInitramfs{Version: pmemChildKernel, Digest: digests[pmemChildKernel]}, *res.Metadata.Pmem.Initramfs)
		assert.Equal(t, parent.Pmem.Layers, res.Metadata.Pmem.Layers, "the layers are the parent's")
		assert.Equal(t, pmemParentKernel, parent.Pmem.Initramfs.Version, "the parent's metadata is left as it is")
		assert.Equal(t, pmemParentBuild, res.Metadata.Template.BuildID)
	})

	t.Run("refuses a kernel without an initramfs", func(t *testing.T) {
		t.Parallel()

		onlyParent, _ := kernelsDir(t, pmemParentKernel)
		index := fakeIndex{byBuild: map[string]metadata.Template{pmemParentBuild: parent}}
		_, err := derivedBuilder(onlyParent, index).Layer(t.Context(), phases.LayerResult{}, "hash")
		var phaseErr *phases.PhaseBuildError
		require.ErrorAs(t, err, &phaseErr)
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("refuses a parent whose metadata is another build's", func(t *testing.T) {
		t.Parallel()

		const otherBuild = "22222222-0000-0000-0000-000000000002"
		other := parent
		other.Template.BuildID = otherBuild
		index := fakeIndex{byBuild: map[string]metadata.Template{pmemParentBuild: other}}
		_, err := derivedBuilder(dir, index).Layer(t.Context(), phases.LayerResult{}, "hash")
		var phaseErr *phases.PhaseBuildError
		require.ErrorAs(t, err, &phaseErr)
		assert.ErrorContains(t, err, otherBuild)
	})

	t.Run("a parent without layers is untouched", func(t *testing.T) {
		t.Parallel()

		plain := parent
		plain.Pmem = nil
		index := fakeIndex{byBuild: map[string]metadata.Template{pmemParentBuild: plain}}
		res, err := derivedBuilder(t.TempDir(), index).Layer(t.Context(), phases.LayerResult{}, "hash")
		require.NoError(t, err)
		assert.Nil(t, res.Metadata.Pmem)
		assert.Equal(t, plain.BasedOn(metadata.FromTemplate{Alias: "parent", BuildID: pmemParentBuild}), res.Metadata)
	})
}

// A from-image cache hit whose build carries another layout is a miss.
func TestBaseLayerCacheHitPmem(t *testing.T) {
	t.Parallel()

	const cachedBuild = "33333333-0000-0000-0000-000000000003"
	want := pmemTestLayout(pmemChildKernel)

	for name, tc := range map[string]struct {
		cached *metadata.PmemLayout
		want   *metadata.PmemLayout
		hit    bool
	}{
		"no layers on either side": {cached: nil, want: nil, hit: true},
		"same layout":              {cached: pmemTestLayout(pmemChildKernel), want: want, hit: true},
		"different layout":         {cached: pmemTestLayout(pmemParentKernel), want: want, hit: false},
		"cached without layers":    {cached: nil, want: want, hit: false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			index := fakeIndex{
				byHash: map[string]string{"hash": cachedBuild},
				byBuild: map[string]metadata.Template{cachedBuild: {
					Version:  metadata.CurrentVersion,
					Template: metadata.TemplateMetadata{BuildID: cachedBuild},
					Pmem:     tc.cached,
				}},
			}
			bb := &BaseBuilder{
				BuildContext: buildcontext.BuildContext{Config: config.TemplateConfig{FromImage: "ubuntu:22.04", KernelVersion: pmemChildKernel, Pmem: tc.want}},
				logger:       logger.NewNopLogger(),
				index:        index,
			}

			res, err := bb.Layer(t.Context(), phases.LayerResult{}, "hash")
			require.NoError(t, err)
			assert.Equal(t, tc.hit, res.Cached)
			if !tc.hit {
				assert.True(t, res.Metadata.Pmem.Equal(tc.want), "a miss builds with the requested layout")
			}
		})
	}
}
