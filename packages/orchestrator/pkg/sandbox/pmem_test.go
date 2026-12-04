//go:build linux

package sandbox

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/layerstore"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

const (
	pmemTestTeam   = "team-1"
	pmemTestBuild  = "11111111-0000-0000-0000-000000000001"
	pmemTestKernel = "vmlinux-6.1.158-pmem"
)

var pmemTestRuntime = sandboxtypes.RuntimeMetadata{
	TemplateID:  "tmpl-1",
	SandboxID:   "sbx-1",
	ExecutionID: "exec-1",
	BuildID:     "build-1",
	SandboxType: sandboxtypes.SandboxTypeSandbox,
}

var pmemTestConfig = &Config{FirecrackerConfig: fc.Config{KernelVersion: pmemTestKernel}}

func pmemTestLayer(i int, c byte) metadata.PmemLayer {
	role := metadata.PmemLayerRoleDelta
	if i == 0 {
		role = metadata.PmemLayerRoleBase
	}

	return metadata.PmemLayer{
		Digest:        strings.Repeat(string(c), 64),
		Length:        layerstore.LayerAlignment,
		Role:          role,
		Scope:         pmemTestTeam,
		FormatVersion: metadata.PmemLayerFormatVersion,
		LayerRowID:    "row-" + string(c),
		DeviceID:      metadata.PmemDeviceID(i),
		FsUUID:        fmt.Sprintf("11111111-2222-3333-4444-%012x", i),
	}
}

// pmemTestMeta is metadata of pmemTestBuild listing n layers.
func pmemTestMeta(n int) metadata.Template {
	layout := &metadata.PmemLayout{
		RootFormat:         metadata.PmemRootFormatErofs,
		Initramfs:          &metadata.PmemInitramfs{Version: pmemTestKernel, Digest: strings.Repeat("f", 64)},
		WritableDiskLayout: metadata.PmemWritableDiskLayoutV1,
	}
	for i := range n {
		layout.Layers = append(layout.Layers, pmemTestLayer(i, "abcdef0123"[i]))
	}

	return metadata.Template{
		Version:  metadata.CurrentVersion,
		Template: metadata.TemplateMetadata{BuildID: pmemTestBuild, KernelVersion: pmemTestKernel},
		Pmem:     layout,
	}
}

// fcExitedForTest stands for a Firecracker process that was never started.
func fcExitedForTest() <-chan struct{} { return nil }

// newPmemTestFactory places the files of the layers listed in present into the team layer
// directory of a fresh factory.
func newPmemTestFactory(t *testing.T, present ...metadata.PmemLayer) (*Factory, *layerstore.StaticLayerStore) {
	t.Helper()

	config := cfg.BuilderConfig{SandboxDir: "/fc-vm"}
	config.StorageConfig.TemplateCacheDir = filepath.Join(t.TempDir(), "template-cache")

	for _, l := range present {
		path := filepath.Join(config.StorageConfig.TemplateCacheDir, "shared-layers", l.Scope, l.Digest+".erofs")
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, make([]byte, l.Length), 0o644))
	}

	f := &Factory{pmem: newPmemSource(config)}
	store, ok := f.pmem.store.(*layerstore.StaticLayerStore)
	require.True(t, ok)

	return f, store
}

func TestMaxPmemLayersMatchesDeviceLimit(t *testing.T) {
	t.Parallel()

	assert.Equal(t, fc.MaxPmemDevices, metadata.MaxPmemLayers)
}

func TestAcquirePmem_NoLayers(t *testing.T) {
	t.Parallel()

	f, store := newPmemTestFactory(t)
	require.NotNil(t, f.pmem, "the source is always there; metadata decides")

	cleanup := NewCleanup()
	meta := pmemTestMeta(0)
	meta.Pmem = nil
	// A template without layers is not checked at all, not even its build ID.
	pmem, err := f.acquirePmem(t.Context(), cleanup, pmemTestConfig, pmemTestRuntime, meta, "another-build", fcExitedForTest)
	require.NoError(t, err)
	assert.Nil(t, pmem)
	assert.Equal(t, 0, store.HolderCount())
	require.NoError(t, cleanup.Run(t.Context()))
}

func TestAcquirePmem(t *testing.T) {
	t.Parallel()

	meta := pmemTestMeta(2)
	f, store := newPmemTestFactory(t, meta.Pmem.Layers...)

	cleanup := NewCleanup()
	pmem, err := f.acquirePmem(t.Context(), cleanup, pmemTestConfig, pmemTestRuntime, meta, pmemTestBuild, fcExitedForTest)
	require.NoError(t, err)
	require.NotNil(t, pmem)
	assert.Equal(t, 2, store.HolderCount())

	assert.Equal(t, fc.PmemRootOverlay, pmem.Root)
	assert.Equal(t, metadata.PmemWritableDiskLayoutV1, pmem.Layout)
	assert.True(t, pmem.Initramfs)
	require.Len(t, pmem.Devices, 2)
	for i, l := range meta.Pmem.Layers {
		d := pmem.Devices[i]
		assert.Equal(t, []string{"layer0", "layer1"}[i], d.ID)
		assert.Equal(t, layerstore.SandboxPath("/fc-vm", l.LayerRef()), d.SandboxPath)
		assert.Equal(t, "/fc-vm/shared-layers/team-1/"+l.Digest+".erofs", d.SandboxPath)
		assert.True(t, strings.HasSuffix(d.HostPath, "/template-cache/shared-layers/team-1/"+l.Digest+".erofs"), d.HostPath)
		assert.FileExists(t, d.HostPath)
		assert.Equal(t, l.FsUUID, d.FsUUID)
	}

	require.NoError(t, cleanup.Run(t.Context()))
	assert.Equal(t, 0, store.HolderCount())
}

// The checks run before anything is acquired.
func TestAcquirePmem_Refused(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		meta    func() metadata.Template
		buildID string
		kernel  string
		want    error
	}{
		"metadata of another build": {
			meta:    func() metadata.Template { return pmemTestMeta(1) },
			buildID: "22222222-0000-0000-0000-000000000002",
			want:    ErrPmemBuildIDMismatch,
		},
		"initramfs of another kernel": {
			meta:   func() metadata.Template { return pmemTestMeta(1) },
			kernel: "vmlinux-6.1.200",
			want:   metadata.ErrInvalidPmemLayout,
		},
		"too many layers": {
			meta: func() metadata.Template { return pmemTestMeta(fc.MaxPmemDevices + 1) },
			want: metadata.ErrInvalidPmemLayout,
		},
		"empty layer list": {
			meta: func() metadata.Template { return pmemTestMeta(0) },
			want: metadata.ErrInvalidPmemLayout,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			meta := tc.meta()
			f, store := newPmemTestFactory(t, meta.Pmem.Layers...)
			buildID := pmemTestBuild
			if tc.buildID != "" {
				buildID = tc.buildID
			}
			config := pmemTestConfig
			if tc.kernel != "" {
				config = &Config{FirecrackerConfig: fc.Config{KernelVersion: tc.kernel}}
			}

			pmem, err := f.acquirePmem(t.Context(), NewCleanup(), config, pmemTestRuntime, meta, buildID, fcExitedForTest)
			require.ErrorIs(t, err, tc.want)
			assert.Nil(t, pmem)
			assert.Equal(t, 0, store.HolderCount(), "nothing is acquired")
		})
	}
}

func TestAcquirePmem_PartialFailure(t *testing.T) {
	t.Parallel()

	meta := pmemTestMeta(2)
	// Only the first layer is on the node.
	f, store := newPmemTestFactory(t, meta.Pmem.Layers[0])

	cleanup := NewCleanup()
	pmem, err := f.acquirePmem(t.Context(), cleanup, pmemTestConfig, pmemTestRuntime, meta, pmemTestBuild, fcExitedForTest)
	require.Error(t, err)
	assert.Nil(t, pmem)
	require.ErrorIs(t, err, layerstore.ErrLayerNotFound)
	assert.Equal(t, codes.FailedPrecondition, layerstore.Code(err))
	assert.Equal(t, 1, store.HolderCount(), "the first layer stays held until cleanup runs")

	require.NoError(t, cleanup.Run(t.Context()))
	assert.Equal(t, 0, store.HolderCount())
}

func TestAcquirePmem_PlatformLayerMissing(t *testing.T) {
	t.Parallel()

	meta := pmemTestMeta(1)
	meta.Pmem.Layers[0].Scope = layerstore.ScopePlatform
	meta.Pmem.Layers[0].LayerRowID = ""
	f, _ := newPmemTestFactory(t)

	_, err := f.acquirePmem(t.Context(), NewCleanup(), pmemTestConfig, pmemTestRuntime, meta, pmemTestBuild, fcExitedForTest)
	require.ErrorIs(t, err, layerstore.ErrLayerUnavailable)
	assert.Equal(t, codes.Unavailable, layerstore.Code(err))
}

func TestAcquireTemplatePmem(t *testing.T) {
	t.Parallel()

	meta := pmemTestMeta(1)
	f, store := newPmemTestFactory(t, meta.Pmem.Layers...)
	local := template.NewLocalTemplate(storage.CachePaths{Paths: storage.Paths{BuildID: pmemTestBuild}}, nil, nil)

	t.Run("masked with metadata", func(t *testing.T) {
		t.Parallel()

		cleanup := NewCleanup()
		pmem, err := f.acquireTemplatePmem(t.Context(), cleanup, pmemTestConfig, pmemTestRuntime,
			template.NewMaskTemplate(local, template.WithMetadata(meta)), fcExitedForTest)
		require.NoError(t, err)
		require.NotNil(t, pmem)
		require.Len(t, pmem.Devices, 1)
		require.NoError(t, cleanup.Run(t.Context()))
	})

	t.Run("metadata read fails", func(t *testing.T) {
		t.Parallel()

		// A read error is never taken for a template without layers.
		pmem, err := f.acquireTemplatePmem(t.Context(), NewCleanup(), pmemTestConfig, pmemTestRuntime, local, fcExitedForTest)
		require.Error(t, err)
		assert.Nil(t, pmem)
	})

	assert.Eventually(t, func() bool { return store.HolderCount() == 0 }, 5*time.Second, 10*time.Millisecond)
}

// A cold boot whose Create fails after the devices are attached and whose Stop then times out
// even after SIGKILL leaves Firecracker running when cleanup runs: the layers stay held. Once
// the process is gone a later release goes through.
func TestAcquirePmem_ReleasesAfterFCExits(t *testing.T) {
	t.Parallel()

	meta := pmemTestMeta(2)
	f, store := newPmemTestFactory(t, meta.Pmem.Layers...)

	exited := make(chan struct{})
	cleanup := NewCleanup()
	pmem, err := f.acquirePmem(t.Context(), cleanup, pmemTestConfig, pmemTestRuntime, meta, pmemTestBuild, func() <-chan struct{} { return exited })
	require.NoError(t, err)
	require.NotNil(t, pmem)

	require.NoError(t, cleanup.Run(t.Context()))
	assert.Equal(t, 2, store.HolderCount(), "layers stay held while firecracker may still map them")

	close(exited)
	assert.Eventually(t, func() bool { return store.HolderCount() == 0 }, 5*time.Second, 10*time.Millisecond,
		"released once firecracker exits, without another cleanup")
}

func TestReleasePmemLayer(t *testing.T) {
	t.Parallel()

	l0 := pmemTestLayer(0, 'a')
	f, store := newPmemTestFactory(t, l0)

	acquire := func() layerstore.Handle {
		h, _, err := f.pmem.store.Acquire(t.Context(), l0.LayerRef(), pmemHolder(pmemTestRuntime))
		require.NoError(t, err)

		return h
	}

	require.NoError(t, releasePmemLayer(t.Context(), store, acquire(), nil, "sbx-1"))
	assert.Equal(t, 0, store.HolderCount(), "released at once when firecracker never started")

	done := make(chan struct{})
	close(done)
	require.NoError(t, releasePmemLayer(t.Context(), store, acquire(), done, "sbx-1"))
	assert.Equal(t, 0, store.HolderCount(), "released at once when firecracker has exited")
}

func TestFcExitWait(t *testing.T) {
	t.Parallel()

	assert.Nil(t, fcExitWait(nil), "no process was created")
}

func TestPmemHolder(t *testing.T) {
	t.Parallel()

	build := pmemTestRuntime
	build.SandboxType = sandboxtypes.SandboxTypeBuild
	assert.Equal(t, layerstore.Holder{Kind: layerstore.HolderBuildVM, ID: "build-1", ExecutionID: "exec-1"}, pmemHolder(build))
	assert.Equal(t, layerstore.Holder{Kind: layerstore.HolderSandbox, ID: "sbx-1", ExecutionID: "exec-1"}, pmemHolder(pmemTestRuntime))
}

func TestWithPmemLayers(t *testing.T) {
	t.Parallel()

	var o createOptions
	assert.False(t, o.pmem, "off unless asked for")
	WithPmemLayers()(&o)
	assert.True(t, o.pmem)
}
