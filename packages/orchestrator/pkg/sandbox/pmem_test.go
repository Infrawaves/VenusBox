//go:build linux

package sandbox

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/layerstore"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

const (
	pmemTestTeam     = "team-1"
	pmemTestTemplate = "tmpl-1"
)

var pmemTestRuntime = sandboxtypes.RuntimeMetadata{
	TemplateID:  pmemTestTemplate,
	SandboxID:   "sbx-1",
	ExecutionID: "exec-1",
	BuildID:     "build-1",
	SandboxType: sandboxtypes.SandboxTypeSandbox,
}

func pmemTestLayer(c byte, uuid string) pmemLayer {
	return pmemLayer{
		Scope:      pmemTestTeam,
		Digest:     strings.Repeat(string(c), 64),
		Length:     layerstore.LayerAlignment,
		LayerRowID: "row-" + string(c),
		FsUUID:     uuid,
	}
}

// newPmemTestFactory writes plans to a static layers file and places the files of the layers
// listed in present into the team layer directory.
func newPmemTestFactory(t *testing.T, plans map[string]pmemPlan, present ...pmemLayer) (*Factory, *layerstore.StaticLayerStore) {
	t.Helper()

	dir := t.TempDir()
	file := filepath.Join(dir, "layers.json")
	data, err := json.Marshal(plans)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(file, data, 0o644))

	config := cfg.BuilderConfig{SandboxDir: "/fc-vm", PmemStaticLayersFile: file}
	config.StorageConfig.TemplateCacheDir = filepath.Join(dir, "template-cache")

	for _, l := range present {
		path := filepath.Join(config.StorageConfig.TemplateCacheDir, "shared-layers", l.Scope, l.Digest+".erofs")
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, make([]byte, l.Length), 0o644))
	}

	f := &Factory{pmem: newPmemSource(config)}
	require.NotNil(t, f.pmem)
	store, ok := f.pmem.store.(*layerstore.StaticLayerStore)
	require.True(t, ok)

	return f, store
}

func TestNewPmemSource_Disabled(t *testing.T) {
	t.Parallel()

	f := &Factory{pmem: newPmemSource(cfg.BuilderConfig{})}
	assert.Nil(t, f.pmem)

	cleanup := NewCleanup()
	pmem, err := f.acquirePmem(t.Context(), cleanup, pmemTestRuntime)
	require.NoError(t, err)
	assert.Nil(t, pmem)
	require.NoError(t, cleanup.Run(t.Context()))
}

func TestAcquirePmem_Static(t *testing.T) {
	t.Parallel()

	l0 := pmemTestLayer('a', "11111111-2222-3333-4444-555555555555")
	l1 := pmemTestLayer('b', "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
	f, store := newPmemTestFactory(t, map[string]pmemPlan{
		pmemTestTemplate: {Layers: []pmemLayer{l0, l1}},
	}, l0, l1)

	cleanup := NewCleanup()
	pmem, err := f.acquirePmem(t.Context(), cleanup, pmemTestRuntime)
	require.NoError(t, err)
	require.NotNil(t, pmem)
	assert.Equal(t, 2, store.HolderCount())

	assert.Equal(t, fc.PmemRootExt4, pmem.Root, "root defaults to ext4")
	assert.False(t, pmem.Initramfs)
	require.Len(t, pmem.Devices, 2)
	for i, l := range []pmemLayer{l0, l1} {
		ref := layerstore.LayerRef{Scope: l.Scope, Digest: l.Digest, Length: l.Length, LayerRowID: l.LayerRowID}
		d := pmem.Devices[i]
		assert.Equal(t, []string{"layer0", "layer1"}[i], d.ID)
		assert.Equal(t, layerstore.SandboxPath("/fc-vm", ref), d.SandboxPath)
		assert.Equal(t, "/fc-vm/shared-layers/team-1/"+l.Digest+".erofs", d.SandboxPath)
		assert.True(t, strings.HasSuffix(d.HostPath, "/template-cache/shared-layers/team-1/"+l.Digest+".erofs"), d.HostPath)
		assert.FileExists(t, d.HostPath)
		assert.Equal(t, l.FsUUID, d.FsUUID)
	}

	require.NoError(t, cleanup.Run(t.Context()))
	assert.Equal(t, 0, store.HolderCount())
}

func TestAcquirePmem_PartialFailure(t *testing.T) {
	t.Parallel()

	l0 := pmemTestLayer('a', "11111111-2222-3333-4444-555555555555")
	l1 := pmemTestLayer('b', "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
	// Only the first layer is on the node.
	f, store := newPmemTestFactory(t, map[string]pmemPlan{
		pmemTestTemplate: {Layers: []pmemLayer{l0, l1}},
	}, l0)

	cleanup := NewCleanup()
	pmem, err := f.acquirePmem(t.Context(), cleanup, pmemTestRuntime)
	require.Error(t, err)
	assert.Nil(t, pmem)
	require.ErrorIs(t, err, layerstore.ErrLayerNotFound)
	assert.Equal(t, codes.FailedPrecondition, layerstore.Code(err))
	assert.Equal(t, 1, store.HolderCount(), "the first layer stays held until cleanup runs")

	require.NoError(t, cleanup.Run(t.Context()))
	assert.Equal(t, 0, store.HolderCount())
}

func TestAcquirePmem_TooMany(t *testing.T) {
	t.Parallel()

	layers := make([]pmemLayer, fc.MaxPmemDevices+1)
	for i := range layers {
		layers[i] = pmemTestLayer("0123456789"[i], "11111111-2222-3333-4444-555555555555")
	}
	f, store := newPmemTestFactory(t, map[string]pmemPlan{pmemTestTemplate: {Layers: layers}}, layers...)

	cleanup := NewCleanup()
	_, err := f.acquirePmem(t.Context(), cleanup, pmemTestRuntime)
	require.ErrorIs(t, err, fc.ErrPmemDeviceLimit)
	assert.Equal(t, 0, store.HolderCount(), "nothing is acquired")
	require.NoError(t, cleanup.Run(t.Context()))
}

func TestAcquirePmem_UnknownTemplate(t *testing.T) {
	t.Parallel()

	l0 := pmemTestLayer('a', "11111111-2222-3333-4444-555555555555")
	f, store := newPmemTestFactory(t, map[string]pmemPlan{"other-template": {Layers: []pmemLayer{l0}}}, l0)

	pmem, err := f.acquirePmem(t.Context(), NewCleanup(), pmemTestRuntime)
	require.NoError(t, err)
	assert.Nil(t, pmem)
	assert.Equal(t, 0, store.HolderCount())
}

func TestAcquirePmem_EmptyLayers(t *testing.T) {
	t.Parallel()

	f, store := newPmemTestFactory(t, map[string]pmemPlan{pmemTestTemplate: {Layers: []pmemLayer{}}})

	pmem, err := f.acquirePmem(t.Context(), NewCleanup(), pmemTestRuntime)
	require.NoError(t, err)
	assert.Nil(t, pmem)
	assert.Equal(t, 0, store.HolderCount())
}

func TestAcquirePmem_BadFile(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	badJSON := filepath.Join(dir, "bad.json")
	require.NoError(t, os.WriteFile(badJSON, []byte("{not json"), 0o644))

	for name, file := range map[string]string{
		"missing":  filepath.Join(dir, "missing.json"),
		"bad json": badJSON,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := &Factory{pmem: newPmemSource(cfg.BuilderConfig{PmemStaticLayersFile: file})}
			_, err := f.acquirePmem(t.Context(), NewCleanup(), pmemTestRuntime)
			require.Error(t, err)
		})
	}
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
