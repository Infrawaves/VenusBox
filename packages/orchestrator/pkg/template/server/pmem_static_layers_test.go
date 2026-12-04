//go:build linux

package server

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	templatemanager "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
)

const pmemStaticKernel = "vmlinux-6.1.158-pmem"

const pmemStaticEntry = `{
	"root_format": "erofs",
	"writable_disk_layout": 1,
	"layers": [{
		"digest": "` + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" + `",
		"length": 2097152,
		"role": "base",
		"scope": "team-1",
		"format_version": 1,
		"layer_row_id": "row-1",
		"device_id": "layer0",
		"fs_uuid": "11111111-2222-3333-4444-555555555555"
	}]
}`

// pmemStaticConfig writes the static file and a kernel with an initramfs, returning the config
// and the initramfs digest.
func pmemStaticConfig(t *testing.T, file string) (cfg.BuilderConfig, string) {
	t.Helper()

	dir := t.TempDir()
	path := filepath.Join(dir, "layers.json")
	require.NoError(t, os.WriteFile(path, []byte(file), 0o644))

	kernels := filepath.Join(dir, "fc-kernels")
	require.NoError(t, os.MkdirAll(filepath.Join(kernels, pmemStaticKernel), 0o755))
	initramfs := []byte("initramfs")
	require.NoError(t, os.WriteFile(filepath.Join(kernels, pmemStaticKernel, "initramfs"), initramfs, 0o644))
	sum := sha256.Sum256(initramfs)

	return cfg.BuilderConfig{PmemStaticLayersFile: path, HostKernelsDir: kernels}, hex.EncodeToString(sum[:])
}

func TestLoadPmemStaticLayers(t *testing.T) {
	t.Parallel()

	none, err := loadPmemStaticLayers(cfg.BuilderConfig{})
	require.NoError(t, err)
	assert.Nil(t, none, "no file configured")
	layout, err := none.layout("tmpl", pmemStaticKernel)
	require.NoError(t, err)
	assert.Nil(t, layout)

	_, err = loadPmemStaticLayers(cfg.BuilderConfig{PmemStaticLayersFile: filepath.Join(t.TempDir(), "missing.json")})
	require.Error(t, err, "an unreadable file fails the start instead of meaning no layers")

	config, _ := pmemStaticConfig(t, `{"tmpl": {`)
	_, err = loadPmemStaticLayers(config)
	require.Error(t, err, "a file that is not JSON fails the start")
}

func TestPmemStaticLayersLayout(t *testing.T) {
	t.Parallel()

	file := `{
		"good": ` + pmemStaticEntry + `,
		"broken": {"root_format": "erofs", "layers": "not a list"},
		"w2-format": {"root": "ext4", "initramfs": false, "layers": []},
		"ext4": ` + strings.Replace(pmemStaticEntry, `"erofs"`, `"ext4"`, 1) + `,
		"with-initramfs": ` + strings.Replace(pmemStaticEntry, `"writable_disk_layout": 1,`, `"writable_disk_layout": 1, "initramfs": {"version": "x", "digest": "y"},`, 1) + `
	}`
	config, digest := pmemStaticConfig(t, file)
	static, err := loadPmemStaticLayers(config)
	require.NoError(t, err, "one broken entry does not fail the start")
	store := &ServerStore{pmemStatic: static}

	layout, err := store.buildPmemLayout(&templatemanager.TemplateConfig{TemplateID: "good"}, pmemStaticKernel)
	require.NoError(t, err, "the other entries do not affect this one")
	require.NotNil(t, layout)
	assert.Equal(t, metadata.PmemInitramfs{Version: pmemStaticKernel, Digest: digest}, *layout.Initramfs)
	require.NoError(t, layout.Validate(pmemStaticKernel))

	layout, err = store.buildPmemLayout(&templatemanager.TemplateConfig{TemplateID: "unlisted"}, pmemStaticKernel)
	require.NoError(t, err)
	assert.Nil(t, layout, "a template not in the file has no layers")

	layout, err = store.buildPmemLayout(&templatemanager.TemplateConfig{
		TemplateID: "good",
		Source:     &templatemanager.TemplateConfig_FromTemplate{FromTemplate: &templatemanager.FromTemplateConfig{BuildID: "parent"}},
	}, pmemStaticKernel)
	require.NoError(t, err)
	assert.Nil(t, layout, "a build from another template inherits its parent's layers instead")

	for _, id := range []string{"broken", "w2-format", "ext4", "with-initramfs"} {
		_, err := store.buildPmemLayout(&templatemanager.TemplateConfig{TemplateID: id}, pmemStaticKernel)
		require.Error(t, err, id)
	}

	_, err = store.buildPmemLayout(&templatemanager.TemplateConfig{TemplateID: "good"}, "vmlinux-without-initramfs")
	require.ErrorIs(t, err, os.ErrNotExist, "a kernel without an initramfs refuses the build")
}
