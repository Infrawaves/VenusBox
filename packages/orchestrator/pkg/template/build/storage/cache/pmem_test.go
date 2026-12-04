//go:build linux

package cache

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
)

func TestCheckPmemHit(t *testing.T) {
	t.Parallel()

	layout := func(version string) *metadata.PmemLayout {
		return &metadata.PmemLayout{RootFormat: metadata.PmemRootFormatErofs, Initramfs: &metadata.PmemInitramfs{Version: version}}
	}
	tmpl := func(buildID string, l *metadata.PmemLayout) metadata.Template {
		return metadata.Template{Template: metadata.TemplateMetadata{BuildID: buildID}, Pmem: l}
	}

	// No layers on either side is never checked, not even the build ID, as before.
	require.NoError(t, CheckPmemHit(tmpl("other", nil), "build-1", nil))
	require.NoError(t, CheckPmemHit(tmpl("build-1", layout("k1")), "build-1", layout("k1")))

	for name, err := range map[string]error{
		"metadata of another build": CheckPmemHit(tmpl("other", layout("k1")), "build-1", layout("k1")),
		"different layout":          CheckPmemHit(tmpl("build-1", layout("k1")), "build-1", layout("k2")),
		"cached has layers":         CheckPmemHit(tmpl("build-1", layout("k1")), "build-1", nil),
		"cached has none":           CheckPmemHit(tmpl("build-1", nil), "build-1", layout("k1")),
	} {
		assert.Error(t, err, name)
	}
}
