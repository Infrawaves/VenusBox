//go:build linux

package layer

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

func TestWithSourceMetadata(t *testing.T) {
	t.Parallel()

	source := sbxtemplate.NewLocalTemplate(storage.CachePaths{Paths: storage.Paths{BuildID: "build-1"}}, nil, nil)
	meta := metadata.Template{
		Version:  metadata.CurrentVersion,
		Template: metadata.TemplateMetadata{BuildID: "build-1"},
		Pmem:     &metadata.PmemLayout{RootFormat: metadata.PmemRootFormatErofs},
	}

	with := NewCreateSandbox(nil, nil, 0, WithSourceMetadata(meta))
	got, err := sbxtemplate.NewMaskTemplate(source, with.sourceMetadataOption()).Metadata()
	require.NoError(t, err)
	assert.Equal(t, meta, got)

	// Without it the boot reads the source template's own metadata, as before.
	without := NewCreateSandbox(nil, nil, 0)
	_, err = sbxtemplate.NewMaskTemplate(source, without.sourceMetadataOption()).Metadata()
	require.Error(t, err, "a local template has no metadata")
}
