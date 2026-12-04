//go:build linux

package layer

import (
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
)

// WithSourceMetadata gives a layer cold boot the source layer's metadata as this build sees
// it, which is where the boot reads its pmem layers from. The base phase's local template has
// no metadata at all, and a build from another template boots its first step from the parent,
// whose stored metadata records the parent kernel's initramfs instead of the one the base
// phase recorded for this build. Nothing else reads a build sandbox's template metadata.
func WithSourceMetadata(meta metadata.Template) CreateSandboxOption {
	return func(opts *createSandboxOptions) {
		opts.sourceMeta = &meta
	}
}

// sourceMetadataOption masks the source template's metadata when WithSourceMetadata was given.
func (cs *CreateSandbox) sourceMetadataOption() sbxtemplate.MaskTemplateOption {
	if cs.sourceMeta == nil {
		return func(*sbxtemplate.MaskTemplate) {}
	}

	return sbxtemplate.WithMetadata(*cs.sourceMeta)
}
