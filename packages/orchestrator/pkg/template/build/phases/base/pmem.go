//go:build linux

package base

import (
	"fmt"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/phases"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
)

// derivedPmem bases a build from another template on its parent's metadata. With layers, the
// parent's metadata must be the build asked for: the later phases and the sandbox start take
// their files by the build ID in it. The child gets the parent's layers with the initramfs of
// its own kernel. The kernel is the one the build flag chose, as for any build; a cold boot
// loads the initramfs of the kernel it boots, so the metadata records that one. A kernel
// without an initramfs is refused here, before any VM starts. A parent without layers is based
// on as it is.
func (bb *BaseBuilder) derivedPmem(parent metadata.Template, source metadata.FromTemplate) (metadata.Template, error) {
	if parent.Pmem == nil {
		return parent.BasedOn(source), nil
	}

	if parent.Template.BuildID != source.BuildID {
		return metadata.Template{}, phases.NewPhaseBuildError(bb.Metadata(), fmt.Errorf("the base template %s has pmem layers but its metadata is for build %s", source.BuildID, parent.Template.BuildID))
	}

	meta := parent.BasedOn(source)
	kernelVersion := bb.Config.KernelVersion
	digest, err := fc.Config{KernelVersion: kernelVersion}.HostInitramfsDigest(bb.BuilderConfig)
	if err != nil {
		return metadata.Template{}, phases.NewPhaseBuildError(bb.Metadata(), fmt.Errorf("the base template has pmem layers: %w", err))
	}

	meta.Pmem = meta.Pmem.WithInitramfs(metadata.PmemInitramfs{Version: kernelVersion, Digest: digest})
	if err := meta.Pmem.Validate(kernelVersion); err != nil {
		return metadata.Template{}, phases.NewPhaseBuildError(bb.Metadata(), fmt.Errorf("the base template's pmem layers: %w", err))
	}

	return meta, nil
}
