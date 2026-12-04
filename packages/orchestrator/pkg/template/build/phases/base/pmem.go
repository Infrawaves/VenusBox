//go:build linux

package base

import (
	"fmt"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/phases"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
)

// derivedPmem gives a build from another template its parent's layers with the initramfs of
// its own kernel. The kernel is the one the build flag chose, as for any build; a cold boot
// loads the initramfs of the kernel it boots, so the metadata records that one. A kernel
// without an initramfs is refused here, before any VM starts. A parent without layers comes
// back as it is.
func (bb *BaseBuilder) derivedPmem(meta metadata.Template) (metadata.Template, error) {
	if meta.Pmem == nil {
		return meta, nil
	}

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
