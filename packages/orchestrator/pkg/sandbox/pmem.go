//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/layerstore"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

// pmemPlatformLayersDir is where platform (tool) layers are provisioned, like /fc-kernels (W0 K9).
const pmemPlatformLayersDir = "/fc-tool-layers"

// pmemSource attaches the layers a template's metadata lists (W0 K2). It is always present:
// whether a sandbox has layers is decided by its template's metadata, not by node config.
// layerstore.StaticLayerStore stands in for the W4 store.
type pmemSource struct {
	store      layerstore.LayerStore
	sandboxDir string
}

// ErrPmemBuildIDMismatch is template metadata whose build ID is not the template's own, so
// its layer list may be another build's.
var ErrPmemBuildIDMismatch = errors.New("template metadata belongs to another build")

func newPmemSource(config cfg.BuilderConfig) *pmemSource {
	return &pmemSource{
		store: layerstore.NewStaticLayerStore(layerstore.Paths{
			TeamRoot:     filepath.Join(config.StorageConfig.TemplateCacheDir, "shared-layers"),
			PlatformRoot: pmemPlatformLayersDir,
		}),
		sandboxDir: config.SandboxDir,
	}
}

// acquireTemplatePmem is acquirePmem for a cold boot, which has not read the metadata yet. Both
// callers (template-build layer boots and reboots) mask the template with its metadata, so a
// read error is a real failure, never a template without layers.
func (f *Factory) acquireTemplatePmem(ctx context.Context, cleanup *Cleanup, config *Config, runtime sandboxtypes.RuntimeMetadata, t template.Template, fcExit func() <-chan struct{}) (*fc.PmemConfig, error) {
	meta, err := t.Metadata()
	if err != nil {
		return nil, fmt.Errorf("read template metadata for pmem layers: %w", err)
	}

	return f.acquirePmem(ctx, cleanup, config, runtime, meta, t.Files().BuildID, fcExit)
}

// acquirePmem checks the layers meta lists, acquires each of them and registers its release on
// cleanup as soon as it succeeds, so a failure part way through releases what was taken.
// buildID is the template files' build ID (t.Files().BuildID). fcExit guards each release (see
// releasePmemLayer). It returns nil, touching nothing, when meta has no layers.
func (f *Factory) acquirePmem(ctx context.Context, cleanup *Cleanup, config *Config, runtime sandboxtypes.RuntimeMetadata, meta metadata.Template, buildID string, fcExit func() <-chan struct{}) (*fc.PmemConfig, error) {
	layout := meta.Pmem
	if layout == nil {
		return nil, nil
	}

	// Not runtime.BuildID: a template-build layer boot runs under the build being made, while
	// its source template is the layer below.
	if meta.Template.BuildID != buildID {
		return nil, fmt.Errorf("%w: metadata of build %s says %q", ErrPmemBuildIDMismatch, buildID, meta.Template.BuildID)
	}
	if err := layout.Validate(config.FirecrackerConfig.KernelVersion); err != nil {
		return nil, fmt.Errorf("build %s: %w", buildID, err)
	}

	holder := pmemHolder(runtime)
	devices := make([]fc.PmemDevice, 0, len(layout.Layers))
	for i, l := range layout.Layers {
		ref := l.LayerRef()

		handle, hostPath, err := f.pmem.store.Acquire(ctx, ref, holder)
		if err != nil {
			return nil, fmt.Errorf("acquire layer %d (%s/%s): %w", i, ref.Scope, ref.Digest, err)
		}
		cleanup.Add(ctx, func(ctx context.Context) error {
			return releasePmemLayer(ctx, f.pmem.store, handle, fcExit(), runtime.SandboxID)
		})

		devices = append(devices, fc.PmemDevice{
			ID:          l.DeviceID,
			SandboxPath: layerstore.SandboxPath(f.pmem.sandboxDir, ref),
			HostPath:    hostPath,
			FsUUID:      l.FsUUID,
		})
	}

	return &fc.PmemConfig{
		Devices:   devices,
		Root:      fc.PmemRootOverlay,
		Layout:    layout.WritableDiskLayout,
		Initramfs: true,
	}, nil
}

// releasePmemLayer releases a layer only once Firecracker is gone, since its pmem device maps
// the layer file until then (W0 K6). fcExit is nil when no Firecracker process was started,
// otherwise it closes when the process has been reaped. A Stop that times out even after
// SIGKILL leaves FC running; the release then waits in the background for it to exit.
func releasePmemLayer(ctx context.Context, store layerstore.LayerStore, handle layerstore.Handle, fcExit <-chan struct{}, sandboxID string) error {
	if fcExit == nil {
		return store.Release(handle)
	}

	select {
	case <-fcExit:
		return store.Release(handle)
	default:
	}

	logger.L().Warn(ctx, "firecracker has not exited, releasing its pmem layer once it does", logger.WithSandboxID(sandboxID))
	go func() {
		<-fcExit
		if err := store.Release(handle); err != nil {
			logger.L().Error(context.WithoutCancel(ctx), "failed to release pmem layer after firecracker exited", logger.WithSandboxID(sandboxID), zap.Error(err))
		}
	}()

	return nil
}

// fcExitWait returns the channel that closes when p's Firecracker process has been reaped,
// or nil when no process was created or started.
func fcExitWait(p *fc.Process) <-chan struct{} {
	if p == nil || !p.Started() {
		return nil
	}

	return p.Exit.Done()
}

// pmemHolder registers build VMs as build_vm under the build ID and everything else as a sandbox.
func pmemHolder(runtime sandboxtypes.RuntimeMetadata) layerstore.Holder {
	if runtime.SandboxType == sandboxtypes.SandboxTypeBuild {
		return layerstore.Holder{Kind: layerstore.HolderBuildVM, ID: runtime.BuildID, ExecutionID: runtime.ExecutionID}
	}

	return layerstore.Holder{Kind: layerstore.HolderSandbox, ID: runtime.SandboxID, ExecutionID: runtime.ExecutionID}
}

// WithPmemLayers makes CreateSandbox attach the pmem layers its template's metadata lists. Only
// template-build layer boots and reboots pass it; the BusyBox provisioning boot stays as it is.
func WithPmemLayers() CreateOption {
	return func(o *createOptions) { o.pmem = true }
}
