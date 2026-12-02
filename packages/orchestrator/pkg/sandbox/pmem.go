//go:build linux

package sandbox

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/layerstore"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

// pmemPlatformLayersDir is where platform (tool) layers are provisioned, like /fc-kernels (W0 K9).
const pmemPlatformLayersDir = "/fc-tool-layers"

// pmemSource is where a sandbox's pmem layer list comes from. For now it is a static file on
// the node (PMEM_STATIC_LAYERS_FILE) served by layerstore.StaticLayerStore; template metadata
// and the real store replace both later without changing acquirePmem's signature.
type pmemSource struct {
	store      layerstore.LayerStore
	sandboxDir string
	// plans reads the file once, on first use.
	plans func() (map[string]pmemPlan, error)
}

// pmemPlan is the layer list of one template in the static file, which is keyed by template ID.
type pmemPlan struct {
	// Root is ext4 or overlay; empty is ext4.
	Root      string      `json:"root"`
	Layout    int         `json:"layout,omitempty"`
	Initramfs bool        `json:"initramfs"`
	Layers    []pmemLayer `json:"layers"`
}

type pmemLayer struct {
	Scope      string `json:"scope"`
	Digest     string `json:"digest"`
	Length     int64  `json:"length"`
	LayerRowID string `json:"layer_row_id"`
	FsUUID     string `json:"fs_uuid"`
}

// newPmemSource returns nil when no static layer file is configured, which turns pmem off.
func newPmemSource(config cfg.BuilderConfig) *pmemSource {
	path := config.PmemStaticLayersFile
	if path == "" {
		return nil
	}

	return &pmemSource{
		store: layerstore.NewStaticLayerStore(layerstore.Paths{
			TeamRoot:     filepath.Join(config.StorageConfig.TemplateCacheDir, "shared-layers"),
			PlatformRoot: pmemPlatformLayersDir,
		}),
		sandboxDir: config.SandboxDir,
		plans: sync.OnceValues(func() (map[string]pmemPlan, error) {
			data, err := os.ReadFile(path)
			if err != nil {
				return nil, fmt.Errorf("read pmem static layers file: %w", err)
			}

			var plans map[string]pmemPlan
			if err := json.Unmarshal(data, &plans); err != nil {
				return nil, fmt.Errorf("parse pmem static layers file %s: %w", path, err)
			}

			return plans, nil
		}),
	}
}

// pmemTemplateID is the key of the sandbox's entry in the static layers file. A sandbox's
// runtime template ID becomes the snapshot's ID once it is paused, while BaseTemplateID stays
// the template it was created from; template builds leave BaseTemplateID empty and run under
// the ID of the template being built. Either way the build VM, the sandboxes created from the
// template, their resumes and their reboots all look up the same entry.
func pmemTemplateID(config *Config, runtime sandboxtypes.RuntimeMetadata) string {
	if config.BaseTemplateID != "" {
		return config.BaseTemplateID
	}

	return runtime.TemplateID
}

// acquirePmem looks up the template's layers, acquires each of them and registers its release
// on cleanup as soon as it succeeds, so a failure part way through releases what was taken.
// fcExit guards each release (see releasePmemLayer). It returns nil when pmem is off or the
// template has no entry.
func (f *Factory) acquirePmem(ctx context.Context, cleanup *Cleanup, config *Config, runtime sandboxtypes.RuntimeMetadata, fcExit func() <-chan struct{}) (*fc.PmemConfig, error) {
	if f.pmem == nil {
		return nil, nil
	}

	plans, err := f.pmem.plans()
	if err != nil {
		return nil, err
	}

	// A template listed with no layers boots like one that is not listed at all.
	templateID := pmemTemplateID(config, runtime)
	plan, ok := plans[templateID]
	if !ok || len(plan.Layers) == 0 {
		return nil, nil
	}

	if len(plan.Layers) > fc.MaxPmemDevices {
		return nil, fmt.Errorf("%w: template %s lists %d layers, at most %d", fc.ErrPmemDeviceLimit, templateID, len(plan.Layers), fc.MaxPmemDevices)
	}

	root := plan.Root
	if root == "" {
		root = fc.PmemRootExt4
	}

	holder := pmemHolder(runtime)
	devices := make([]fc.PmemDevice, 0, len(plan.Layers))
	for i, l := range plan.Layers {
		ref := layerstore.LayerRef{Scope: l.Scope, Digest: l.Digest, Length: l.Length, LayerRowID: l.LayerRowID}

		handle, hostPath, err := f.pmem.store.Acquire(ctx, ref, holder)
		if err != nil {
			return nil, fmt.Errorf("acquire layer %d (%s/%s): %w", i, ref.Scope, ref.Digest, err)
		}
		cleanup.Add(ctx, func(ctx context.Context) error {
			return releasePmemLayer(ctx, f.pmem.store, handle, fcExit(), runtime.SandboxID)
		})

		devices = append(devices, fc.PmemDevice{
			ID:          fmt.Sprintf("layer%d", i),
			SandboxPath: layerstore.SandboxPath(f.pmem.sandboxDir, ref),
			HostPath:    hostPath,
			FsUUID:      l.FsUUID,
		})
	}

	return &fc.PmemConfig{
		Devices:   devices,
		Root:      root,
		Layout:    plan.Layout,
		Initramfs: plan.Initramfs,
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

// WithPmemLayers makes CreateSandbox attach the template's pmem layers. Only template-build
// layer boots and reboots pass it; the BusyBox provisioning boot stays as it is.
func WithPmemLayers() CreateOption {
	return func(o *createOptions) { o.pmem = true }
}
