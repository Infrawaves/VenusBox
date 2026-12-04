//go:build linux

package fc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/shared/pkg/fc/client/operations"
	"github.com/e2b-dev/infra/packages/shared/pkg/fc/models"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// MaxPmemDevices is the number of pmem devices one VM may have, shared by the layer chain
// and tool layers (W0 K5, the value validated in lab/).
const MaxPmemDevices = 8

const initramfsFileName = "initramfs"

const (
	PmemRootExt4    = "ext4"
	PmemRootOverlay = "overlay"
)

// ErrPmemDeviceLimit is returned when a VM would get more than MaxPmemDevices devices.
var ErrPmemDeviceLimit = errors.New("too many pmem devices")

var (
	// Firecracker's --id does not accept underscores.
	pmemDeviceIDPattern = regexp.MustCompile(`^[a-zA-Z0-9-]+$`)
	// The paths are written into the bash start script unquoted, like the existing ones, so
	// only characters that never need escaping are accepted.
	shellSafePath = regexp.MustCompile(`^/[A-Za-z0-9._/-]+$`)
	fsUUIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
)

// PmemDevice is one read-only virtio-pmem device backed by an EROFS layer.
type PmemDevice struct {
	// ID is layer0, layer1, ... matching the position in the layer list.
	ID string
	// SandboxPath is the path_on_host given to Firecracker, inside the sandbox tmpfs.
	SandboxPath string
	// HostPath is the node-local layer file the SandboxPath symlink points to.
	HostPath string
	// FsUUID is the EROFS superblock UUID the guest initramfs looks the device up by.
	FsUUID string
}

// PmemConfig is everything a boot or resume needs to attach pmem layers. Nil means no
// layers: the start script, boot source and kernel command line stay exactly as before.
type PmemConfig struct {
	Devices []PmemDevice
	// Root is e2b.root: PmemRootExt4 or PmemRootOverlay.
	Root string
	// Layout is e2b.layout; required when Root is PmemRootOverlay.
	Layout int
	// Initramfs makes a cold boot load /fc-kernels/<kernel>/[<arch>/]initramfs.
	Initramfs bool
}

// validate is called by NewProcess before anything is started.
func (c *PmemConfig) validate(versions Config, config cfg.BuilderConfig, rootfsPaths RootfsPaths) error {
	if c == nil {
		return nil
	}

	if len(c.Devices) == 0 {
		return errors.New("pmem config has no devices")
	}
	if len(c.Devices) > MaxPmemDevices {
		return fmt.Errorf("%w: %d devices, at most %d", ErrPmemDeviceLimit, len(c.Devices), MaxPmemDevices)
	}
	// The per-layer symlinks live in the V2 script's sandbox tmpfs.
	if rootfsPaths.TemplateVersion <= 1 {
		return fmt.Errorf("pmem layers need template version 2 or later, got %d", rootfsPaths.TemplateVersion)
	}

	ids := make(map[string]struct{}, len(c.Devices))
	for _, d := range c.Devices {
		if !pmemDeviceIDPattern.MatchString(d.ID) {
			return fmt.Errorf("invalid pmem device id %q", d.ID)
		}
		if _, dup := ids[d.ID]; dup {
			return fmt.Errorf("duplicate pmem device id %q", d.ID)
		}
		ids[d.ID] = struct{}{}

		if !shellSafePath.MatchString(d.SandboxPath) {
			return fmt.Errorf("invalid pmem sandbox path %q for device %s", d.SandboxPath, d.ID)
		}
		if !shellSafePath.MatchString(d.HostPath) {
			return fmt.Errorf("invalid pmem host path %q for device %s", d.HostPath, d.ID)
		}
		if !fsUUIDPattern.MatchString(d.FsUUID) {
			return fmt.Errorf("invalid fs uuid %q for pmem device %s", d.FsUUID, d.ID)
		}
	}

	switch c.Root {
	case PmemRootExt4:
	case PmemRootOverlay:
		if c.Layout <= 0 {
			return fmt.Errorf("pmem root %q needs a layout version", c.Root)
		}
	default:
		return fmt.Errorf("invalid pmem root %q", c.Root)
	}

	if c.Initramfs {
		if _, err := os.Stat(versions.HostInitrdPath(config)); err != nil {
			return fmt.Errorf("error stating initramfs file: %w", err)
		}
	}

	return nil
}

type startScriptLink struct {
	Dir    string
	Target string
	Link   string
}

// links are the symlinks the start script creates: one per layer, plus the initramfs.
func (c *PmemConfig) links(versions Config, config cfg.BuilderConfig) []startScriptLink {
	if c == nil {
		return nil
	}

	links := make([]startScriptLink, 0, len(c.Devices)+1)
	for _, d := range c.Devices {
		links = append(links, startScriptLink{Dir: filepath.Dir(d.SandboxPath), Target: d.HostPath, Link: d.SandboxPath})
	}

	if c.Initramfs {
		link := sandboxInitrdPath(config.SandboxDir, versions)
		links = append(links, startScriptLink{Dir: filepath.Dir(link), Target: versions.HostInitrdPath(config), Link: link})
	}

	return links
}

// initrdPath is the boot source InitrdPath; empty when the boot has no initramfs.
func (c *PmemConfig) initrdPath(versions Config, config cfg.BuilderConfig) string {
	if c == nil || !c.Initramfs {
		return ""
	}

	return sandboxInitrdPath(config.SandboxDir, versions)
}

// HostInitrdPath resolves the initramfs next to the kernel, the same way HostKernelPath does:
// {version}/{arch}/initramfs first, then the legacy {version}/initramfs.
func (t Config) HostInitrdPath(config cfg.BuilderConfig) string {
	archPath := filepath.Join(config.HostKernelsDir, t.KernelVersion, utils.TargetArch(), initramfsFileName)
	if _, err := os.Stat(archPath); err == nil {
		return archPath
	} else if !errors.Is(err, os.ErrNotExist) {
		return archPath
	}

	return filepath.Join(config.HostKernelsDir, t.KernelVersion, initramfsFileName)
}

// HostInitramfsDigest is the sha256 of the kernel's initramfs, lowercase hex, which a build
// records in the template's pmem metadata. A missing file is an error: a kernel without an
// initramfs cannot boot a template with layers.
func (t Config) HostInitramfsDigest(config cfg.BuilderConfig) (string, error) {
	path := t.HostInitrdPath(config)
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open initramfs of kernel %s: %w", t.KernelVersion, err)
	}
	defer f.Close()

	sha := sha256.New()
	if _, err := io.Copy(sha, f); err != nil {
		return "", fmt.Errorf("read initramfs %s: %w", path, err)
	}

	return hex.EncodeToString(sha.Sum(nil)), nil
}

// sandboxInitrdPath is ${SandboxDir}/<kernel>/initramfs, next to the kernel symlink.
func sandboxInitrdPath(sandboxDir string, versions Config) string {
	return filepath.Join(sandboxDir, versions.SandboxKernelDir(), initramfsFileName)
}

// applyKernelArgs adds the W0 K4 parameters. It leaves args alone when there are no layers.
func (c *PmemConfig) applyKernelArgs(args KernelArgs) {
	if c == nil || len(c.Devices) == 0 {
		return
	}

	args["e2b.root"] = c.Root
	if c.Root == PmemRootOverlay {
		args["e2b.layout"] = strconv.Itoa(c.Layout)
	}

	layers := make([]string, 0, len(c.Devices))
	for _, d := range c.Devices {
		layers = append(layers, d.ID+":"+d.FsUUID)
	}
	args["e2b.layers"] = strings.Join(layers, ",")
}

func (c *apiClient) setPmemDevice(ctx context.Context, id, pathOnHost string) error {
	pmemConfig := operations.PutGuestPmemByIDParams{
		Context: ctx,
		ID:      id,
		Body: &models.Pmem{
			ID:         &id,
			PathOnHost: &pathOnHost,
			ReadOnly:   true,
			RootDevice: false,
		},
	}

	_, err := c.client.Operations.PutGuestPmemByID(&pmemConfig)
	if err != nil {
		return fmt.Errorf("error setting fc pmem device %s: %w", id, err)
	}

	return nil
}

// setPmemDevices attaches every layer in order. It does nothing when there are no layers.
func (p *Process) setPmemDevices(ctx context.Context) error {
	if p.pmem == nil {
		return nil
	}

	for _, d := range p.pmem.Devices {
		if err := p.client.setPmemDevice(ctx, d.ID, d.SandboxPath); err != nil {
			return err
		}
	}
	telemetry.ReportEvent(ctx, "set fc pmem devices")

	return nil
}
