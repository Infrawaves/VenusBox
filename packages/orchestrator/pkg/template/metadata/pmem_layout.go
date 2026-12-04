package metadata

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/layerstore"
)

const (
	// PmemRootFormatErofs is the only root format a template with layers has: an overlay of
	// the EROFS layers under the K3 writable disk (W0 K2, K3).
	PmemRootFormatErofs = "erofs"

	PmemLayerRoleBase  = "base"
	PmemLayerRoleDelta = "delta"

	// PmemLayerFormatVersion is the only known K1 layer format.
	PmemLayerFormatVersion = 1
	// PmemWritableDiskLayoutV1 is the only known K3 writable disk layout.
	PmemWritableDiskLayoutV1 = 1

	// MaxPmemLayers equals fc.MaxPmemDevices, which this package cannot import (fc imports
	// it through sandbox/template). A test in package sandbox pins the two together.
	MaxPmemLayers = 8
)

// ErrInvalidPmemLayout wraps every Validate failure.
var ErrInvalidPmemLayout = errors.New("invalid pmem layout")

var (
	pmemFsUUIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	pmemDigestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// PmemLayout is how a template with read-only EROFS layers boots (W0 K2): the layer chain
// attached as virtio-pmem devices, the initramfs that assembles the overlay root, and the
// layout of the writable disk on top. It is lineage state like CmdlineArgs: chosen at build,
// carried by the copy-constructors, and the only record a resume or cold boot has of the
// layers the snapshot was taken with. Template.Pmem is nil for a template without layers,
// which keeps its metadata byte-identical to one written before the field existed.
//
// Treat a PmemLayout as immutable: the copy-constructors share the pointer.
type PmemLayout struct {
	RootFormat         string         `json:"root_format"`
	Layers             []PmemLayer    `json:"layers"`
	Initramfs          *PmemInitramfs `json:"initramfs"`
	WritableDiskLayout int            `json:"writable_disk_layout"`
}

// PmemLayer is one layer in mount order: base first, then each delta in derivation order.
type PmemLayer struct {
	Digest        string `json:"digest"`
	Length        int64  `json:"length"`
	Role          string `json:"role"`
	Scope         string `json:"scope"`
	FormatVersion int    `json:"format_version"`
	LayerRowID    string `json:"layer_row_id"`
	DeviceID      string `json:"device_id"`
	FsUUID        string `json:"fs_uuid"`
}

// PmemInitramfs is the initramfs a cold boot of the template loads. Version is the kernel it
// belongs to; the file is looked up by kernel, at /fc-kernels/<kernel>/[<arch>/]initramfs.
type PmemInitramfs struct {
	Version string `json:"version"`
	Digest  string `json:"digest"`
}

// LayerRef is the layer store reference of the layer.
func (l PmemLayer) LayerRef() layerstore.LayerRef {
	return layerstore.LayerRef{Scope: l.Scope, Digest: l.Digest, Length: l.Length, LayerRowID: l.LayerRowID}
}

// PmemDeviceID is the Firecracker device ID of the layer at position i (W0 K5).
func PmemDeviceID(i int) string {
	return fmt.Sprintf("layer%d", i)
}

// Validate checks the layout against W0 K2 for a boot on kernelVersion. Every error wraps
// ErrInvalidPmemLayout.
func (l *PmemLayout) Validate(kernelVersion string) error {
	if l == nil {
		return fmt.Errorf("%w: missing", ErrInvalidPmemLayout)
	}
	if l.RootFormat != PmemRootFormatErofs {
		return fmt.Errorf("%w: root_format %q, only %q has layers", ErrInvalidPmemLayout, l.RootFormat, PmemRootFormatErofs)
	}
	if n := len(l.Layers); n == 0 || n > MaxPmemLayers {
		return fmt.Errorf("%w: %d layers, expected 1 to %d", ErrInvalidPmemLayout, n, MaxPmemLayers)
	}
	for i, layer := range l.Layers {
		if want := PmemDeviceID(i); layer.DeviceID != want {
			return fmt.Errorf("%w: layer %d has device_id %q, expected %q", ErrInvalidPmemLayout, i, layer.DeviceID, want)
		}
		wantRole := PmemLayerRoleDelta
		if i == 0 {
			wantRole = PmemLayerRoleBase
		}
		if layer.Role != wantRole {
			return fmt.Errorf("%w: layer %d has role %q, expected %q", ErrInvalidPmemLayout, i, layer.Role, wantRole)
		}
		if err := layer.LayerRef().Validate(); err != nil {
			return fmt.Errorf("%w: layer %d: %w", ErrInvalidPmemLayout, i, err)
		}
		if !pmemFsUUIDPattern.MatchString(layer.FsUUID) {
			return fmt.Errorf("%w: layer %d has fs_uuid %q", ErrInvalidPmemLayout, i, layer.FsUUID)
		}
		if layer.FormatVersion != PmemLayerFormatVersion {
			return fmt.Errorf("%w: layer %d has unknown format_version %d", ErrInvalidPmemLayout, i, layer.FormatVersion)
		}
	}
	if l.WritableDiskLayout != PmemWritableDiskLayoutV1 {
		return fmt.Errorf("%w: unknown writable_disk_layout %d", ErrInvalidPmemLayout, l.WritableDiskLayout)
	}
	if l.Initramfs == nil {
		return fmt.Errorf("%w: missing initramfs", ErrInvalidPmemLayout)
	}
	if !pmemDigestPattern.MatchString(l.Initramfs.Digest) {
		return fmt.Errorf("%w: initramfs digest %q", ErrInvalidPmemLayout, l.Initramfs.Digest)
	}
	if l.Initramfs.Version != kernelVersion {
		return fmt.Errorf("%w: initramfs is for kernel %q, the boot uses %q", ErrInvalidPmemLayout, l.Initramfs.Version, kernelVersion)
	}

	return nil
}

// Equal reports whether both layouts are the same; two nils are equal.
func (l *PmemLayout) Equal(o *PmemLayout) bool {
	if l == nil || o == nil {
		return l == o
	}
	if l.RootFormat != o.RootFormat || l.WritableDiskLayout != o.WritableDiskLayout || !slices.Equal(l.Layers, o.Layers) {
		return false
	}
	if l.Initramfs == nil || o.Initramfs == nil {
		return l.Initramfs == o.Initramfs
	}

	return *l.Initramfs == *o.Initramfs
}

// Fingerprint identifies the layout and the kernel it boots on, for the base layer cache key.
// json.Marshal of these structs is canonical: fields encode in declaration order and there are
// no maps.
func (l *PmemLayout) Fingerprint(kernelVersion string) string {
	data, err := json.Marshal(l)
	if err != nil {
		// Only strings and integers: Marshal cannot fail.
		panic(fmt.Sprintf("marshal pmem layout: %v", err))
	}

	sha := sha256.New()
	sha.Write(data)
	sha.Write([]byte(";"))
	sha.Write([]byte(kernelVersion))

	return fmt.Sprintf("%x", sha.Sum(nil))
}

// WithInitramfs returns a copy of l with initramfs replaced; l is left as it is.
func (l *PmemLayout) WithInitramfs(initramfs PmemInitramfs) *PmemLayout {
	c := *l
	c.Layers = slices.Clone(l.Layers)
	c.Initramfs = &initramfs

	return &c
}

// IsPmemDecodeError reports whether err is metadata that failed to decode because of its pmem
// field. Only type errors name a field; a syntax error belongs to the whole file.
func IsPmemDecodeError(err error) bool {
	typeErr, ok := errors.AsType[*json.UnmarshalTypeError](err)
	if !ok {
		return false
	}

	return typeErr.Field == "pmem" || strings.HasPrefix(typeErr.Field, "pmem.")
}
