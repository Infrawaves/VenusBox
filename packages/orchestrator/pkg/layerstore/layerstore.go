// Package layerstore defines the node-local store for read-only EROFS layers that are attached to sandboxes as
// virtio-pmem devices (W0 contract K6, paths per K9, errors per K10).
//
// A layer is identified by (scope, digest). Every sandbox on a node that references the same layer must map the
// same file (same st_dev + st_ino), otherwise the host page cache is not shared and the memory saving is lost.
// Acquire therefore returns a path that is stable for the lifetime of the published file, and published files are
// never replaced in place.
//
// This file only holds the contract. StaticLayerStore is a stand-in that serves pre-placed files; the real
// implementation (download, verification, single-flight, holder registry) is work package W4.
package layerstore

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"

	"google.golang.org/grpc/codes"
)

// ScopePlatform is the scope of platform-published layers (tool layers). Platform layers live in a runtime
// directory provisioned by deployment, like /fc-kernels, and are never downloaded by the store.
const ScopePlatform = "platform"

// LayerAlignment is the length granularity of a layer file. Firecracker maps pmem backing files in 2 MiB units, so
// layers are padded to a multiple of it before the digest is computed.
const LayerAlignment int64 = 2 << 20

// Holder identifies who keeps a layer in use. A layer with at least one holder must not be reclaimed.
type Holder struct {
	Kind        HolderKind
	ID          string // sandbox ID for sandboxes, build ID for build-time VMs
	ExecutionID string
}

type HolderKind string

const (
	HolderSandbox         HolderKind = "sandbox"
	HolderBuildVM         HolderKind = "build_vm"
	HolderSealVM          HolderKind = "seal_vm"
	HolderPrefetchHarvest HolderKind = "prefetch_harvest"
	HolderResumeBuild     HolderKind = "resume_build"
)

// LayerRef is one entry of a template's layer list, as recorded in template metadata v3.
type LayerRef struct {
	Scope      string // ScopePlatform or a team ID
	Digest     string // sha256 of the full padded file, lowercase hex
	Length     int64  // bytes, including padding
	LayerRowID string // object identity for team layers (layer_objects.id); empty for platform layers
}

// Handle is returned by Acquire and passed back to Release. It is opaque to callers.
type Handle struct {
	id string
}

func (h Handle) String() string { return h.id }

// LayerStore is the node-local layer store.
//
// Acquire makes the layer available as a local file and registers h as a holder:
//   - team layers are downloaded (once per node for concurrent callers), verified against Length and Digest, and
//     published under a content-addressed path;
//   - platform layers are only checked for presence, length and digest.
//
// It must be called before startVM on cold boot and before loadSnapshot on resume. The returned path is the
// host path of the published file; callers link it into the sandbox namespace themselves.
//
// Release drops the holder registration. It is idempotent.
type LayerStore interface {
	Acquire(ctx context.Context, ref LayerRef, h Holder) (Handle, string, error)
	Release(h Handle) error
}

// Errors returned by LayerStore implementations. Wrap them with %w so callers can use errors.Is, and map them to
// gRPC codes with Code at the server boundary.
var (
	// ErrLayerNotFound: the layer object does not exist in object storage, or a platform layer file is missing
	// from the runtime directory of a node where it is expected. Not retried on another node.
	ErrLayerNotFound = errors.New("layer not found")
	// ErrLayerCorrupt: length or digest mismatch. The temporary file is discarded; not retried.
	ErrLayerCorrupt = errors.New("layer verification failed")
	// ErrLayerUnavailable: download timed out or object storage is temporarily unavailable, or this node lacks a
	// platform layer. Placement retries on another node.
	ErrLayerUnavailable = errors.New("layer temporarily unavailable")
	// ErrNoSpace: the node has no room for the layer. Placement moves to another node without counting a failure.
	ErrNoSpace = errors.New("no space for layer")
	// ErrInvalidRef: the reference itself is malformed.
	ErrInvalidRef = errors.New("invalid layer reference")
)

// Code maps a LayerStore error to the gRPC code defined in W0 K10.
func Code(err error) codes.Code {
	switch {
	case err == nil:
		return codes.OK
	case errors.Is(err, ErrLayerNotFound):
		return codes.FailedPrecondition
	case errors.Is(err, ErrLayerCorrupt):
		return codes.DataLoss
	case errors.Is(err, ErrLayerUnavailable):
		return codes.Unavailable
	case errors.Is(err, ErrNoSpace):
		return codes.ResourceExhausted
	case errors.Is(err, ErrInvalidRef):
		return codes.InvalidArgument
	default:
		return codes.Internal
	}
}

var (
	digestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
	// Team IDs are UUIDs today; the looser pattern only guarantees the scope is a single safe path segment.
	scopePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)
)

// Validate checks that the reference is well formed. It does not check that the layer exists.
func (r LayerRef) Validate() error {
	if !scopePattern.MatchString(r.Scope) {
		return fmt.Errorf("%w: scope %q", ErrInvalidRef, r.Scope)
	}
	if !digestPattern.MatchString(r.Digest) {
		return fmt.Errorf("%w: digest %q", ErrInvalidRef, r.Digest)
	}
	if r.Length <= 0 || r.Length%LayerAlignment != 0 {
		return fmt.Errorf("%w: length %d is not a positive multiple of %d", ErrInvalidRef, r.Length, LayerAlignment)
	}
	if r.Scope == ScopePlatform && r.LayerRowID != "" {
		return fmt.Errorf("%w: platform layer must not carry layer_row_id", ErrInvalidRef)
	}
	if r.Scope != ScopePlatform && r.LayerRowID == "" {
		return fmt.Errorf("%w: team layer requires layer_row_id", ErrInvalidRef)
	}

	return nil
}

func (h Holder) Validate() error {
	switch h.Kind {
	case HolderSandbox, HolderBuildVM, HolderSealVM, HolderPrefetchHarvest, HolderResumeBuild:
	default:
		return fmt.Errorf("%w: holder kind %q", ErrInvalidRef, h.Kind)
	}
	if h.ID == "" {
		return fmt.Errorf("%w: holder ID is empty", ErrInvalidRef)
	}

	return nil
}

// Paths resolves node-local file locations (W0 K9).
type Paths struct {
	// TeamRoot is ${TEMPLATE_CACHE_DIR}/shared-layers.
	TeamRoot string
	// PlatformRoot is /fc-tool-layers.
	PlatformRoot string
}

// LocalPath is the content-addressed host path of a layer. It does not depend on LayerRowID: different objects
// with the same content share one verified file.
func (p Paths) LocalPath(ref LayerRef) string {
	if ref.Scope == ScopePlatform {
		return filepath.Join(p.PlatformRoot, ref.Digest+".erofs")
	}

	return filepath.Join(p.TeamRoot, ref.Scope, ref.Digest+".erofs")
}

// SandboxPath is the path_on_host written into the Firecracker pmem config, relative to the sandbox directory.
// The orchestrator creates one symlink per listed layer from this path to LocalPath.
func SandboxPath(sandboxDir string, ref LayerRef) string {
	return filepath.Join(sandboxDir, "shared-layers", ref.Scope, ref.Digest+".erofs")
}
