package layerstore

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"sync"

	"github.com/google/uuid"
)

// StaticLayerStore serves layers that were placed on the node beforehand, at the paths given by Paths. It never
// downloads and does not compute digests; it only checks that the file exists and has the expected length.
//
// It exists so the restore path (pmem devices, per-layer symlinks, snapshot load) can be developed and tested
// before the W4 implementation lands. Do not use it in production.
type StaticLayerStore struct {
	paths Paths

	mu      sync.Mutex
	holders map[string]acquired
}

type acquired struct {
	ref    LayerRef
	holder Holder
}

var _ LayerStore = (*StaticLayerStore)(nil)

func NewStaticLayerStore(paths Paths) *StaticLayerStore {
	return &StaticLayerStore{
		paths:   paths,
		holders: make(map[string]acquired),
	}
}

func (s *StaticLayerStore) Acquire(ctx context.Context, ref LayerRef, h Holder) (Handle, string, error) {
	if err := ctx.Err(); err != nil {
		return Handle{}, "", err
	}
	if err := ref.Validate(); err != nil {
		return Handle{}, "", err
	}
	if err := h.Validate(); err != nil {
		return Handle{}, "", err
	}

	path := s.paths.LocalPath(ref)

	info, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		// Platform layers are provisioned per node, like /fc-kernels: one missing here may be
		// present on another node. A team layer file stands in for the object itself.
		if ref.Scope == ScopePlatform {
			return Handle{}, "", fmt.Errorf("%w: platform layer %s is not on this node", ErrLayerUnavailable, path)
		}

		return Handle{}, "", fmt.Errorf("%w: %s", ErrLayerNotFound, path)
	}
	if err != nil {
		return Handle{}, "", fmt.Errorf("stat layer %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return Handle{}, "", fmt.Errorf("%w: %s is not a regular file", ErrLayerCorrupt, path)
	}
	if info.Size() != ref.Length {
		return Handle{}, "", fmt.Errorf("%w: %s has %d bytes, expected %d", ErrLayerCorrupt, path, info.Size(), ref.Length)
	}

	handle := Handle{id: uuid.NewString()}

	s.mu.Lock()
	s.holders[handle.id] = acquired{ref: ref, holder: h}
	s.mu.Unlock()

	return handle, path, nil
}

func (s *StaticLayerStore) Release(h Handle) error {
	s.mu.Lock()
	delete(s.holders, h.id)
	s.mu.Unlock()

	return nil
}

// HolderCount reports how many registrations are active. Intended for tests.
func (s *StaticLayerStore) HolderCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.holders)
}
