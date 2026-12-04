//go:build linux

package cache

import (
	"fmt"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
)

// CheckPmemHit is the pmem check of a cache hit: tmpl is the metadata Cached read for buildID,
// want the layout this build needs at that layer. A hit without layers for a build without
// layers passes untouched, as before. Otherwise the metadata must be buildID's own and carry
// exactly want; callers treat an error like any other failed Cached, as a miss.
func CheckPmemHit(tmpl metadata.Template, buildID string, want *metadata.PmemLayout) error {
	if tmpl.Pmem == nil && want == nil {
		return nil
	}
	if tmpl.Template.BuildID != buildID {
		return fmt.Errorf("cached build %s has the metadata of build %q", buildID, tmpl.Template.BuildID)
	}
	if !tmpl.Pmem.Equal(want) {
		return fmt.Errorf("cached build %s has a different pmem layout", buildID)
	}

	return nil
}
