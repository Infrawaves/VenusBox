package featureflags

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// guest-swiotlb-noforce stays off until it is turned on: it changes the guest kernel
// command line of every large template built afterwards.
func TestGuestSwiotlbNoforceFlagDefaultsOff(t *testing.T) {
	t.Parallel()

	assert.False(t, GuestSwiotlbNoforceFlag.Fallback())
}

// GUEST_SWIOTLB_NOFORCE is how a deployment without LaunchDarkly turns it on.
//
//nolint:paralleltest // t.Setenv
func TestGuestSwiotlbNoforceEnvTurnsItOn(t *testing.T) {
	t.Setenv("GUEST_SWIOTLB_NOFORCE", "true")

	assert.True(t, envBoolOr("GUEST_SWIOTLB_NOFORCE", false))
}
