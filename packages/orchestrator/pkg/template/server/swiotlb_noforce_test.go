//go:build linux

package server

import (
	"testing"

	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
)

func swiotlbFlags(t *testing.T, on *bool) *featureflags.Client {
	t.Helper()

	source := ldtestdata.DataSource()
	if on != nil {
		source.Update(source.Flag(featureflags.GuestSwiotlbNoforceFlag.Key()).VariationForAll(*on))
	}
	client, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)

	return client
}

// The flag is off by default, so a build gets swiotlb=noforce only once it is turned on
// (GUEST_SWIOTLB_NOFORCE where there is no LaunchDarkly), and an explicit swiotlb from
// build-kernel-cmdline-args still wins.
func TestWithSwiotlbNoforce(t *testing.T) {
	t.Parallel()

	on, off := true, false
	tests := []struct {
		name     string
		flag     *bool
		args     map[string]string
		memoryMB int64
		want     map[string]string
	}{
		{name: "unset flag adds nothing", flag: nil, memoryMB: 4096, want: nil},
		{name: "off adds nothing", flag: &off, args: map[string]string{"psi": "1"}, memoryMB: 4096, want: map[string]string{"psi": "1"}},
		{name: "on adds noforce", flag: &on, args: map[string]string{"psi": "1"}, memoryMB: 4096, want: map[string]string{"psi": "1", "swiotlb": "noforce"}},
		{name: "on leaves 3072 MiB alone", flag: &on, memoryMB: 3072, want: nil},
		{name: "explicit swiotlb wins", flag: &on, args: map[string]string{"swiotlb": "force"}, memoryMB: 4096, want: map[string]string{"swiotlb": "force"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := withSwiotlbNoforce(t.Context(), swiotlbFlags(t, tt.flag), tt.args, tt.memoryMB)
			assert.Equal(t, tt.want, got)
		})
	}
}
