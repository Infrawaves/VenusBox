package api_templates

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/tests/integration/internal/api"
	"github.com/e2b-dev/infra/tests/integration/internal/setup"
	testutils "github.com/e2b-dev/infra/tests/integration/internal/utils"
)

// The root disk's readahead window is 16 KiB on every init family: systemd-tmpfiles
// applies /etc/tmpfiles.d/e2b-readahead.conf, and OpenRC, which has no tmpfiles pass,
// sets it in the envd service's start_pre. Checked twice: in a forced build step (a
// cached step would skip the check), and in a sandbox started from the final template,
// which is what a customer gets.
func TestTemplateBuildRootDiskReadahead(t *testing.T) {
	t.Parallel()

	const readCmd = "cat /sys/block/vda/queue/read_ahead_kb"

	testCases := []struct {
		name      string
		fromImage string
		check     string
	}{
		{
			name:      "systemd",
			fromImage: "ubuntu:22.04",
			check:     "grep -q 'w /sys/block/vda/queue/read_ahead_kb - - - - 16' /etc/tmpfiles.d/e2b-readahead.conf && test $(" + readCmd + ") = '16'",
		},
		{
			name:      "OpenRC",
			fromImage: "alpine:3.24",
			check:     "test $(" + readCmd + ") = '16'",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			template := testutils.BuildTemplate(t, testutils.TemplateBuildOptions{
				Name: "test-root-disk-readahead-" + strings.ToLower(tc.name),
				BuildData: api.TemplateBuildStartV2{
					Force:     new(ForceBaseBuild),
					FromImage: new(tc.fromImage),
					Steps: new([]api.TemplateStep{
						{
							Type:  "RUN",
							Force: new(true),
							Args:  new([]string{tc.check, "root"}),
						},
					}),
				},
				ReqEditors: []api.RequestEditorFn{setup.WithAPIKey()},
			})

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
			defer cancel()

			sbx := testutils.SetupSandboxWithCleanup(t, setup.GetAPIClient(), testutils.WithTemplateID(template.TemplateID))
			envdClient := setup.GetEnvdClient(t, ctx)

			out, err := testutils.ExecCommandWithOutput(t, ctx, sbx, envdClient, nil, "root", "/bin/sh", "-c", readCmd)
			require.NoError(t, err)
			assert.Equal(t, "16", strings.TrimSpace(out), "the sandbox must boot with the 16 KiB root disk readahead window")
		})
	}
}
