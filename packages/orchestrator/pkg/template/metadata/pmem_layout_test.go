package metadata

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/layerstore"
)

const testPmemKernel = "vmlinux-6.1.158-pmem"

func testPmemLayout(n int) *PmemLayout {
	l := &PmemLayout{
		RootFormat:         PmemRootFormatErofs,
		Initramfs:          &PmemInitramfs{Version: testPmemKernel, Digest: strings.Repeat("f", 64)},
		WritableDiskLayout: PmemWritableDiskLayoutV1,
	}
	for i := range n {
		role := PmemLayerRoleDelta
		if i == 0 {
			role = PmemLayerRoleBase
		}
		l.Layers = append(l.Layers, PmemLayer{
			Digest:        strings.Repeat(fmt.Sprintf("%x", i%16), 64),
			Length:        layerstore.LayerAlignment,
			Role:          role,
			Scope:         "team-1",
			FormatVersion: PmemLayerFormatVersion,
			LayerRowID:    fmt.Sprintf("row-%d", i),
			DeviceID:      PmemDeviceID(i),
			FsUUID:        fmt.Sprintf("11111111-2222-3333-4444-%012x", i),
		})
	}

	return l
}

func roundTrip(t *testing.T, data []byte) []byte {
	t.Helper()

	tmpl, err := deserialize(bytes.NewReader(data))
	require.NoError(t, err)
	r, err := serialize(tmpl)
	require.NoError(t, err)
	out, err := io.ReadAll(r)
	require.NoError(t, err)

	return out
}

// A template without layers must keep the exact bytes it had before the field existed.
func TestPmemAbsentRoundTripBytes(t *testing.T) {
	t.Parallel()

	tmpl := Template{
		Version:     CurrentVersion,
		Template:    TemplateMetadata{BuildID: "build-1", KernelVersion: "vmlinux-6.1.158", FirecrackerVersion: "v1.14.1"},
		Context:     Context{User: "root"},
		FromImage:   new("ubuntu:22.04"),
		CmdlineArgs: map[string]string{"psi": "1"},
		VcpuCount:   2,
	}
	r, err := serialize(tmpl)
	require.NoError(t, err)
	data, err := io.ReadAll(r)
	require.NoError(t, err)

	assert.NotContains(t, string(data), "pmem")
	assert.Equal(t, string(data), string(roundTrip(t, data)))

	// Marshal of the same struct without the field, i.e. the bytes the previous binary wrote.
	type withoutPmem struct {
		Version     uint64            `json:"version"`
		Template    TemplateMetadata  `json:"template"`
		Context     Context           `json:"context"`
		FromImage   *string           `json:"from_image,omitempty"`
		CmdlineArgs map[string]string `json:"cmdline_args,omitempty"`
		VcpuCount   int64             `json:"vcpu_count,omitempty"`
	}
	old, err := json.Marshal(withoutPmem{tmpl.Version, tmpl.Template, tmpl.Context, tmpl.FromImage, tmpl.CmdlineArgs, tmpl.VcpuCount})
	require.NoError(t, err)
	assert.Equal(t, string(old), string(data))
}

func TestPmemRoundTrip(t *testing.T) {
	t.Parallel()

	tmpl := Template{Version: CurrentVersion, Template: TemplateMetadata{BuildID: "build-1"}, Pmem: testPmemLayout(2)}
	r, err := serialize(tmpl)
	require.NoError(t, err)
	data, err := io.ReadAll(r)
	require.NoError(t, err)

	got, err := deserialize(bytes.NewReader(data))
	require.NoError(t, err)
	assert.True(t, got.Pmem.Equal(tmpl.Pmem))
	assert.Equal(t, string(data), string(roundTrip(t, data)))
	assert.Contains(t, string(data), `"pmem":{"root_format":"erofs","layers":[{"digest":`)
}

func TestPmemCarriedByConstructors(t *testing.T) {
	t.Parallel()

	base := Template{Version: CurrentVersion, Template: TemplateMetadata{BuildID: "build-1"}, Pmem: testPmemLayout(1)}

	for name, got := range map[string]Template{
		"BasedOn":             base.BasedOn(FromTemplate{Alias: "parent", BuildID: "build-1"}),
		"NewVersionTemplate":  base.NewVersionTemplate(TemplateMetadata{BuildID: "build-2"}),
		"SameVersionTemplate": base.SameVersionTemplate(TemplateMetadata{BuildID: "build-2"}),
		"WithPrefetch":        base.WithPrefetch(&Prefetch{Memory: &MemoryPrefetchMapping{}}),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			require.NotNil(t, got.Pmem)
			assert.True(t, got.Pmem.Equal(base.Pmem))
		})
	}
}

func TestPmemLayoutValidate(t *testing.T) {
	t.Parallel()

	require.NoError(t, testPmemLayout(1).Validate(testPmemKernel))
	require.NoError(t, testPmemLayout(MaxPmemLayers).Validate(testPmemKernel))

	platform := testPmemLayout(1)
	platform.Layers[0].Scope = layerstore.ScopePlatform
	platform.Layers[0].LayerRowID = ""
	require.NoError(t, platform.Validate(testPmemKernel))

	for name, tc := range map[string]struct {
		mutate func(*PmemLayout)
		kernel string
	}{
		"nil":                         {mutate: nil},
		"ext4 root":                   {mutate: func(l *PmemLayout) { l.RootFormat = "ext4" }},
		"empty root format":           {mutate: func(l *PmemLayout) { l.RootFormat = "" }},
		"no layers":                   {mutate: func(l *PmemLayout) { l.Layers = nil }},
		"too many layers":             {mutate: func(l *PmemLayout) { *l = *testPmemLayout(MaxPmemLayers + 1) }},
		"device id out of position":   {mutate: func(l *PmemLayout) { l.Layers[1].DeviceID = "layer0" }},
		"tool role":                   {mutate: func(l *PmemLayout) { l.Layers[1].Role = "tool" }},
		"delta first":                 {mutate: func(l *PmemLayout) { l.Layers[0].Role = PmemLayerRoleDelta }},
		"bad scope":                   {mutate: func(l *PmemLayout) { l.Layers[0].Scope = "../x" }},
		"bad digest":                  {mutate: func(l *PmemLayout) { l.Layers[0].Digest = "abc" }},
		"unaligned length":            {mutate: func(l *PmemLayout) { l.Layers[0].Length = 4096 }},
		"team layer without row id":   {mutate: func(l *PmemLayout) { l.Layers[0].LayerRowID = "" }},
		"platform layer with row id":  {mutate: func(l *PmemLayout) { l.Layers[0].Scope = layerstore.ScopePlatform }},
		"bad fs uuid":                 {mutate: func(l *PmemLayout) { l.Layers[0].FsUUID = "not-a-uuid" }},
		"unknown format version":      {mutate: func(l *PmemLayout) { l.Layers[0].FormatVersion = 2 }},
		"unknown writable disk":       {mutate: func(l *PmemLayout) { l.WritableDiskLayout = 0 }},
		"no initramfs":                {mutate: func(l *PmemLayout) { l.Initramfs = nil }},
		"bad initramfs digest":        {mutate: func(l *PmemLayout) { l.Initramfs.Digest = "" }},
		"initramfs of another kernel": {mutate: func(*PmemLayout) {}, kernel: "vmlinux-6.1.200"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var l *PmemLayout
			if tc.mutate != nil {
				l = testPmemLayout(2)
				tc.mutate(l)
			}
			kernel := testPmemKernel
			if tc.kernel != "" {
				kernel = tc.kernel
			}
			require.ErrorIs(t, l.Validate(kernel), ErrInvalidPmemLayout)
		})
	}
}

func TestIsPmemDecodeError(t *testing.T) {
	t.Parallel()

	for doc, want := range map[string]bool{
		`{"version":2,"pmem":"x"}`:                              true,
		`{"version":2,"pmem":[1]}`:                              true,
		`{"version":2,"pmem":{"layers":[{"length":"big"}]}}`:    true,
		`{"version":2,"pmem":{"root_format":5}}`:                true,
		`{"version":2,"vcpu_count":"two"}`:                      false,
		`{"version":2,"pmem":{"layers":[}`:                      false,
		`{"version":2,"template":{"build_id":1},"pmem":"late"}`: false,
	} {
		_, err := deserialize(strings.NewReader(doc))
		require.Error(t, err, doc)
		assert.Equal(t, want, IsPmemDecodeError(err), doc)
	}

	assert.False(t, IsPmemDecodeError(nil))
}

func TestPmemFingerprint(t *testing.T) {
	t.Parallel()

	base := testPmemLayout(2).Fingerprint(testPmemKernel)
	assert.Equal(t, base, testPmemLayout(2).Fingerprint(testPmemKernel), "stable")
	assert.NotEqual(t, base, testPmemLayout(2).Fingerprint("vmlinux-6.1.200"))

	for name, mutate := range map[string]func(*PmemLayout){
		"scope":     func(l *PmemLayout) { l.Layers[0].Scope = "team-2" },
		"digest":    func(l *PmemLayout) { l.Layers[1].Digest = strings.Repeat("e", 64) },
		"row id":    func(l *PmemLayout) { l.Layers[0].LayerRowID = "row-x" },
		"initramfs": func(l *PmemLayout) { l.Initramfs.Digest = strings.Repeat("0", 64) },
		"layers":    func(l *PmemLayout) { l.Layers = l.Layers[:1] },
	} {
		l := testPmemLayout(2)
		mutate(l)
		assert.NotEqual(t, base, l.Fingerprint(testPmemKernel), name)
	}
}

func TestPmemLayoutEqualAndWithInitramfs(t *testing.T) {
	t.Parallel()

	var none *PmemLayout
	assert.True(t, none.Equal(nil))
	assert.False(t, none.Equal(testPmemLayout(1)))
	assert.False(t, testPmemLayout(1).Equal(nil))
	assert.True(t, testPmemLayout(2).Equal(testPmemLayout(2)))

	orig := testPmemLayout(1)
	changed := orig.WithInitramfs(PmemInitramfs{Version: "k2", Digest: strings.Repeat("0", 64)})
	assert.Equal(t, testPmemKernel, orig.Initramfs.Version, "the original is left as it is")
	assert.Equal(t, "k2", changed.Initramfs.Version)
	assert.False(t, orig.Equal(changed))
	changed.Layers[0].Scope = "other"
	assert.Equal(t, "team-1", orig.Layers[0].Scope, "layers are copied")
}

// The pause path reads the template's metadata file, stamps the snapshot's build with
// SameVersionTemplate and writes the snapshot's file.
func TestPmemPauseKeepsLayout(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	tmplPath := filepath.Join(dir, "template.json")
	require.NoError(t, Template{Version: CurrentVersion, Template: TemplateMetadata{BuildID: "build-1"}, Pmem: testPmemLayout(2)}.ToFile(tmplPath))

	read, err := FromFile(tmplPath)
	require.NoError(t, err)
	snapshotPath := filepath.Join(dir, "snapshot.json")
	require.NoError(t, read.SameVersionTemplate(TemplateMetadata{BuildID: "snapshot-1"}).ToFile(snapshotPath))

	snapshot, err := FromFile(snapshotPath)
	require.NoError(t, err)
	assert.Equal(t, "snapshot-1", snapshot.Template.BuildID)
	assert.True(t, snapshot.Pmem.Equal(testPmemLayout(2)))
}
