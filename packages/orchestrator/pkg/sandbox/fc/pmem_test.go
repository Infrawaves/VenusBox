//go:build linux

package fc

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	txtTemplate "text/template"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// startScriptV2BeforePmem is startScriptV2 as it was before pmem layers, kept to prove a boot
// without layers renders the exact same script.
const startScriptV2BeforePmem = `mount --make-rprivate / &&
mount -t tmpfs tmpfs {{ .SandboxDir }} -o X-mount.mkdir &&

ln -s {{ .HostRootfsPath }} {{ .SandboxDir }}/{{ .SandboxRootfsFile }} &&

mkdir -p {{ .SandboxDir }}/{{ .SandboxKernelDir }} &&
ln -s {{ .HostKernelPath }} {{ .SandboxDir }}/{{ .SandboxKernelDir }}/{{ .SandboxKernelFile }} &&

ip netns exec {{ .NamespaceID }} {{ .FirecrackerPath }} --api-sock {{ .FirecrackerSocket }}`

const (
	testUUID0 = "11111111-2222-3333-4444-555555555555"
	testUUID1 = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
)

func testPmemDevices() []PmemDevice {
	return []PmemDevice{
		{
			ID:          "layer0",
			SandboxPath: "/fc-vm/shared-layers/team-1/" + strings.Repeat("a", 64) + ".erofs",
			HostPath:    "/orchestrator/template/shared-layers/team-1/" + strings.Repeat("a", 64) + ".erofs",
			FsUUID:      testUUID0,
		},
		{
			ID:          "layer1",
			SandboxPath: "/fc-vm/shared-layers/team-1/" + strings.Repeat("b", 64) + ".erofs",
			HostPath:    "/orchestrator/template/shared-layers/team-1/" + strings.Repeat("b", 64) + ".erofs",
			FsUUID:      testUUID1,
		},
	}
}

func TestStartScriptV2_NoPmemUnchanged(t *testing.T) {
	t.Parallel()
	config, err := cfg.ParseBuilder()
	require.NoError(t, err)

	builder := NewStartScriptBuilder(config)
	versions := Config{KernelVersion: "6.1.0", FirecrackerVersion: "1.4.0"}
	files := createTestSandboxFiles("test-sandbox", "static-id")
	paths := RootfsPaths{TemplateVersion: 2, TemplateID: "template-123", BuildID: "build-456"}

	var want bytes.Buffer
	require.NoError(t, txtTemplate.Must(txtTemplate.New("before").Parse(startScriptV2BeforePmem)).
		Execute(&want, builder.buildArgs(versions, files, paths, "ns-789")))

	for name, pmem := range map[string]*PmemConfig{
		"nil":        nil,
		"no devices": {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			result, err := builder.Build(versions, files, paths, "ns-789", pmem)
			require.NoError(t, err)
			assert.Equal(t, want.String(), result.Value)
			assert.Empty(t, result.InitrdPath)
			assert.Equal(t, "/fc-vm/rootfs.ext4", result.RootfsPath)
			assert.Equal(t, "/fc-vm/6.1.0/vmlinux.bin", result.KernelPath)
		})
	}
}

func TestStartScriptV2_PmemLinks(t *testing.T) {
	t.Parallel()
	config, err := cfg.ParseBuilder()
	require.NoError(t, err)
	config.HostKernelsDir = t.TempDir()

	builder := NewStartScriptBuilder(config)
	versions := Config{KernelVersion: "6.1.0", FirecrackerVersion: "1.4.0"}
	files := createTestSandboxFiles("test-sandbox", "static-id")
	paths := RootfsPaths{TemplateVersion: 2}

	devices := testPmemDevices()
	result, err := builder.Build(versions, files, paths, "ns-789", &PmemConfig{Devices: devices, Root: PmemRootExt4, Initramfs: true})
	require.NoError(t, err)

	hostInitrd := filepath.Join(config.HostKernelsDir, "6.1.0", "initramfs")
	want := fmt.Sprintf(`mount --make-rprivate / &&
mount -t tmpfs tmpfs /fc-vm -o X-mount.mkdir &&

ln -s %s /fc-vm/rootfs.ext4 &&

mkdir -p /fc-vm/6.1.0 &&
ln -s %s /fc-vm/6.1.0/vmlinux.bin &&
mkdir -p /fc-vm/shared-layers/team-1 && ln -s %s %s &&
mkdir -p /fc-vm/shared-layers/team-1 && ln -s %s %s &&
mkdir -p /fc-vm/6.1.0 && ln -s %s /fc-vm/6.1.0/initramfs &&

ip netns exec ns-789 %s --api-sock %s`,
		files.SandboxCacheRootfsLinkPath(config.StorageConfig),
		versions.HostKernelPath(config),
		devices[0].HostPath, devices[0].SandboxPath,
		devices[1].HostPath, devices[1].SandboxPath,
		hostInitrd,
		versions.FirecrackerPath(config), files.SandboxFirecrackerSocketPath(),
	)
	assert.Equal(t, want, result.Value)
	assert.Equal(t, "/fc-vm/6.1.0/initramfs", result.InitrdPath)
}

func TestHostInitrdPath_PrefersArchPath(t *testing.T) {
	t.Parallel()
	config := cfg.BuilderConfig{HostKernelsDir: t.TempDir()}
	versions := Config{KernelVersion: "6.1.0"}

	assert.Equal(t, filepath.Join(config.HostKernelsDir, "6.1.0", "initramfs"), versions.HostInitrdPath(config))

	archDir := filepath.Join(config.HostKernelsDir, "6.1.0", utils.TargetArch())
	require.NoError(t, os.MkdirAll(archDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(archDir, "initramfs"), nil, 0o644))
	assert.Equal(t, filepath.Join(archDir, "initramfs"), versions.HostInitrdPath(config))
}

func TestPmemConfigValidate(t *testing.T) {
	t.Parallel()

	kernels := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(kernels, "6.1.0"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(kernels, "6.1.0", "initramfs"), nil, 0o644))
	withInitrd := cfg.BuilderConfig{HostKernelsDir: kernels}
	noInitrd := cfg.BuilderConfig{HostKernelsDir: t.TempDir()}
	versions := Config{KernelVersion: "6.1.0"}
	v2 := RootfsPaths{TemplateVersion: 2}

	valid := func(edit func(c *PmemConfig)) *PmemConfig {
		c := &PmemConfig{Devices: testPmemDevices(), Root: PmemRootExt4}
		edit(c)

		return c
	}
	nine := make([]PmemDevice, MaxPmemDevices+1)
	for i := range nine {
		nine[i] = testPmemDevices()[0]
		nine[i].ID = fmt.Sprintf("layer%d", i)
	}

	tests := []struct {
		name    string
		pmem    *PmemConfig
		config  cfg.BuilderConfig
		paths   RootfsPaths
		wantErr bool
		is      error
	}{
		{name: "nil", pmem: nil, paths: RootfsPaths{TemplateVersion: 1}},
		{name: "ext4", pmem: valid(func(*PmemConfig) {}), paths: v2},
		{name: "overlay with layout", pmem: valid(func(c *PmemConfig) { c.Root = PmemRootOverlay; c.Layout = 1 }), paths: v2},
		{name: "initramfs present", pmem: valid(func(c *PmemConfig) { c.Initramfs = true }), config: withInitrd, paths: v2},
		{name: "eight devices", pmem: valid(func(c *PmemConfig) { c.Devices = nine[:MaxPmemDevices] }), paths: v2},
		{name: "nine devices", pmem: valid(func(c *PmemConfig) { c.Devices = nine }), paths: v2, wantErr: true, is: ErrPmemDeviceLimit},
		{name: "no devices", pmem: &PmemConfig{Root: PmemRootExt4}, paths: v2, wantErr: true},
		{name: "template version 1", pmem: valid(func(*PmemConfig) {}), paths: RootfsPaths{TemplateVersion: 1}, wantErr: true},
		{name: "underscore id", pmem: valid(func(c *PmemConfig) { c.Devices[0].ID = "layer_0" }), paths: v2, wantErr: true},
		{name: "duplicate id", pmem: valid(func(c *PmemConfig) { c.Devices[1].ID = "layer0" }), paths: v2, wantErr: true},
		{name: "space in sandbox path", pmem: valid(func(c *PmemConfig) { c.Devices[0].SandboxPath = "/fc-vm/a b.erofs" }), paths: v2, wantErr: true},
		{name: "dollar in host path", pmem: valid(func(c *PmemConfig) { c.Devices[0].HostPath = "/x/$HOME.erofs" }), paths: v2, wantErr: true},
		{name: "relative host path", pmem: valid(func(c *PmemConfig) { c.Devices[0].HostPath = "x.erofs" }), paths: v2, wantErr: true},
		{name: "bad fs uuid", pmem: valid(func(c *PmemConfig) { c.Devices[0].FsUUID = "not-a-uuid" }), paths: v2, wantErr: true},
		{name: "overlay without layout", pmem: valid(func(c *PmemConfig) { c.Root = PmemRootOverlay }), paths: v2, wantErr: true},
		{name: "unknown root", pmem: valid(func(c *PmemConfig) { c.Root = "btrfs" }), paths: v2, wantErr: true},
		{name: "initramfs missing", pmem: valid(func(c *PmemConfig) { c.Initramfs = true }), config: noInitrd, paths: v2, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.pmem.validate(versions, tt.config, tt.paths)
			if !tt.wantErr {
				require.NoError(t, err)

				return
			}
			require.Error(t, err)
			if tt.is != nil {
				require.ErrorIs(t, err, tt.is)
			}
		})
	}
}

func TestApplyKernelArgs(t *testing.T) {
	t.Parallel()
	options := ProcessOptions{InitScriptPath: "/sbin/init"}

	t.Run("no layers leaves args unchanged", func(t *testing.T) {
		t.Parallel()
		want := buildKernelArgs(testIPv4, options)
		for _, pmem := range []*PmemConfig{nil, {Root: PmemRootExt4}} {
			args := buildKernelArgs(testIPv4, options)
			pmem.applyKernelArgs(args)
			assert.Equal(t, want, args)
			assert.Equal(t, want.String(), args.String())
		}
	})

	t.Run("ext4 root", func(t *testing.T) {
		t.Parallel()
		base := buildKernelArgs(testIPv4, options)
		args := maps.Clone(base)
		(&PmemConfig{Devices: testPmemDevices(), Root: PmemRootExt4}).applyKernelArgs(args)

		assert.Equal(t, "ext4", args["e2b.root"])
		assert.Equal(t, "layer0:"+testUUID0+",layer1:"+testUUID1, args["e2b.layers"])
		assert.NotContains(t, args, "e2b.layout")
		for k, v := range base {
			assert.Equal(t, v, args[k], "existing parameter %s changed", k)
		}
		assert.Len(t, args, len(base)+2)
	})

	t.Run("overlay root", func(t *testing.T) {
		t.Parallel()
		args := buildKernelArgs(testIPv4, options)
		(&PmemConfig{Devices: testPmemDevices(), Root: PmemRootOverlay, Layout: 1}).applyKernelArgs(args)

		assert.Equal(t, "overlay", args["e2b.root"])
		assert.Equal(t, "1", args["e2b.layout"])
		assert.Contains(t, " "+args.String()+" ", " e2b.layers=layer0:"+testUUID0+",layer1:"+testUUID1+" ")
	})
}

func TestValidateCmdlineArgs_E2BPrefix(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"e2b.layers", "e2b.root", "e2b.layout", "e2b.tools", "e2b.anything"} {
		require.Error(t, ValidateCmdlineArgs(map[string]string{name: "x"}), name)
	}
	for _, name := range []string{"e2b", "e2bx", "xe2b.layers"} {
		require.NoError(t, ValidateCmdlineArgs(map[string]string{name: "1"}), name)
	}

	// A rejected overlay is dropped wholesale, so a flag value cannot inject the layer layout.
	args := buildKernelArgs(testIPv4, ProcessOptions{
		InitScriptPath: "/sbin/init",
		CmdlineArgs:    map[string]string{"psi": "1", "e2b.layers": "layer0:x"},
	})
	assert.NotContains(t, args, "e2b.layers")
	assert.NotContains(t, args, "psi")
}

type fcRequest struct {
	method string
	path   string
	body   map[string]any
}

// startFCStub serves the Firecracker API on a unix socket and records every request.
func startFCStub(t *testing.T) (string, func() []fcRequest) {
	t.Helper()

	dir, err := os.MkdirTemp("", "fc") //nolint:usetesting // t.TempDir embeds the test name and overflows the unix sun_path limit
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	socket := dir + "/fc.sock"
	listener, err := new(net.ListenConfig).Listen(t.Context(), "unix", socket)
	require.NoError(t, err)

	var (
		mu       sync.Mutex
		requests []fcRequest
	)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(data, &body)

		mu.Lock()
		requests = append(requests, fcRequest{method: r.Method, path: r.URL.Path, body: body})
		mu.Unlock()

		w.WriteHeader(http.StatusNoContent)
	})
	server := &http.Server{Handler: handler} //nolint:gosec // no timeouts needed for a stub on a private socket
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	return socket, func() []fcRequest {
		mu.Lock()
		defer mu.Unlock()

		return append([]fcRequest(nil), requests...)
	}
}

func TestSetPmemDevices(t *testing.T) {
	t.Parallel()

	t.Run("no layers sends nothing", func(t *testing.T) {
		t.Parallel()
		socket, requests := startFCStub(t)
		p := &Process{client: newApiClient(socket)}

		require.NoError(t, p.setPmemDevices(t.Context()))
		assert.Empty(t, requests())
	})

	t.Run("puts every layer in order", func(t *testing.T) {
		t.Parallel()
		socket, requests := startFCStub(t)
		devices := testPmemDevices()
		p := &Process{client: newApiClient(socket), pmem: &PmemConfig{Devices: devices, Root: PmemRootExt4}}

		require.NoError(t, p.setPmemDevices(t.Context()))

		got := requests()
		require.Len(t, got, 2)
		for i, d := range devices {
			assert.Equal(t, http.MethodPut, got[i].method)
			assert.Equal(t, "/pmem/"+d.ID, got[i].path)
			assert.Equal(t, map[string]any{
				"id":           d.ID,
				"path_on_host": d.SandboxPath,
				"read_only":    true,
			}, got[i].body, "root_device must be absent (false)")
		}
	})
}

func TestSetBootSource_Initrd(t *testing.T) {
	t.Parallel()

	socket, requests := startFCStub(t)
	client := newApiClient(socket)

	require.NoError(t, client.setBootSource(t.Context(), "quiet", "/fc-vm/6.1.0/vmlinux.bin", ""))
	require.NoError(t, client.setBootSource(t.Context(), "quiet", "/fc-vm/6.1.0/vmlinux.bin", "/fc-vm/6.1.0/initramfs"))

	got := requests()
	require.Len(t, got, 2)
	assert.Equal(t, "/boot-source", got[0].path)
	assert.Equal(t, map[string]any{
		"boot_args":         "quiet",
		"kernel_image_path": "/fc-vm/6.1.0/vmlinux.bin",
	}, got[0].body, "no initramfs: body is the same as before pmem")
	assert.Equal(t, "/fc-vm/6.1.0/initramfs", got[1].body["initrd_path"])
}
