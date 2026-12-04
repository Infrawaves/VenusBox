//go:build linux

package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	templatemanager "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
)

// pmemStaticLayers is where from-image builds get their pmem layout until builds produce
// layers themselves: a JSON file (PMEM_STATIC_LAYERS_FILE) of metadata.PmemLayout entries
// keyed by template ID. Only template-manager reads it, once per build, like the cmdline
// flag; after that the layout travels in template metadata and the orchestrator never reads
// the file. Remove this file and the setting once W9 (sealing) produces layers.
type pmemStaticLayers struct {
	entries       map[string]json.RawMessage
	builderConfig cfg.BuilderConfig
}

// loadPmemStaticLayers reads the file at template-manager start. No file configured is nil.
// A file that cannot be read or is not JSON fails the start: falling back to "no layers"
// would build templates that silently lack theirs. Entries are decoded per build, so one
// broken entry fails only its own template's builds.
func loadPmemStaticLayers(config cfg.BuilderConfig) (*pmemStaticLayers, error) {
	path := config.PmemStaticLayersFile
	if path == "" {
		return nil, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read pmem static layers file: %w", err)
	}

	var entries map[string]json.RawMessage
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, fmt.Errorf("parse pmem static layers file %s: %w", path, err)
	}

	return &pmemStaticLayers{entries: entries, builderConfig: config}, nil
}

// buildPmemLayout is the pmem layout of a build. A build from another template inherits its
// parent's layers in the base phase, so only from-image builds look in the file.
func (s *ServerStore) buildPmemLayout(cfg *templatemanager.TemplateConfig, kernelVersion string) (*metadata.PmemLayout, error) {
	if cfg.GetFromTemplate() != nil {
		return nil, nil
	}

	return s.pmemStatic.layout(cfg.GetTemplateID(), kernelVersion)
}

// layout is the pmem layout a from-image build of templateID boots with on kernelVersion, or
// nil when the template is not listed. The entry names the layers; the initramfs is the one of
// the build's kernel, so the entry must not carry one.
func (p *pmemStaticLayers) layout(templateID, kernelVersion string) (*metadata.PmemLayout, error) {
	if p == nil {
		return nil, nil
	}
	raw, ok := p.entries[templateID]
	if !ok {
		return nil, nil
	}

	var layout metadata.PmemLayout
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&layout); err != nil {
		return nil, fmt.Errorf("pmem static layers entry of template %s: %w", templateID, err)
	}
	if layout.Initramfs != nil {
		return nil, errors.New("pmem static layers entry of template " + templateID + " sets initramfs; it is taken from the build kernel")
	}

	digest, err := fc.Config{KernelVersion: kernelVersion}.HostInitramfsDigest(p.builderConfig)
	if err != nil {
		return nil, fmt.Errorf("template %s has pmem layers: %w", templateID, err)
	}

	withInitramfs := layout.WithInitramfs(metadata.PmemInitramfs{Version: kernelVersion, Digest: digest})
	if err := withInitramfs.Validate(kernelVersion); err != nil {
		return nil, fmt.Errorf("pmem static layers entry of template %s: %w", templateID, err)
	}

	return withInitramfs, nil
}
