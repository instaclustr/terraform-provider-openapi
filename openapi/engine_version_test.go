package openapi

import (
	"runtime/debug"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestEngineVersionLogLineDoesNotLeakBuildInformation: the line carries only the version, nothing else of the build information
// (the build settings, which hold the linker flags, are covered by engine_version_settings_test.go on Go 1.18 and later)
func TestEngineVersionLogLineDoesNotLeakBuildInformation(t *testing.T) {
	info := &debug.BuildInfo{
		Main: debug.Module{Path: "example.com/wrapper", Version: "(devel)"},
		Deps: []*debug.Module{{Path: engineModulePath, Version: "v3.0.0", Sum: "h1:secretsum"}},
	}
	line := engineVersionLogLine(info, true)
	assert.Equal(t, "OpenAPI provider engine: version=v3.0.0", line)
	for _, forbidden := range []string{"secretsum", "example.com/wrapper"} {
		assert.NotContains(t, line, forbidden)
	}
}

func TestEngineVersionLogLineUnknown(t *testing.T) {
	unknown := "OpenAPI provider engine: version=unknown"
	testCases := []struct {
		name string
		info *debug.BuildInfo
		ok   bool
	}{
		{name: "no build information", info: nil, ok: false},
		{name: "nil info reported as available", info: nil, ok: true},
		{name: "build information reported as not available", info: &debug.BuildInfo{Deps: []*debug.Module{{Path: engineModulePath, Version: "v3.0.0"}}}, ok: false},
		{name: "no dependencies", info: &debug.BuildInfo{}, ok: true},
		{name: "engine not among the dependencies", info: &debug.BuildInfo{Deps: []*debug.Module{{Path: "github.com/some/other", Version: "v1.0.0"}}}, ok: true},
		{name: "nil entries in the dependencies", info: &debug.BuildInfo{Deps: []*debug.Module{nil, nil}}, ok: true},
		{
			name: "replacement with neither path nor version",
			info: &debug.BuildInfo{Deps: []*debug.Module{{Path: engineModulePath, Version: "v3.0.0", Replace: &debug.Module{}}}},
			ok:   true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NotPanics(t, func() {
				assert.Equal(t, unknown, engineVersionLogLine(tc.info, tc.ok))
			})
		})
	}
}

// TestEngineVersionLogLineHasOneVersionOnly covers specs/002-engine-version-only (FR-001 to FR-003): the line carries the
// pinned version exactly as written and nothing else next to it.
func TestEngineVersionLogLineHasOneVersionOnly(t *testing.T) {
	const pinned = "v3.0.1-0.20261209043541-328aa771c359"
	info := &debug.BuildInfo{Deps: []*debug.Module{{
		Path: engineModulePath, Version: "v3.0.0",
		Replace: &debug.Module{Path: "github.com/instaclustr/terraform-provider-openapi/v3", Version: pinned},
	}}}
	line := engineVersionLogLine(info, true)
	assert.Equal(t, "OpenAPI provider engine: version="+pinned, line, "the pinned version, unchanged and untrimmed")
	for _, forbidden := range []string{"requested", "replaced_by", "v3.0.0", "github.com/instaclustr", " (", "local replacement", "main module"} {
		assert.NotContains(t, line, forbidden)
	}
	assert.True(t, strings.HasSuffix(line, pinned), "nothing follows the version")

	// FR-004: a local folder has no version, so only the marker is shown, never the folder
	local := &debug.BuildInfo{Deps: []*debug.Module{{
		Path: engineModulePath, Version: "v3.0.0",
		Replace: &debug.Module{Path: "/Users/dev/src/terraform-provider-openapi", Version: "(devel)"},
	}}}
	localLine := engineVersionLogLine(local, true)
	assert.Equal(t, "OpenAPI provider engine: version=(devel)", localLine)
	for _, forbidden := range []string{"/Users/dev", "local replacement", "requested", "replaced_by"} {
		assert.NotContains(t, localLine, forbidden)
	}

	// FR-003: the engine's own binary shows no suffix either
	mainModule := &debug.BuildInfo{Main: debug.Module{Path: engineModulePath, Version: "(devel)"}}
	assert.NotContains(t, engineVersionLogLine(mainModule, true), "main module")
}

func TestEngineVersionLogLine(t *testing.T) {
	otherDependency := &debug.Module{Path: "github.com/some/other", Version: "v1.2.3"}
	engine := func(version string, replace *debug.Module) *debug.Module {
		return &debug.Module{Path: engineModulePath, Version: version, Replace: replace}
	}

	testCases := []struct {
		name     string
		info     *debug.BuildInfo
		ok       bool
		expected string
	}{
		{
			name:     "released version, no replace",
			info:     &debug.BuildInfo{Deps: []*debug.Module{otherDependency, engine("v3.0.0", nil)}},
			ok:       true,
			expected: "OpenAPI provider engine: version=v3.0.0",
		},
		{
			name: "replaced by a pushed commit, the pseudo-version is printed unchanged",
			info: &debug.BuildInfo{Deps: []*debug.Module{otherDependency, engine("v3.0.0", &debug.Module{
				Path: "github.com/instaclustr/terraform-provider-openapi/v3", Version: "v3.0.1-0.20261209043541-328aa771c359"})}},
			ok:       true,
			expected: "OpenAPI provider engine: version=v3.0.1-0.20261209043541-328aa771c359",
		},
		{
			name: "replaced by a released fork version",
			info: &debug.BuildInfo{Deps: []*debug.Module{engine("v3.0.0", &debug.Module{
				Path: "github.com/instaclustr/terraform-provider-openapi/v3", Version: "v3.0.2"})}},
			ok:       true,
			expected: "OpenAPI provider engine: version=v3.0.2",
		},
		{
			name: "replaced by a local folder reported as (devel)",
			info: &debug.BuildInfo{Deps: []*debug.Module{engine("v3.0.0", &debug.Module{
				Path: "/Users/dev/src/terraform-provider-openapi", Version: "(devel)"})}},
			ok:       true,
			expected: "OpenAPI provider engine: version=(devel)",
		},
		{
			name: "replaced by a local folder reported without version",
			info: &debug.BuildInfo{Deps: []*debug.Module{engine("v3.0.0", &debug.Module{
				Path: "/Users/dev/src/terraform-provider-openapi", Version: ""})}},
			ok:       true,
			expected: "OpenAPI provider engine: version=(devel)",
		},
		{
			name:     "the engine is the main module (the fork's own binary)",
			info:     &debug.BuildInfo{Main: debug.Module{Path: engineModulePath, Version: "(devel)"}, Deps: []*debug.Module{otherDependency}},
			ok:       true,
			expected: "OpenAPI provider engine: version=(devel)",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, engineVersionLogLine(tc.info, tc.ok))
		})
	}
}
