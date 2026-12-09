package openapi

import (
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestEngineVersionLogLineDoesNotLeakBuildSettings(t *testing.T) {
	info := &debug.BuildInfo{
		Main: debug.Module{Path: "example.com/wrapper", Version: "(devel)"},
		Deps: []*debug.Module{{Path: engineModulePath, Version: "v3.0.0", Sum: "h1:secretsum"}},
		Settings: []debug.BuildSetting{
			{Key: "-ldflags", Value: "-X main.apiKey=SECRET_TOKEN_VALUE"},
			{Key: "vcs.revision", Value: "deadbeefdeadbeef"},
		},
	}
	line := engineVersionLogLine(info, true)
	assert.Equal(t, "OpenAPI provider engine: version=v3.0.0", line)
	for _, forbidden := range []string{"SECRET_TOKEN_VALUE", "deadbeefdeadbeef", "secretsum", "example.com/wrapper"} {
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
			expected: "OpenAPI provider engine: version=v3.0.1-0.20261209043541-328aa771c359 requested=v3.0.0 replaced_by=github.com/instaclustr/terraform-provider-openapi/v3",
		},
		{
			name: "replaced by a local folder reported as (devel)",
			info: &debug.BuildInfo{Deps: []*debug.Module{engine("v3.0.0", &debug.Module{
				Path: "/Users/dev/src/terraform-provider-openapi", Version: "(devel)"})}},
			ok:       true,
			expected: "OpenAPI provider engine: version=(devel) requested=v3.0.0 replaced_by=/Users/dev/src/terraform-provider-openapi (local replacement)",
		},
		{
			name: "replaced by a local folder reported without version",
			info: &debug.BuildInfo{Deps: []*debug.Module{engine("v3.0.0", &debug.Module{
				Path: "/Users/dev/src/terraform-provider-openapi", Version: ""})}},
			ok:       true,
			expected: "OpenAPI provider engine: version=(devel) requested=v3.0.0 replaced_by=/Users/dev/src/terraform-provider-openapi (local replacement)",
		},
		{
			name:     "the engine is the main module (the fork's own binary)",
			info:     &debug.BuildInfo{Main: debug.Module{Path: engineModulePath, Version: "(devel)"}, Deps: []*debug.Module{otherDependency}},
			ok:       true,
			expected: "OpenAPI provider engine: version=(devel) (main module)",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, engineVersionLogLine(tc.info, tc.ok))
		})
	}
}
