//go:build go1.18
// +build go1.18

package openapi

import (
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestEngineVersionLogLineDoesNotLeakBuildSettings: the build settings (linker flags, revision) are never in the line. The
// Settings field of debug.BuildInfo exists from Go 1.18, so this test only builds there (the CI of this repository also runs
// Go 1.17).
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
