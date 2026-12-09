package openapi

import (
	"fmt"
	"runtime/debug"
)

const engineVersionLogPrefix = "OpenAPI provider engine: "

// engineModulePath is the module path under which the wrapper projects import this OpenAPI provider engine.
const engineModulePath = "github.com/dikhan/terraform-provider-openapi/v3"

// engineVersionLogLine builds the text logged (after the "[DEBUG] " marker) to tell which version of the OpenAPI
// provider engine is compiled into the running binary, as resolved by the build (so a "replace" statement in the wrapper's
// go.mod is reflected). It is a pure function of the build information, never panics on nil or empty data and always
// returns a line. The possible shapes are listed in specs/001-log-engine-version/contracts/log-line.md.
func engineVersionLogLine(info *debug.BuildInfo, ok bool) string {
	unknown := fmt.Sprintf("%sversion=unknown", engineVersionLogPrefix)
	if !ok || info == nil {
		return unknown
	}
	for _, dependency := range info.Deps {
		if dependency == nil || dependency.Path != engineModulePath {
			continue
		}
		if dependency.Replace == nil {
			return fmt.Sprintf("%sversion=%s", engineVersionLogPrefix, dependency.Version)
		}
		if dependency.Replace.Path == "" && dependency.Replace.Version == "" {
			return unknown
		}
		if dependency.Replace.Version == "" || dependency.Replace.Version == "(devel)" {
			return fmt.Sprintf("%sversion=(devel) requested=%s replaced_by=%s (local replacement)", engineVersionLogPrefix, dependency.Version, dependency.Replace.Path)
		}
		return fmt.Sprintf("%sversion=%s requested=%s replaced_by=%s", engineVersionLogPrefix, dependency.Replace.Version, dependency.Version, dependency.Replace.Path)
	}
	if info.Main.Path == engineModulePath {
		version := info.Main.Version
		if version == "" {
			version = "(devel)"
		}
		return fmt.Sprintf("%sversion=%s (main module)", engineVersionLogPrefix, version)
	}
	return unknown
}
