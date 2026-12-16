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
// returns a line. Every case carries exactly one value after "version=": the pinned version as written in the wrapper's
// replace statement (or the required version when nothing is replaced), "(devel)" for a local folder or when the engine is
// the main module without a version, and "unknown" when the build information is missing. The possible shapes are listed in
// specs/002-engine-version-only/contracts/log-line.md.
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
			return fmt.Sprintf("%sversion=(devel)", engineVersionLogPrefix)
		}
		return fmt.Sprintf("%sversion=%s", engineVersionLogPrefix, dependency.Replace.Version)
	}
	if info.Main.Path == engineModulePath {
		version := info.Main.Version
		if version == "" {
			version = "(devel)"
		}
		return fmt.Sprintf("%sversion=%s", engineVersionLogPrefix, version)
	}
	return unknown
}
