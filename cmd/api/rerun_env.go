package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
)

const (
	maxRerunEnvVars     = 100
	maxEnvKeyLength     = 253
	maxEnvValueLength   = 8192
	maxRerunRequestBody = 1 << 20 // 1 MiB
)

// reservedEnvNames are the variables the launcher itself injects into every
// pipeline container. Allowing a rerun override to set one would silently break
// the runner (wrong job key, broken reporting URL, leaked/shadowed credentials),
// so overrides for these names are rejected. Inherited values from an older webhook
// are left alone so existing jobs remain rerunnable.
var reservedEnvNames = map[string]struct{}{
	"CODEBASE_TOKEN":       {},
	"CODEBASE_URL":         {},
	"PROJECT_ID":           {},
	"PROJECT_NAME":         {},
	"COMMIT_SHA":           {},
	"REPORT_SHA":           {},
	"TRIGGER":              {},
	"CODE_REF":             {},
	"JOB_NAME":             {},
	"FULL_JOB_NAME":        {},
	"GIT_REPO_URL":         {},
	"GIT_PRIVATE_KEY":      {},
	"PIPELINE_URL":         {},
	"NEUTRON_API_URL":      {},
	"POD_NAME":             {},
	"POD_NAMESPACE":        {},
	"SKIP_TRIGGER_CHECK":   {},
	"SKIP_PLATFORM_REPORT": {},
	"RUNNER_PLATFORM":      {},
	"SKIP_TLS_VERIFY":      {},
	"TARGET_BRANCH":        {},
}

// rerunEnvRequest is the optional body of POST /api/jobs/:jobName/rerun.
// env_overrides are applied on top of the original spec's query_params and
// env_remove deletes inherited keys from the effective environment.
type rerunEnvRequest struct {
	EnvOverrides map[string]string `json:"env_overrides"`
	EnvRemove    []string          `json:"env_remove"`
}

// parseRerunEnvRequest reads the optional rerun body. An empty body is not an
// error: hasBody is false and the caller preserves the original spec unchanged.
func parseRerunEnvRequest(r io.Reader) (req rerunEnvRequest, hasBody bool, err error) {
	if r == nil {
		return req, false, nil
	}
	body, err := io.ReadAll(io.LimitReader(r, maxRerunRequestBody+1))
	if err != nil {
		return req, false, fmt.Errorf("failed to read request body: %w", err)
	}
	if len(body) > maxRerunRequestBody {
		return req, false, errors.New("request body too large")
	}
	if strings.TrimSpace(string(body)) == "" {
		return req, false, nil
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return req, false, fmt.Errorf("invalid request body: %w", err)
	}
	return req, true, nil
}

func isValidEnvName(name string) bool {
	if name == "" || len(name) > maxEnvKeyLength {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isLetter := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
		if i == 0 {
			if !isLetter && c != '_' {
				return false
			}
			continue
		}
		if !isLetter && !(c >= '0' && c <= '9') && c != '_' {
			return false
		}
	}
	return true
}

// applyRerunEnv computes the effective environment for a rerun from the
// original spec's query_params plus the requested overrides/removals. The
// returned map is always a fresh copy and never shares storage with base.
func applyRerunEnv(base map[string]string, req rerunEnvRequest) (map[string]string, error) {
	removeSet := make(map[string]struct{}, len(req.EnvRemove))
	for _, key := range req.EnvRemove {
		if !isValidEnvName(key) {
			return nil, fmt.Errorf("invalid environment variable name: %q", key)
		}
		// Removing a reserved name from the inherited query_params is safe:
		// it only drops an old webhook override, the launcher still injects
		// its own system variables. Only setting one is rejected below.
		removeSet[key] = struct{}{}
	}

	for key, value := range req.EnvOverrides {
		if !isValidEnvName(key) {
			return nil, fmt.Errorf("invalid environment variable name: %q", key)
		}
		if _, reserved := reservedEnvNames[key]; reserved {
			return nil, fmt.Errorf("environment variable %q is reserved", key)
		}
		if len(value) > maxEnvValueLength {
			return nil, fmt.Errorf("environment variable %q value is too long (max %d)", key, maxEnvValueLength)
		}
		if _, conflict := removeSet[key]; conflict {
			return nil, fmt.Errorf("environment variable %q cannot be both overridden and removed", key)
		}
	}

	effective := make(map[string]string, len(base)+len(req.EnvOverrides))
	for key, value := range base {
		effective[key] = value
	}
	for key := range removeSet {
		delete(effective, key)
	}
	for key, value := range req.EnvOverrides {
		effective[key] = value
	}
	if len(req.EnvOverrides) > 0 && len(effective) > maxRerunEnvVars {
		return nil, fmt.Errorf("too many environment variables (max %d)", maxRerunEnvVars)
	}
	if len(effective) == 0 {
		return nil, nil
	}
	return effective, nil
}

// rerunEnvSummary formats the env adjustments for the trigger notification.
// Only variable names are included — values can be sensitive and the
// notification may go to a group chat.
func rerunEnvSummary(req rerunEnvRequest) string {
	overrideKeys := make([]string, 0, len(req.EnvOverrides))
	for key := range req.EnvOverrides {
		overrideKeys = append(overrideKeys, key)
	}
	sort.Strings(overrideKeys)

	removeSeen := make(map[string]struct{}, len(req.EnvRemove))
	removeKeys := make([]string, 0, len(req.EnvRemove))
	for _, key := range req.EnvRemove {
		if _, exists := req.EnvOverrides[key]; exists {
			continue
		}
		if _, dup := removeSeen[key]; dup {
			continue
		}
		removeSeen[key] = struct{}{}
		removeKeys = append(removeKeys, key)
	}
	sort.Strings(removeKeys)

	parts := make([]string, 0, len(overrideKeys)+len(removeKeys))
	parts = append(parts, overrideKeys...)
	for _, key := range removeKeys {
		parts = append(parts, key+"(移除)")
	}
	return strings.Join(parts, ", ")
}
