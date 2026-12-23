package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"neutron/internal/model"
)

const (
	maxRerunEnvVars     = 100
	maxEnvKeyLength     = 253
	maxEnvValueLength   = 8192
	maxRerunRequestBody = 1 << 20 // 1 MiB
	// maxStoredRerunJSONBytes matches the MySQL TEXT column capacity for
	// neutron_job.spec and neutron_job.params. Checking the serialized size of
	// both fields before launch turns an eventual DB write failure (503) or
	// silent truncation into a clear 400.
	maxStoredRerunJSONBytes = 65535
)

// reservedEnvNames are the system/derived environment variables injected by
// the launcher from the task spec, trigger metadata, server config, or the
// Kubernetes downward API (classification classes B and C). Reruns may modify
// or remove only existing user-trigger variables (class A, stored in
// spec.QueryParams) and add new non-reserved variables. Existing system
// variables are immutable: an override or removal of a reserved name is
// rejected so a rerun cannot change the task's identity, credentials, or
// platform flags.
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

// sortedReservedEnvNames returns the reserved names for the status response, so
// the SPA validates against the backend's list instead of maintaining a copy.
func sortedReservedEnvNames() []string {
	names := make([]string, 0, len(reservedEnvNames))
	for name := range reservedEnvNames {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// rerunEnvOverrides exists so a null value in env_overrides is rejected
// instead of silently decoding into an empty string. A null entry would
// otherwise clear a previously set variable and run the job with the wrong
// (often default) input.
type rerunEnvOverrides map[string]string

func (o *rerunEnvOverrides) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		return errors.New("env_overrides must be a JSON object")
	}
	var raw map[string]*string
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return errors.New("env_overrides must be a JSON object of string values")
	}
	keys := make([]string, 0, len(raw))
	for key := range raw {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make(rerunEnvOverrides, len(raw))
	for _, key := range keys {
		if raw[key] == nil {
			return fmt.Errorf("environment variable %q value cannot be null", key)
		}
		out[key] = *raw[key]
	}
	*o = out
	return nil
}

// rerunEnvRequest is the optional body of POST /api/jobs/:jobName/rerun.
// env_overrides are applied on top of the original spec's query_params and
// env_remove deletes inherited keys from the effective environment.
type rerunEnvRequest struct {
	EnvOverrides rerunEnvOverrides `json:"env_overrides"`
	EnvRemove    []string          `json:"env_remove"`
}

// parseRerunEnvRequest reads the optional rerun body. An empty body is not an
// error: hasBody is false and the caller preserves the original spec unchanged.
// Unknown fields, trailing data and a top-level null are rejected so a typo
// like {"env": ...} cannot silently launch a real rerun with the old values.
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
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return req, false, nil
	}

	var parsed *rerunEnvRequest
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&parsed); err != nil {
		return req, false, fmt.Errorf("invalid request body: %w", err)
	}
	if parsed == nil {
		return req, false, errors.New("invalid request body: must be a JSON object")
	}
	var trailing interface{}
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("unexpected trailing data")
		}
		return req, false, fmt.Errorf("invalid request body: %v", err)
	}
	return *parsed, true, nil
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

// rerunEnvClass classifies a variable key for rerun edits.
type rerunEnvClass int

const (
	rerunEnvUserExisting       rerunEnvClass = iota // class A: already in spec.query_params
	rerunEnvLegacySystemShadow                      // reserved name present in legacy QueryParams
	rerunEnvSystem                                  // classes B/C: launcher-injected system variable
	rerunEnvNew                                     // new user variable
)

// classifyRerunEnvKey makes the edit policy explicit: existing trigger params
// are modifiable, launcher system variables are immutable, and other keys are
// new additions. A legacy webhook query param that shadows a reserved name is
// removable (it only drops the shadow), but remains non-modifiable.
func classifyRerunEnvKey(base map[string]string, key string) rerunEnvClass {
	_, inBase := base[key]
	_, reserved := reservedEnvNames[key]
	if reserved {
		if inBase {
			return rerunEnvLegacySystemShadow
		}
		return rerunEnvSystem
	}
	if inBase {
		return rerunEnvUserExisting
	}
	return rerunEnvNew
}

// applyRerunEnv computes the effective environment for a rerun from the
// original spec's query_params plus the requested overrides/removals. The
// returned map is always a fresh copy and never shares storage with base.
func applyRerunEnv(base map[string]string, req rerunEnvRequest) (map[string]string, error) {
	removeSet := make(map[string]struct{}, len(req.EnvRemove))
	for _, key := range req.EnvRemove {
		switch classifyRerunEnvKey(base, key) {
		case rerunEnvUserExisting, rerunEnvLegacySystemShadow:
			// Class A: a user variable from the original trigger (including a
			// legacy webhook query param that happened to shadow a system name
			// or has an invalid env name) can be removed.
			removeSet[key] = struct{}{}
		case rerunEnvSystem:
			// A system/derived variable that does not live in QueryParams is
			// immutable; silently ignoring this removal would hide the attempt.
			return nil, fmt.Errorf("environment variable %q is reserved and cannot be removed", key)
		default:
			// Keys absent from base still need a valid name; removing an absent
			// user variable remains an idempotent no-op. Track it in removeSet
			// so overriding and removing the same key is still rejected.
			if !isValidEnvName(key) {
				return nil, fmt.Errorf("invalid environment variable name: %q", key)
			}
			removeSet[key] = struct{}{}
		}
	}

	for key, value := range req.EnvOverrides {
		if !isValidEnvName(key) {
			return nil, fmt.Errorf("invalid environment variable name: %q", key)
		}
		switch classifyRerunEnvKey(base, key) {
		case rerunEnvSystem, rerunEnvLegacySystemShadow:
			// Existing system/derived variables (classes B/C) cannot be
			// modified, even if a legacy query param shadowed the name; a new
			// variable cannot reuse their name either.
			return nil, fmt.Errorf("environment variable %q is reserved and cannot be modified", key)
		}
		if len(value) > maxEnvValueLength {
			return nil, fmt.Errorf("environment variable %q value is too long (max %d bytes)", key, maxEnvValueLength)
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

// rerunEnvDiff is the set of variable names whose values actually changed
// between the base and effective environment.
type rerunEnvDiff struct {
	Changed []string // added or modified keys, sorted
	Removed []string // removed keys, sorted
}

func (d rerunEnvDiff) HasChanges() bool {
	return len(d.Changed) > 0 || len(d.Removed) > 0
}

// diffRerunEnv compares base and effective environments. Only actual changes
// count: overriding a key with its existing value, or removing a key that was
// not present, produces no diff.
func diffRerunEnv(base, effective map[string]string) rerunEnvDiff {
	var diff rerunEnvDiff
	for key, value := range effective {
		baseValue, existed := base[key]
		if !existed || baseValue != value {
			diff.Changed = append(diff.Changed, key)
		}
	}
	for key := range base {
		if _, exists := effective[key]; !exists {
			diff.Removed = append(diff.Removed, key)
		}
	}
	sort.Strings(diff.Changed)
	sort.Strings(diff.Removed)
	return diff
}

// rerunEnvSummary formats the actual env diff for the trigger notification.
// Only variable names are included — values can be sensitive and the
// notification may go to a group chat.
func rerunEnvSummary(diff rerunEnvDiff) string {
	parts := make([]string, 0, len(diff.Changed)+len(diff.Removed))
	parts = append(parts, diff.Changed...)
	for _, key := range diff.Removed {
		parts = append(parts, key+"(移除)")
	}
	return strings.Join(parts, ", ")
}

// isPublishJobName mirrors the SPA's release-job detection (the existing
// naming convention treats any job containing "publish" as a release job).
func isPublishJobName(jobName string) bool {
	return strings.Contains(strings.ToLower(jobName), "publish")
}

// validateRerunSpecSize checks the serialized sizes of the fields persisted to
// neutron_job.spec and neutron_job.params (both MySQL TEXT, 65,535 bytes).
func validateRerunSpecSize(spec model.JobSpec) error {
	specJSON := marshalSpec(spec)
	if len(specJSON) > maxStoredRerunJSONBytes {
		return fmt.Errorf("rerun job spec is too large to store (%d bytes, max %d)", len(specJSON), maxStoredRerunJSONBytes)
	}
	paramsJSON := marshalParams(paramsFromSpec(spec))
	if len(paramsJSON) > maxStoredRerunJSONBytes {
		return fmt.Errorf("rerun job params are too large to store (%d bytes, max %d)", len(paramsJSON), maxStoredRerunJSONBytes)
	}
	return nil
}

// prepareRerunSpec builds the spec the new run will snapshot. It applies the
// optional environment adjustments and enforces the rerun invariants:
//   - publish jobs may only be rerun as-is, never with changed inputs;
//   - the serialized spec and params fit the DB columns.
func prepareRerunSpec(base model.JobSpec, req rerunEnvRequest, hasEnvBody bool) (model.JobSpec, rerunEnvDiff, error) {
	next := base
	var diff rerunEnvDiff
	if hasEnvBody {
		effective, err := applyRerunEnv(base.QueryParams, req)
		if err != nil {
			return base, diff, err
		}
		diff = diffRerunEnv(base.QueryParams, effective)
		if diff.HasChanges() && isPublishJobName(base.JobName) {
			return base, diff, fmt.Errorf("environment variables of publish job %q cannot be changed on rerun; rerun it as-is instead", base.JobName)
		}
		next.QueryParams = effective
	}
	if err := validateRerunSpecSize(next); err != nil {
		return base, diff, err
	}
	return next, diff, nil
}
