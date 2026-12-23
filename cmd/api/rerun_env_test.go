package main

import (
	"reflect"
	"strings"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"

	"neutron/internal/model"
)

func TestParseRerunEnvRequest(t *testing.T) {
	cases := []struct {
		name        string
		body        string
		wantBody    bool
		wantErr     bool
		errContains string
	}{
		{name: "empty", body: "", wantBody: false},
		{name: "whitespace", body: "  \n\t", wantBody: false},
		{name: "valid", body: `{"env_overrides":{"DEPLOY_ENV":"staging"},"env_remove":["OLD"]}`, wantBody: true},
		{name: "empty object", body: `{}`, wantBody: true},
		{name: "invalid json", body: `{`, wantBody: false, wantErr: true},
		{name: "unknown field env", body: `{"env":{"DEPLOY_ENV":"staging"}}`, wantBody: false, wantErr: true},
		{name: "unknown field typo", body: `{"env_override":{"DEPLOY_ENV":"staging"}}`, wantBody: false, wantErr: true},
		{name: "trailing data", body: `{} {}`, wantBody: false, wantErr: true},
		{name: "trailing garbage", body: `{} extra`, wantBody: false, wantErr: true},
		{name: "top-level null", body: `null`, wantBody: false, wantErr: true},
		{name: "top-level array", body: `[]`, wantBody: false, wantErr: true},
		{name: "non-string override value", body: `{"env_overrides":{"DEP_BRANCH":123}}`, wantBody: false, wantErr: true, errContains: `string values`},
		{name: "null env_overrides object", body: `{"env_overrides":null}`, wantBody: false, wantErr: true, errContains: `env_overrides`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, hasBody, err := parseRerunEnvRequest(strings.NewReader(tc.body))
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.errContains != "" && (err == nil || !strings.Contains(err.Error(), tc.errContains)) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.errContains)
			}
			if hasBody != tc.wantBody {
				t.Fatalf("hasBody = %v, want %v", hasBody, tc.wantBody)
			}
			if tc.name == "valid" {
				if req.EnvOverrides["DEPLOY_ENV"] != "staging" {
					t.Errorf("overrides = %v", req.EnvOverrides)
				}
				if !reflect.DeepEqual(req.EnvRemove, []string{"OLD"}) {
					t.Errorf("remove = %v", req.EnvRemove)
				}
			}
		})
	}
}

func TestRerunEnvOverrideNullEmptyAndOmitted(t *testing.T) {
	base := map[string]string{"DEP_BRANCH": "main"}

	t.Run("null is rejected", func(t *testing.T) {
		_, _, err := parseRerunEnvRequest(strings.NewReader(`{"env_overrides":{"DEP_BRANCH":null}}`))
		if err == nil || !strings.Contains(err.Error(), "DEP_BRANCH") || !strings.Contains(err.Error(), "null") {
			t.Fatalf("err = %v, want null rejection naming DEP_BRANCH", err)
		}
	})

	t.Run("empty string sets empty value", func(t *testing.T) {
		req, hasBody, err := parseRerunEnvRequest(strings.NewReader(`{"env_overrides":{"DEP_BRANCH":""}}`))
		if err != nil || !hasBody {
			t.Fatalf("parse: hasBody=%v err=%v", hasBody, err)
		}
		got, err := applyRerunEnv(base, req)
		if err != nil {
			t.Fatalf("applyRerunEnv: %v", err)
		}
		v, ok := got["DEP_BRANCH"]
		if !ok || v != "" {
			t.Errorf("effective = %v, want DEP_BRANCH set to empty string", got)
		}
	})

	t.Run("omitted key keeps original value", func(t *testing.T) {
		req, hasBody, err := parseRerunEnvRequest(strings.NewReader(`{}`))
		if err != nil || !hasBody {
			t.Fatalf("parse: hasBody=%v err=%v", hasBody, err)
		}
		got, err := applyRerunEnv(base, req)
		if err != nil {
			t.Fatalf("applyRerunEnv: %v", err)
		}
		if got["DEP_BRANCH"] != "main" {
			t.Errorf("effective = %v, want DEP_BRANCH preserved as main", got)
		}
	})
}

func TestParseRerunEnvRequestTooLarge(t *testing.T) {
	body := strings.Repeat("a", maxRerunRequestBody+1)
	if _, _, err := parseRerunEnvRequest(strings.NewReader(body)); err == nil {
		t.Fatal("expected an error for an oversized request body")
	}
}

func TestApplyRerunEnv(t *testing.T) {
	t.Run("override add and remove without mutating base", func(t *testing.T) {
		base := map[string]string{
			"DEPLOY_ENV": "prod",
			"OLD_FLAG":   "0",
			"KEEP":       "same",
		}
		got, err := applyRerunEnv(base, rerunEnvRequest{
			EnvOverrides: map[string]string{"DEPLOY_ENV": "staging", "NEW_FLAG": "1"},
			EnvRemove:    []string{"OLD_FLAG", "NOT_PRESENT"},
		})
		if err != nil {
			t.Fatalf("applyRerunEnv error: %v", err)
		}
		want := map[string]string{"DEPLOY_ENV": "staging", "KEEP": "same", "NEW_FLAG": "1"}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("effective = %v, want %v", got, want)
		}
		if base["DEPLOY_ENV"] != "prod" || base["OLD_FLAG"] != "0" {
			t.Errorf("base map was mutated: %v", base)
		}
		if len(got) > 0 && len(base) > 0 {
			got["KEEP"] = "changed"
			if base["KEEP"] != "same" {
				t.Error("effective map shares storage with base")
			}
		}
	})

	t.Run("empty value is allowed", func(t *testing.T) {
		got, err := applyRerunEnv(nil, rerunEnvRequest{EnvOverrides: map[string]string{"EMPTY": ""}})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if v, ok := got["EMPTY"]; !ok || v != "" {
			t.Errorf("effective = %v, want EMPTY present with empty value", got)
		}
	})

	t.Run("removing everything yields nil", func(t *testing.T) {
		got, err := applyRerunEnv(map[string]string{"A": "1"}, rerunEnvRequest{EnvRemove: []string{"A"}})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != nil {
			t.Errorf("effective = %v, want nil", got)
		}
	})

	t.Run("same key override and remove is rejected", func(t *testing.T) {
		_, err := applyRerunEnv(nil, rerunEnvRequest{
			EnvOverrides: map[string]string{"A": "1"},
			EnvRemove:    []string{"A"},
		})
		if err == nil || !strings.Contains(err.Error(), "both overridden and removed") {
			t.Fatalf("err = %v, want conflict error", err)
		}
	})

	t.Run("invalid names are rejected", func(t *testing.T) {
		bad := []string{"", "1BAD", "BAD-KEY", "BAD KEY", strings.Repeat("A", maxEnvKeyLength+1)}
		for _, key := range bad {
			if _, err := applyRerunEnv(nil, rerunEnvRequest{EnvOverrides: map[string]string{key: "v"}}); err == nil {
				t.Errorf("override key %q accepted, want error", key)
			}
			if _, err := applyRerunEnv(nil, rerunEnvRequest{EnvRemove: []string{key}}); err == nil {
				t.Errorf("remove key %q accepted, want error", key)
			}
		}
	})

	t.Run("reserved names cannot be overridden but legacy base shadows can be removed", func(t *testing.T) {
		for _, key := range []string{"FULL_JOB_NAME", "NEUTRON_API_URL", "CODEBASE_TOKEN", "TARGET_BRANCH"} {
			if _, err := applyRerunEnv(nil, rerunEnvRequest{EnvOverrides: map[string]string{key: "x"}}); err == nil || !strings.Contains(err.Error(), "reserved") {
				t.Errorf("override %q err = %v, want reserved error", key, err)
			}
			// A legacy base shadow must still not allow modifying the system
			// variable through env_overrides.
			if _, err := applyRerunEnv(map[string]string{key: "legacy"}, rerunEnvRequest{EnvOverrides: map[string]string{key: "evil"}}); err == nil || !strings.Contains(err.Error(), "reserved") {
				t.Errorf("override base-shadow %q err = %v, want reserved error", key, err)
			}
			// A reserved name that does not exist in the trigger env is a
			// system variable and cannot be removed.
			if _, err := applyRerunEnv(map[string]string{"KEEP": "1"}, rerunEnvRequest{EnvRemove: []string{key}}); err == nil || !strings.Contains(err.Error(), "reserved") {
				t.Errorf("remove non-base %q err = %v, want reserved error", key, err)
			}
			// A historical webhook query param shadowing a reserved name is
			// still class A and may be removed, restoring the system value.
			got, err := applyRerunEnv(map[string]string{key: "legacy", "KEEP": "1"}, rerunEnvRequest{EnvRemove: []string{key}})
			if err != nil {
				t.Errorf("remove inherited-shadow %q returned error: %v", key, err)
			} else if _, exists := got[key]; exists || got["KEEP"] != "1" {
				t.Errorf("remove inherited-shadow %q effective = %v, want key removed and KEEP preserved", key, got)
			}
		}
	})

	t.Run("only user trigger env can be modified and new vars can be added", func(t *testing.T) {
		base := map[string]string{
			"DEPLOY_ENV": "prod",
			"TEST_SUITE": "full",
		}
		got, err := applyRerunEnv(base, rerunEnvRequest{
			EnvOverrides: map[string]string{
				"TEST_SUITE":   "smoke", // existing class A variable: allowed
				"FEATURE_FLAG": "on",    // brand-new variable: allowed
			},
			EnvRemove: []string{"DEPLOY_ENV"}, // existing class A variable: allowed
		})
		if err != nil {
			t.Fatalf("applyRerunEnv error: %v", err)
		}
		want := map[string]string{"TEST_SUITE": "smoke", "FEATURE_FLAG": "on"}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("effective = %v, want %v", got, want)
		}
	})

	t.Run("value too long is rejected", func(t *testing.T) {
		_, err := applyRerunEnv(nil, rerunEnvRequest{
			EnvOverrides: map[string]string{"LONG": strings.Repeat("x", maxEnvValueLength+1)},
		})
		if err == nil || !strings.Contains(err.Error(), "too long") {
			t.Fatalf("err = %v, want too-long error", err)
		}
	})

	t.Run("inherited reserved key is preserved untouched", func(t *testing.T) {
		base := map[string]string{"FULL_JOB_NAME": "legacy"}
		got, err := applyRerunEnv(base, rerunEnvRequest{EnvOverrides: map[string]string{"A": "1"}})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got["FULL_JOB_NAME"] != "legacy" {
			t.Errorf("effective = %v, want inherited reserved key preserved", got)
		}
	})

	t.Run("override count is capped", func(t *testing.T) {
		base := make(map[string]string, maxRerunEnvVars)
		for i := 0; i < maxRerunEnvVars; i++ {
			base[string(rune('A'+i/26))+string(rune('A'+i%26))] = "1"
		}
		if _, err := applyRerunEnv(base, rerunEnvRequest{EnvOverrides: map[string]string{"EXTRA": "1"}}); err == nil || !strings.Contains(err.Error(), "too many") {
			t.Fatalf("err = %v, want too-many error", err)
		}
		// Removing a key makes room again.
		if _, err := applyRerunEnv(base, rerunEnvRequest{
			EnvOverrides: map[string]string{"EXTRA": "1"},
			EnvRemove:    []string{"AA"},
		}); err != nil {
			t.Fatalf("unexpected error after removal: %v", err)
		}
	})

	t.Run("legacy invalid names in base can be removed and replaced", func(t *testing.T) {
		base := map[string]string{
			"build-mode": "full",
			"utm.source": "ci",
			"KEEP":       "1",
		}
		got, err := applyRerunEnv(base, rerunEnvRequest{
			EnvOverrides: map[string]string{"BUILD_MODE": "subset"},
			EnvRemove:    []string{"build-mode", "utm.source"},
		})
		if err != nil {
			t.Fatalf("applyRerunEnv error: %v", err)
		}
		want := map[string]string{"BUILD_MODE": "subset", "KEEP": "1"}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("effective = %v, want %v", got, want)
		}
	})

	t.Run("invalid name not in base cannot be removed", func(t *testing.T) {
		if _, err := applyRerunEnv(map[string]string{"KEEP": "1"}, rerunEnvRequest{EnvRemove: []string{"bad-name"}}); err == nil {
			t.Fatal("expected invalid env name error")
		}
	})
}

func TestRerunEnvSummary(t *testing.T) {
	base := map[string]string{
		"ZED":   "old",
		"SAME":  "unchanged",
		"OLD_A": "1",
		"OLD_B": "2",
	}
	effective := map[string]string{
		"ZED":   "secret",
		"ALPHA": "also-secret",
		"SAME":  "unchanged",
	}
	diff := diffRerunEnv(base, effective)
	got := rerunEnvSummary(diff)
	if got != "ALPHA, ZED, OLD_A(移除), OLD_B(移除)" {
		t.Errorf("summary = %q", got)
	}
	if strings.Contains(got, "secret") {
		t.Errorf("summary leaked values: %q", got)
	}
	if !diff.HasChanges() {
		t.Error("diff.HasChanges() = false, want true")
	}

	// Same-value overrides and removals of non-existent keys are not changes.
	noChange := diffRerunEnv(base, map[string]string{"ZED": "old", "SAME": "unchanged", "OLD_A": "1", "OLD_B": "2"})
	if noChange.HasChanges() || rerunEnvSummary(noChange) != "" {
		t.Errorf("no-change diff = %+v, summary = %q", noChange, rerunEnvSummary(noChange))
	}
	if empty := rerunEnvSummary(rerunEnvDiff{}); empty != "" {
		t.Errorf("empty summary = %q", empty)
	}
}

func TestRerunEnvDiff(t *testing.T) {
	diff := diffRerunEnv(
		map[string]string{"A": "1", "B": "2", "REMOVED": "x"},
		map[string]string{"A": "changed", "B": "2", "ADDED": "y"},
	)
	if !reflect.DeepEqual(diff.Changed, []string{"A", "ADDED"}) {
		t.Errorf("Changed = %v, want [A ADDED]", diff.Changed)
	}
	if !reflect.DeepEqual(diff.Removed, []string{"REMOVED"}) {
		t.Errorf("Removed = %v, want [REMOVED]", diff.Removed)
	}
}

func TestRerunStatusInfo(t *testing.T) {
	if info := rerunStatusInfo(""); info != nil {
		t.Errorf("empty spec info = %v, want nil", info)
	}
	if info := rerunStatusInfo("not json"); info != nil {
		t.Errorf("invalid spec info = %v, want nil", info)
	}
	spec := model.JobSpec{JobName: "build", QueryParams: map[string]string{"DEPLOY_ENV": "prod"}}
	raw := marshalSpec(spec)
	info := rerunStatusInfo(raw)
	if info == nil {
		t.Fatal("valid spec info is nil")
	}
	env, ok := info["env"].(map[string]string)
	if !ok || env["DEPLOY_ENV"] != "prod" {
		t.Errorf("info = %v, want env with DEPLOY_ENV=prod", info)
	}
	reserved, ok := info["reserved"].([]string)
	if !ok || len(reserved) != len(reservedEnvNames) {
		t.Errorf("reserved = %v, want all %d reserved names", info["reserved"], len(reservedEnvNames))
	}
	if len(reserved) > 1 && reserved[0] > reserved[1] {
		t.Errorf("reserved names are not sorted: %v", reserved)
	}
	if publish, ok := info["publish"].(bool); !ok || publish {
		t.Errorf("publish = %v, want false for a normal job", info["publish"])
	}
	publishInfo := rerunStatusInfo(marshalSpec(model.JobSpec{JobName: "publish-release"}))
	if publish, ok := publishInfo["publish"].(bool); !ok || !publish {
		t.Errorf("publish = %v, want true for a publish job", publishInfo["publish"])
	}
	emptyInfo := rerunStatusInfo(marshalSpec(model.JobSpec{JobName: "build"}))
	if emptyInfo == nil {
		t.Fatal("valid spec without env returned nil")
	}
	if env, ok := emptyInfo["env"].(map[string]string); !ok || len(env) != 0 {
		t.Errorf("empty env = %v, want empty map", emptyInfo["env"])
	}
	if nullInfo := rerunStatusInfo("null"); nullInfo != nil {
		t.Errorf("null spec info = %v, want nil", nullInfo)
	}
}

// The effective environment computed by applyRerunEnv is what launcherFromSpec
// injects into the new pod: overridden values appear, removed keys disappear.
func TestEffectiveRerunEnvReachesLauncher(t *testing.T) {
	cfg := model.Config{Host: "http://neutron.local"}
	cfg.Kubernetes.Namespace = "default"
	cfg.BaseConfig = map[string]model.CodeBase{
		"GitLab": {Url: "https://gitlab.example.com", Token: "tok"},
	}
	srv := &Server{config: cfg, clientSet: fake.NewSimpleClientset()}

	spec := model.JobSpec{
		Platform:    "GitLab",
		JobName:     "deploy",
		Image:       "deploy:1",
		ProjectId:   "9",
		CommitSha:   "abc123",
		ReportSha:   "abc123",
		Trigger:     "PUSH",
		GitRepoUrl:  "git@gitlab.example.com:group/order-service.git",
		QueryParams: map[string]string{"DEPLOY_ENV": "prod", "OLD_FLAG": "0", "KEEP": "yes"},
	}
	nextSpec, diff, err := prepareRerunSpec(spec, rerunEnvRequest{
		EnvOverrides: map[string]string{"DEPLOY_ENV": "staging", "NEW_FLAG": "1"},
		EnvRemove:    []string{"OLD_FLAG"},
	}, true)
	if err != nil {
		t.Fatalf("prepareRerunSpec: %v", err)
	}
	if !diff.HasChanges() {
		t.Error("diff.HasChanges() = false, want true")
	}
	if spec.QueryParams["DEPLOY_ENV"] != "prod" {
		t.Error("base spec was mutated")
	}

	job := srv.launcherFromSpec(nextSpec).CreateJob(srv.config.Host)
	env := map[string]string{}
	for _, e := range job.Spec.Template.Spec.Containers[0].Env {
		env[e.Name] = e.Value
	}
	for k, want := range map[string]string{"DEPLOY_ENV": "staging", "NEW_FLAG": "1", "KEEP": "yes"} {
		if env[k] != want {
			t.Errorf("env[%s] = %q, want %q", k, env[k], want)
		}
	}
	if _, exists := env["OLD_FLAG"]; exists {
		t.Errorf("env still contains removed OLD_FLAG: %q", env["OLD_FLAG"])
	}
	// An env-changed rerun still reports platform commit status, refreshing
	// the original commit's check results like a normal rerun.
	if env["SKIP_PLATFORM_REPORT"] != "" {
		t.Errorf("SKIP_PLATFORM_REPORT = %q, want unset for an env-changed rerun", env["SKIP_PLATFORM_REPORT"])
	}

	// A chained rerun keeps the effective environment and platform reporting.
	chained, _, err := prepareRerunSpec(nextSpec, rerunEnvRequest{}, false)
	if err != nil {
		t.Fatalf("prepareRerunSpec chained: %v", err)
	}
	chainedJob := srv.launcherFromSpec(chained).CreateJob(srv.config.Host)
	chainedEnv := map[string]string{}
	for _, e := range chainedJob.Spec.Template.Spec.Containers[0].Env {
		chainedEnv[e.Name] = e.Value
	}
	if chainedEnv["DEPLOY_ENV"] != "staging" || chainedEnv["NEW_FLAG"] != "1" {
		t.Errorf("chained rerun lost effective env: DEPLOY_ENV=%q NEW_FLAG=%q", chainedEnv["DEPLOY_ENV"], chainedEnv["NEW_FLAG"])
	}
	if chainedEnv["SKIP_PLATFORM_REPORT"] != "" {
		t.Errorf("chained rerun SKIP_PLATFORM_REPORT = %q, want unset", chainedEnv["SKIP_PLATFORM_REPORT"])
	}
}

func TestPrepareRerunSpec(t *testing.T) {
	base := model.JobSpec{
		Platform:    "GitLab",
		JobName:     "build",
		Image:       "img:1",
		CommitSha:   "abc",
		ReportSha:   "abc",
		Trigger:     "PUSH",
		GitRepoUrl:  "git@gitlab.example.com:g/p.git",
		QueryParams: map[string]string{"DEPLOY_ENV": "prod"},
	}

	t.Run("same value override is not a change", func(t *testing.T) {
		_, diff, err := prepareRerunSpec(base, rerunEnvRequest{
			EnvOverrides: map[string]string{"DEPLOY_ENV": "prod"},
			EnvRemove:    []string{"NOT_PRESENT"},
		}, true)
		if err != nil {
			t.Fatalf("prepareRerunSpec: %v", err)
		}
		if diff.HasChanges() {
			t.Errorf("diff = %+v, want no changes", diff)
		}
	})

	t.Run("publish job env change is rejected", func(t *testing.T) {
		publish := base
		publish.JobName = "publish-release"
		for _, tc := range []struct {
			name string
			req  rerunEnvRequest
		}{
			{"add", rerunEnvRequest{EnvOverrides: map[string]string{"DEP_BRANCH": "other"}}},
			{"override", rerunEnvRequest{EnvOverrides: map[string]string{"DEPLOY_ENV": "staging"}}},
			{"remove", rerunEnvRequest{EnvRemove: []string{"DEPLOY_ENV"}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if _, _, err := prepareRerunSpec(publish, tc.req, true); err == nil || !strings.Contains(err.Error(), "publish") {
					t.Fatalf("err = %v, want publish restriction error", err)
				}
			})
		}
		// Case-insensitive detection.
		upper := publish
		upper.JobName = "Publish"
		if _, _, err := prepareRerunSpec(upper, rerunEnvRequest{EnvOverrides: map[string]string{"X": "1"}}, true); err == nil {
			t.Error("expected uppercase publish job env change to be rejected")
		}
		// As-is retry and same-value override remain allowed.
		if _, _, err := prepareRerunSpec(publish, rerunEnvRequest{}, false); err != nil {
			t.Errorf("as-is publish rerun rejected: %v", err)
		}
		if _, _, err := prepareRerunSpec(publish, rerunEnvRequest{EnvOverrides: map[string]string{"DEPLOY_ENV": "prod"}}, true); err != nil {
			t.Errorf("same-value publish rerun rejected: %v", err)
		}
	})

	t.Run("serialized spec size is capped", func(t *testing.T) {
		overrides := make(map[string]string)
		for i := 0; i < 9; i++ {
			overrides[string(rune('A'+i))+"_VAR"] = strings.Repeat("x", maxEnvValueLength)
		}
		_, _, err := prepareRerunSpec(base, rerunEnvRequest{EnvOverrides: overrides}, true)
		if err == nil || !strings.Contains(err.Error(), "too large") {
			t.Fatalf("err = %v, want size limit error", err)
		}
	})

	t.Run("invalid env body is rejected", func(t *testing.T) {
		if _, _, err := prepareRerunSpec(base, rerunEnvRequest{EnvOverrides: map[string]string{"BAD-KEY": "1"}}, true); err == nil {
			t.Fatal("expected invalid env name error")
		}
	})
}

// TestReservedEnvNamesCoverLauncherInjection guards the hand-maintained
// reserved list against drift whenever the launcher adds a system env var.
func TestReservedEnvNamesCoverLauncherInjection(t *testing.T) {
	cfg := model.Config{Host: "http://neutron.local"}
	cfg.Kubernetes.Namespace = "default"
	cfg.BaseConfig = map[string]model.CodeBase{
		"GitLab": {Url: "https://gitlab.example.com", Token: "tok", SkipTLSVerify: true},
	}
	srv := &Server{config: cfg, clientSet: fake.NewSimpleClientset()}

	spec := model.JobSpec{
		Platform:     "GitLab",
		JobName:      "build",
		Image:        "img:1",
		ProjectId:    "1",
		CommitSha:    "abc",
		ReportSha:    "abc",
		Trigger:      "MR",
		GitRepoUrl:   "git@gitlab.example.com:g/p.git",
		TargetBranch: "main",
	}
	job := srv.launcherFromSpec(spec).CreateJob(cfg.Host)
	assertReserved(t, "main container", job.Spec.Template.Spec.Containers[0].Env)
	for _, ic := range job.Spec.Template.Spec.InitContainers {
		if ic.Name == "init" {
			assertReserved(t, "init container", ic.Env)
		}
	}

	// SkipTriggerCheck is only injected when the runner config sets it.
	rc := model.RunnerConfig{
		SkipTriggerCheck:   true,
		SkipPlatformReport: true,
		GitRepoUrl:         "git@gitlab.example.com:g/p.git",
		JobName:            "build",
	}
	skipJob := srv.buildLauncher(rc, "img:1", nil, "GitLab", nil).CreateJob(cfg.Host)
	assertReserved(t, "direct launcher", skipJob.Spec.Template.Spec.Containers[0].Env)
}

func assertReserved(t *testing.T, label string, envs []v1.EnvVar) {
	t.Helper()
	for _, e := range envs {
		if _, ok := reservedEnvNames[e.Name]; !ok {
			t.Errorf("%s injects %q which is missing from reservedEnvNames", label, e.Name)
		}
	}
}

func TestParamsFromSpecIncludesRerunFrom(t *testing.T) {
	spec := model.JobSpec{
		CommitSha:   "abc",
		Trigger:     "PUSH",
		QueryParams: map[string]string{"A": "1"},
		RerunFrom:   "neutron-p-build-261222000000-aaaa",
	}
	params := paramsFromSpec(spec)
	if params.RerunFrom != spec.RerunFrom {
		t.Errorf("RerunFrom = %q, want %q", params.RerunFrom, spec.RerunFrom)
	}
	if params.Ref != "abc" || params.Env["A"] != "1" {
		t.Errorf("params = %+v, unexpected ref/env", params)
	}
}
