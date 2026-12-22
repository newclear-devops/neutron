package main

import (
	"reflect"
	"strings"
	"testing"

	"k8s.io/client-go/kubernetes/fake"

	"neutron/internal/model"
)

func TestParseRerunEnvRequest(t *testing.T) {
	cases := []struct {
		name     string
		body     string
		wantBody bool
		wantErr  bool
	}{
		{name: "empty", body: "", wantBody: false},
		{name: "whitespace", body: "  \n\t", wantBody: false},
		{name: "valid", body: `{"env_overrides":{"DEPLOY_ENV":"staging"},"env_remove":["OLD"]}`, wantBody: true},
		{name: "empty object", body: `{}`, wantBody: true},
		{name: "invalid json", body: `{`, wantBody: false, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, hasBody, err := parseRerunEnvRequest(strings.NewReader(tc.body))
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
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

	t.Run("reserved names are rejected for overrides but can be removed", func(t *testing.T) {
		for _, key := range []string{"FULL_JOB_NAME", "NEUTRON_API_URL", "CODEBASE_TOKEN", "TARGET_BRANCH"} {
			if _, err := applyRerunEnv(nil, rerunEnvRequest{EnvOverrides: map[string]string{key: "x"}}); err == nil || !strings.Contains(err.Error(), "reserved") {
				t.Errorf("override %q err = %v, want reserved error", key, err)
			}
			got, err := applyRerunEnv(map[string]string{key: "legacy", "KEEP": "1"}, rerunEnvRequest{EnvRemove: []string{key}})
			if err != nil {
				t.Errorf("remove %q returned error: %v", key, err)
			} else if _, exists := got[key]; exists || got["KEEP"] != "1" {
				t.Errorf("remove %q effective = %v, want key removed and KEEP preserved", key, got)
			}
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
}

func TestRerunEnvSummary(t *testing.T) {
	got := rerunEnvSummary(rerunEnvRequest{
		EnvOverrides: map[string]string{"ZED": "secret", "ALPHA": "also-secret"},
		EnvRemove:    []string{"OLD_B", "OLD_A", "OLD_A", "ZED"},
	})
	if got != "ALPHA, ZED, OLD_A(移除), OLD_B(移除)" {
		t.Errorf("summary = %q", got)
	}
	if strings.Contains(got, "secret") {
		t.Errorf("summary leaked values: %q", got)
	}
	if empty := rerunEnvSummary(rerunEnvRequest{}); empty != "" {
		t.Errorf("empty summary = %q", empty)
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
	emptyInfo := rerunStatusInfo(marshalSpec(model.JobSpec{JobName: "build"}))
	if emptyInfo == nil {
		t.Fatal("valid spec without env returned nil")
	}
	if env, ok := emptyInfo["env"].(map[string]string); !ok || len(env) != 0 {
		t.Errorf("empty env = %v, want empty map", emptyInfo["env"])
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
	effective, err := applyRerunEnv(spec.QueryParams, rerunEnvRequest{
		EnvOverrides: map[string]string{"DEPLOY_ENV": "staging", "NEW_FLAG": "1"},
		EnvRemove:    []string{"OLD_FLAG"},
	})
	if err != nil {
		t.Fatalf("applyRerunEnv: %v", err)
	}
	spec.QueryParams = effective

	job := srv.launcherFromSpec(spec).CreateJob(srv.config.Host)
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
}
