package main

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	testingk8s "k8s.io/client-go/testing"

	"neutron/internal"
)

func TestJobTerminalTime(t *testing.T) {
	now := time.Now().Truncate(time.Second)

	cases := []struct {
		name      string
		status    batchv1.JobStatus
		wantOK    bool
		wantWhen  time.Time
	}{
		{
			name:   "running job is not terminal",
			status: batchv1.JobStatus{Active: 1},
			wantOK: false,
		},
		{
			name:     "completion time wins",
			status:   batchv1.JobStatus{CompletionTime: &metav1.Time{Time: now}},
			wantOK:   true,
			wantWhen: now,
		},
		{
			name: "failed condition last transition",
			status: batchv1.JobStatus{
				Failed: 1,
				Conditions: []batchv1.JobCondition{{
					Type:               batchv1.JobFailed,
					Status:             v1.ConditionTrue,
					LastTransitionTime: metav1.Time{Time: now},
				}},
			},
			wantOK:   true,
			wantWhen: now,
		},
		{
			name: "failed condition without timestamp is not usable",
			status: batchv1.JobStatus{
				Conditions: []batchv1.JobCondition{{
					Type:   batchv1.JobFailed,
					Status: v1.ConditionTrue,
				}},
			},
			wantOK: false,
		},
		{
			name: "non-terminal condition is ignored",
			status: batchv1.JobStatus{
				Conditions: []batchv1.JobCondition{{
					Type:               batchv1.JobSuspended,
					Status:             v1.ConditionTrue,
					LastTransitionTime: metav1.Time{Time: now},
				}},
			},
			wantOK: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			when, ok := jobTerminalTime(&tc.status)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tc.wantOK)
			}
			if ok && !when.Equal(tc.wantWhen) {
				t.Errorf("when = %v, want %v", when, tc.wantWhen)
			}
		})
	}
}

func TestResolveHealOutcome(t *testing.T) {
	terminalSuccess := `{"succeeded":1,"final":true}`
	terminalFail := `{"failed":1,"final":true}`
	active := `{"active":1}`
	empty := ""

	cases := []struct {
		name     string
		k8sJob   *batchv1.Job
		status   string
		wantFail bool
		wantOK   bool
	}{
		{
			name:   "k8s job succeeded wins",
			k8sJob: &batchv1.Job{Status: batchv1.JobStatus{Succeeded: 1}},
			status: active,
			wantOK: true,
		},
		{
			name:     "k8s job failed wins",
			k8sJob:   &batchv1.Job{Status: batchv1.JobStatus{Failed: 1}},
			status:   terminalSuccess,
			wantFail: true,
			wantOK:   true,
		},
		{
			name:   "k8s job gone, db status succeeded",
			status: terminalSuccess,
			wantOK: true,
		},
		{
			name:     "k8s job gone, db status failed",
			status:   terminalFail,
			wantFail: true,
			wantOK:   true,
		},
		{
			name:   "k8s job gone, db status active only",
			status: active,
			wantOK: false,
		},
		{
			name:   "k8s job gone, empty db status",
			status: empty,
			wantOK: false,
		},
		{
			name:   "k8s job gone, corrupted db status",
			status: `{not-json`,
			wantOK: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			failed, ok := resolveHealOutcome(tc.k8sJob, tc.status)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tc.wantOK)
			}
			if ok && failed != tc.wantFail {
				t.Errorf("failed = %v, want %v", failed, tc.wantFail)
			}
		})
	}
}

func TestTerminalPodPhase(t *testing.T) {
	if got := terminalPodPhase(false); got != "Succeeded" {
		t.Errorf("terminalPodPhase(false) = %q, want Succeeded", got)
	}
	if got := terminalPodPhase(true); got != "Failed" {
		t.Errorf("terminalPodPhase(true) = %q, want Failed", got)
	}
}

func TestTerminalStatusFromK8sJob(t *testing.T) {
	k8sJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
			"sourceType": "GitLab",
			"triggerType": "PUSH",
			"gitPath": "git@example.com:g/p.git",
			"sourceLink": "https://example.com/projects/g/p",
			"sourceUrl": "https://example.com/g/p/-/tree/main",
		}},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
			Type:   batchv1.JobFailed,
			Status: v1.ConditionTrue,
			Reason: "BackoffLimitExceeded",
		}}},
	}

	failed := terminalStatusFromK8sJob(k8sJob, true)
	if !failed.Final || failed.Failed != 1 || failed.Succeeded != 0 {
		t.Errorf("failed status = %+v, want final terminal failure", failed)
	}
	if failed.Description != "BackoffLimitExceeded" || failed.WebhookType != "GitLab" || failed.TriggerType != "PUSH" {
		t.Errorf("descriptive fields lost: %+v", failed)
	}
	encoded, err := json.Marshal(failed)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"final":true`) {
		t.Errorf("derived status must carry final:true so status polls cannot clobber it: %s", encoded)
	}

	succeeded := terminalStatusFromK8sJob(k8sJob, false)
	if !succeeded.Final || succeeded.Succeeded != 1 || succeeded.Failed != 0 {
		t.Errorf("succeeded status = %+v, want final terminal success", succeeded)
	}
}

func TestOutcomeUnknownStatus(t *testing.T) {
	cases := []struct {
		name   string
		status string
		wantOK bool
	}{
		{"active-only status converges", mustMarshalStatus(t, internal.JobStatus{Active: 1, TriggerType: "PUSH"}), true},
		{"empty status converges", "", true},
		{"already unknown is skipped", mustMarshalStatus(t, internal.JobStatus{OutcomeUnknown: true}), false},
		{"skipped run is untouched", mustMarshalStatus(t, internal.JobStatus{Skipped: true}), false},
		{"final terminal status is untouched", mustMarshalStatus(t, internal.JobStatus{Failed: 1, Final: true}), false},
		{"malformed final without outcome converges", mustMarshalStatus(t, internal.JobStatus{Final: true, Active: 1, TriggerType: "PUSH"}), true},
		{"corrupted json is untouched", `{not-json`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := outcomeUnknownStatus(tc.status)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tc.wantOK)
			}
			if !ok {
				return
			}
			if got.Active != 0 || got.Succeeded != 0 || got.Failed != 0 || !got.OutcomeUnknown || got.Final || got.Description == "" {
				t.Errorf("converged status = %+v, want active cleared and outcome_unknown set", got)
			}
			if tc.status != "" && got.TriggerType != "PUSH" {
				t.Errorf("descriptive fields lost: %+v", got)
			}
		})
	}
}

func mustMarshalStatus(t *testing.T, status internal.JobStatus) string {
	t.Helper()
	b, err := json.Marshal(status)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestK8sFailureReason(t *testing.T) {
	cases := []struct {
		name   string
		job    *batchv1.Job
		want   string
	}{
		{
			name: "no conditions",
			job:  &batchv1.Job{},
			want: "",
		},
		{
			name: "failed with reason and message",
			job: &batchv1.Job{Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
				Type:    batchv1.JobFailed,
				Status:  v1.ConditionTrue,
				Reason:  "BackoffLimitExceeded",
				Message: "Job has reached the specified backoff limit",
			}}}},
			want: "BackoffLimitExceeded: Job has reached the specified backoff limit",
		},
		{
			name: "failed with reason only",
			job: &batchv1.Job{Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
				Type:   batchv1.JobFailed,
				Status: v1.ConditionTrue,
				Reason: "DeadlineExceeded",
			}}}},
			want: "DeadlineExceeded",
		},
		{
			name: "non-failure condition ignored",
			job: &batchv1.Job{Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
				Type:   batchv1.JobComplete,
				Status: v1.ConditionTrue,
				Reason: "Complete",
			}}}},
			want: "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := k8sFailureReason(tc.job); got != tc.want {
				t.Errorf("k8sFailureReason() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestLookupHealJob(t *testing.T) {
	const ns = "pipeline"
	const name = "neutron-orderservice-build-260917000000-aaaa"
	terminalJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Status: batchv1.JobStatus{
			Failed: 1,
			Conditions: []batchv1.JobCondition{{
				Type:               batchv1.JobFailed,
				Status:             v1.ConditionTrue,
				Reason:             "BackoffLimitExceeded",
				LastTransitionTime: metav1.Time{Time: time.Now().Truncate(time.Second)},
			}},
		},
	}

	t.Run("confirmed NotFound allows Unknown convergence", func(t *testing.T) {
		got := lookupHealJob(fake.NewSimpleClientset(), ns, name)
		if !got.gone || got.retry || got.job != nil {
			t.Fatalf("lookup = %+v, want gone=true, retry=false, job=nil", got)
		}
		if failed, ok := resolveHealOutcome(got.job, `{"active":1}`); ok || failed {
			t.Errorf("resolveHealOutcome = (%v, %v), want no outcome", failed, ok)
		}
	})

	for _, tc := range []struct {
		name string
		err  error
	}{
		{"timeout", apierrors.NewTimeoutError("apiserver timeout", 1)},
		{"forbidden", apierrors.NewForbidden(batchv1.Resource("jobs"), name, errors.New("denied"))},
	} {
		t.Run(tc.name+" retries and recovers real outcome next tick", func(t *testing.T) {
			client := fake.NewSimpleClientset(terminalJob)
			client.PrependReactor("get", "jobs", func(action testingk8s.Action) (bool, runtime.Object, error) {
				return true, nil, tc.err
			})
			first := lookupHealJob(client, ns, name)
			if !first.retry || first.gone || first.job != nil {
				t.Fatalf("first lookup = %+v, want retry=true (must not converge to Unknown)", first)
			}
			// K8s API recovers; the still-present terminal Job yields the real outcome.
			client.ReactionChain = client.ReactionChain[1:]
			second := lookupHealJob(client, ns, name)
			if second.retry || second.gone || second.job == nil {
				t.Fatalf("second lookup = %+v, want terminal Job", second)
			}
			failed, ok := resolveHealOutcome(second.job, `{"active":1}`)
			if !ok || !failed {
				t.Errorf("resolveHealOutcome = (%v, %v), want recovered failure", failed, ok)
			}
		})
	}

	t.Run("non-terminal job waits", func(t *testing.T) {
		activeJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Status:     batchv1.JobStatus{Active: 1},
		}
		got := lookupHealJob(fake.NewSimpleClientset(activeJob), ns, name)
		if !got.retry || got.gone || got.job != nil {
			t.Fatalf("lookup = %+v, want retry=true while Job is active", got)
		}
	})

	t.Run("terminal job is authoritative", func(t *testing.T) {
		got := lookupHealJob(fake.NewSimpleClientset(terminalJob), ns, name)
		if got.retry || got.gone || got.job == nil {
			t.Fatalf("lookup = %+v, want terminal Job", got)
		}
		failed, ok := resolveHealOutcome(got.job, mustMarshalStatus(t, internal.JobStatus{Succeeded: 1}))
		if !ok || !failed {
			t.Errorf("K8s terminal outcome must win over DB status: (%v, %v)", failed, ok)
		}
	})
}

func TestConvergePodPhasesRetriesFailedUpdates(t *testing.T) {
	pods := []internal.PipelinePod{
		{PodUid: "uid-1", PodName: "pod-1", Phase: "Running"},
		{PodUid: "uid-2", PodName: "pod-2", Phase: "Succeeded"},
		{PodUid: "uid-3", PodName: "pod-3", Phase: "Pending"},
	}
	phases := map[string]string{
		"uid-1": "Running",
		"uid-2": "Succeeded",
		"uid-3": "Pending",
	}
	failNext := true
	update := func(uid, phase string) error {
		if failNext {
			failNext = false
			return errors.New("database temporarily unavailable")
		}
		phases[uid] = phase
		return nil
	}

	// First tick: uid-1's write fails; uid-3 converges; uid-2 is already terminal.
	convergePodPhases(pods, "Unknown", update)
	if phases["uid-1"] != "Running" || phases["uid-3"] != "Unknown" || phases["uid-2"] != "Succeeded" {
		t.Fatalf("phases after first tick = %v", phases)
	}

	// Next tick: uid-1 is retried until every cached phase is converged.
	convergePodPhases(pods, "Unknown", update)
	if phases["uid-1"] != "Unknown" || phases["uid-2"] != "Succeeded" || phases["uid-3"] != "Unknown" {
		t.Fatalf("phases after retry = %v", phases)
	}
	for uid, phase := range phases {
		if !internal.IsConvergedPodPhase(phase, "Unknown") {
			t.Errorf("pod %s still has non-converged phase %q", uid, phase)
		}
	}
}

// A pod cached as Unknown must still be overwritten when a real terminal
// outcome is available (e.g. a late final report or recovered K8s Job).
func TestConvergePodPhasesReplacesUnknownWithTerminalTarget(t *testing.T) {
	pods := []internal.PipelinePod{{PodUid: "uid-1", PodName: "pod-1", Phase: "Unknown"}}
	var updated []string
	convergePodPhases(pods, "Succeeded", func(uid, phase string) error {
		updated = append(updated, uid+"="+phase)
		return nil
	})
	if len(updated) != 1 || updated[0] != "uid-1=Succeeded" {
		t.Fatalf("updates = %v, want uid-1=Succeeded", updated)
	}
	// Unknown is converged only for an Unknown target.
	if internal.IsConvergedPodPhase("Unknown", "Succeeded") || !internal.IsConvergedPodPhase("Unknown", "Unknown") {
		t.Fatal("Unknown phase convergence must depend on the target phase")
	}
}

// TestInterleavedStatusWritesKeepsTerminalOutcome reproduces the review
// scenarios using the production predicates and helpers:
//   - request A reads active=1, B derives a terminal failed status, A's stale
//     write lands last and must be rejected;
//   - a non-final poll or per-step report cannot roll back an Unknown result;
//   - a late runner final report still overwrites a K8s-derived outcome;
//   - a malformed final report is rejected at the API boundary.
func TestInterleavedStatusWritesKeepsTerminalOutcome(t *testing.T) {
	activeJob := &batchv1.Job{Status: batchv1.JobStatus{Active: 1}}
	failedJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"triggerType": "PUSH"}},
		Status: batchv1.JobStatus{
			Failed: 1,
			Conditions: []batchv1.JobCondition{{
				Type:               batchv1.JobFailed,
				Status:             v1.ConditionTrue,
				Reason:             "BackoffLimitExceeded",
				LastTransitionTime: metav1.Time{Time: time.Now().Truncate(time.Second)},
			}},
		},
	}

	// applyNonFinal / applyDerived / applyFinal mirror the three repository
	// write paths using the production predicates (the Go equivalents of the
	// SQL WHERE clauses).
	var stored string
	applyNonFinal := func(status internal.JobStatus) bool {
		if !internal.StatusWriteAllowed(stored) {
			return false
		}
		stored = mustMarshalStatus(t, status)
		return true
	}
	applyDerived := func(status internal.JobStatus) bool {
		if !internal.DerivedTerminalWriteAllowed(stored) {
			return false
		}
		stored = mustMarshalStatus(t, status)
		return true
	}
	applyFinal := func(status internal.JobStatus) {
		stored = mustMarshalStatus(t, status) // unconditional UpdateJobStatus
	}

	aStatus := statusFromK8sJob(activeJob)
	if aStatus.Final || aStatus.Active != 1 {
		t.Fatalf("active poll status = %+v, want non-final active:1", aStatus)
	}
	bStatus := statusFromK8sJob(failedJob)
	if !isFinalReport(bStatus) {
		t.Fatalf("terminal K8s-derived status must be final: %+v", bStatus)
	}

	// A's poll read active; B derives the terminal outcome and writes it; then
	// A's stale write is rejected.
	stored = mustMarshalStatus(t, aStatus)
	if !applyDerived(bStatus) {
		t.Fatal("terminal derived write should be accepted over active:1")
	}
	if applyNonFinal(aStatus) {
		t.Fatal("stale active:1 poll must be rejected")
	}
	if stored != mustMarshalStatus(t, bStatus) {
		t.Fatalf("stored = %s, want %s", stored, mustMarshalStatus(t, bStatus))
	}

	// A converged Unknown row rejects non-final polls/per-step reports but still
	// accepts a derived terminal outcome (recovery) and a runner final report.
	unknownStatus := internal.JobStatus{OutcomeUnknown: true, Description: "Kubernetes Job 已不存在，任务结果未知"}
	stored = mustMarshalStatus(t, unknownStatus)
	if applyNonFinal(aStatus) || applyNonFinal(internal.JobStatus{}) {
		t.Fatal("non-final writes must not roll back an OutcomeUnknown row")
	}
	if !applyDerived(bStatus) || stored != mustMarshalStatus(t, bStatus) {
		t.Fatal("derived terminal outcome must recover an OutcomeUnknown row")
	}

	// A runner final report overwrites a K8s-derived outcome.
	runnerFinal := internal.JobStatus{Failed: 1, Final: true, Description: "step build failed"}
	stored = mustMarshalStatus(t, bStatus)
	applyFinal(runnerFinal)
	if stored != mustMarshalStatus(t, runnerFinal) {
		t.Fatalf("runner final report must overwrite derived status: %s", stored)
	}

	// A malformed final report (no outcome) is rejected before any DB write.
	malformed := internal.JobStatus{Final: true, Active: 1}
	if err := validateIncomingReport(&malformed); err == nil {
		t.Fatal("final report without succeeded/failed must be rejected")
	}
	// outcome_unknown is server-derived and stripped from client payloads.
	clientForged := internal.JobStatus{Failed: 1, Final: true, OutcomeUnknown: true}
	if err := validateIncomingReport(&clientForged); err != nil {
		t.Fatalf("valid final report rejected: %v", err)
	}
	if clientForged.OutcomeUnknown {
		t.Fatal("client-supplied outcome_unknown must be cleared")
	}
}

func TestTerminalWriteDecision(t *testing.T) {
	validFinal := internal.JobStatus{Failed: 1, Final: true}
	active := internal.JobStatus{Active: 1}
	dbErr := errors.New("database unavailable")

	cases := []struct {
		name     string
		updated  bool
		err      error
		existing internal.JobStatus
		wantWrote bool
		wantReady bool
	}{
		{"write error defers notification and completion", false, dbErr, internal.JobStatus{}, false, false},
		{"write error even with existing final defers until next tick", false, dbErr, validFinal, false, false},
		{"cas hit notifies and completes", true, nil, internal.JobStatus{}, true, true},
		{"cas miss with existing valid final completes without notifying", false, nil, validFinal, false, true},
		{"cas miss without valid final retries", false, nil, active, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wrote, ready := terminalWriteDecision(tc.updated, tc.err, tc.existing)
			if wrote != tc.wantWrote || ready != tc.wantReady {
				t.Errorf("terminalWriteDecision = (%v, %v), want (%v, %v)", wrote, ready, tc.wantWrote, tc.wantReady)
			}
		})
	}
}
