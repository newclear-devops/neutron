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
		{
			name:   "k8s job gone, step success without final is not a job outcome",
			status: `{"active":0,"succeeded":1,"failed":0}`,
			wantOK: false,
		},
		{
			name:     "k8s job gone, dirty active with final success is normalizable",
			status:   `{"active":1,"succeeded":1,"failed":0,"final":true}`,
			wantOK:   true,
			wantFail: false,
		},
		{
			name:   "k8s job gone, final with both outcomes is invalid",
			status: `{"active":0,"succeeded":1,"failed":1,"final":true}`,
			wantOK: false,
		},
		{
			name:   "k8s job gone, final with out-of-range success is invalid",
			status: `{"active":0,"succeeded":2,"failed":0,"final":true}`,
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
		{"step success without final converges and clears counters", mustMarshalStatus(t, internal.JobStatus{Succeeded: 1, TriggerType: "PUSH"}), true},
		{"both-outcomes malformed final converges", mustMarshalStatus(t, internal.JobStatus{Final: true, Active: 1, Succeeded: 1, Failed: 1, TriggerType: "PUSH"}), true},
		{"dirty active with valid final outcome is normalized instead of unknown", mustMarshalStatus(t, internal.JobStatus{Final: true, Active: 1, Succeeded: 1}), false},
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

// fakeCompletionStore models the atomic conditional writes used by
// WriteFinalStatusIfNoFinal / UpdateJobStatusIfNotFinal / MarkJobCompleted,
// including preserving the first completed_at.
type fakeCompletionStore struct {
	status      string
	completed   bool
	completedAt time.Time
}

func (f *fakeCompletionStore) writeIfNoFinal(status internal.JobStatus) (bool, error) {
	if !internal.DerivedTerminalWriteAllowed(f.status) {
		return false, nil
	}
	b, err := json.Marshal(status)
	if err != nil {
		return false, err
	}
	f.status = string(b)
	return true, nil
}

func (f *fakeCompletionStore) writeAuthoritative(status internal.JobStatus) error {
	b, err := json.Marshal(status)
	if err != nil {
		return err
	}
	f.status = string(b)
	return nil
}

func (f *fakeCompletionStore) markCompleted() bool {
	if f.completed {
		return false
	}
	f.completed = true
	f.completedAt = time.Now()
	return true
}

// TestIncomingReportThroughProductionBranch routes reports through the same
// persistIncomingReport helper handleReport uses, with a store modeling the
// production conditional final-write predicates. It verifies a late runner
// final overwrites a reconciler-derived outcome without a duplicate
// notification or completed_at refresh, and that a later step report cannot
// roll the final status back.
func TestIncomingReportThroughProductionBranch(t *testing.T) {
	db := &fakeCompletionStore{}
	applyReport := func(status internal.JobStatus) (incomingReportPlan, error) {
		return persistIncomingReport(status,
			func(st internal.JobStatus) (bool, error) { return db.writeIfNoFinal(st) },
			func(st internal.JobStatus) error { return db.writeAuthoritative(st) },
			func(st internal.JobStatus) error {
				if !internal.StatusWriteAllowed(db.status) {
					return errors.New("conditional update matched no row")
				}
				return db.writeAuthoritative(st)
			})
	}

	derived := statusFromK8sJob(&batchv1.Job{Status: batchv1.JobStatus{
		Failed: 1,
		Conditions: []batchv1.JobCondition{{
			Type:               batchv1.JobFailed,
			Status:             v1.ConditionTrue,
			Reason:             "BackoffLimitExceeded",
			LastTransitionTime: metav1.Time{Time: time.Now().Truncate(time.Second)},
		}},
	}})
	// Reconciler writes the derived final status and wins the completion claim.
	db.status = mustMarshalStatus(t, derived)
	if !db.markCompleted() {
		t.Fatal("reconciler should win the first completion claim")
	}
	firstCompletedAt := db.completedAt

	// A late runner final must still overwrite the derived failure (with a
	// stale pre-write active snapshot), but it must not notify again or refresh
	// completed_at.
	runnerFinal := internal.JobStatus{Final: true, Succeeded: 1, Description: "runner final"}
	plan, err := applyReport(runnerFinal)
	if err != nil || !plan.authoritative || plan.notify {
		t.Fatalf("late runner final: plan=%+v err=%v, want authoritative overwrite without notify", plan, err)
	}
	if db.status != mustMarshalStatus(t, runnerFinal) {
		t.Fatalf("stored = %s, want runner final %s", db.status, mustMarshalStatus(t, runnerFinal))
	}
	if !db.completedAt.Equal(firstCompletedAt) {
		t.Errorf("completed_at refreshed on duplicate final: %v -> %v", firstCompletedAt, db.completedAt)
	}

	// A later per-step report is rejected by the conditional guard.
	plan, err = applyReport(internal.JobStatus{Succeeded: 1, Description: "late step"})
	if err == nil || plan.authoritative {
		t.Fatalf("late per-step report: plan=%+v err=%v, want conditional CAS miss", plan, err)
	}
	if db.status != mustMarshalStatus(t, runnerFinal) {
		t.Fatalf("stored after rejected step = %s, want %s", db.status, mustMarshalStatus(t, runnerFinal))
	}
}

func TestValidateIncomingReport(t *testing.T) {
	t.Run("valid finals accepted", func(t *testing.T) {
		for _, st := range []internal.JobStatus{
			{Final: true, Succeeded: 1},
			{Final: true, Failed: 1},
		} {
			s := st
			if err := validateIncomingReport(&s); err != nil {
				t.Errorf("validateIncomingReport(%+v) = %v, want nil", st, err)
			}
		}
	})

	t.Run("malformed final combinations rejected", func(t *testing.T) {
		for name, st := range map[string]internal.JobStatus{
			"no outcome":          {Final: true},
			"active with outcome": {Final: true, Active: 1, Succeeded: 1},
			"succeeded out of range": {Final: true, Succeeded: 2},
			"negative succeeded":  {Final: true, Succeeded: -1},
			"negative failed":     {Final: true, Failed: -1},
			"both outcomes":       {Final: true, Succeeded: 1, Failed: 1},
			"negative active":     {Active: -1},
		} {
			s := st
			if err := validateIncomingReport(&s); err == nil {
				t.Errorf("%s: validateIncomingReport(%+v) = nil, want error", name, st)
			}
		}
	})

	t.Run("server-derived flags stripped", func(t *testing.T) {
		s := internal.JobStatus{Final: true, Succeeded: 1, Skipped: true, OutcomeUnknown: true}
		if err := validateIncomingReport(&s); err != nil {
			t.Fatalf("valid final with forged flags rejected: %v", err)
		}
		if s.Skipped || s.OutcomeUnknown {
			t.Errorf("server-derived flags not cleared: %+v", s)
		}
	})
}

func TestPersistIncomingReport(t *testing.T) {
	validFinal := internal.JobStatus{Final: true, Failed: 1}
	step := internal.JobStatus{Succeeded: 1}

	t.Run("first final wins conditional write and notifies", func(t *testing.T) {
		db := &fakeCompletionStore{}
		condCalled := false
		plan, err := persistIncomingReport(validFinal,
			func(st internal.JobStatus) (bool, error) { return db.writeIfNoFinal(st) },
			func(st internal.JobStatus) error { return db.writeAuthoritative(st) },
			func(internal.JobStatus) error { condCalled = true; return nil })
		if err != nil || !plan.authoritative || !plan.notify || condCalled {
			t.Fatalf("plan=%+v err=%v cond=%v, want authoritative+notify via first conditional write", plan, err, condCalled)
		}
		db.markCompleted()
		firstCompletedAt := db.completedAt

		// A sequential duplicate final still overwrites, but does not notify or
		// refresh completed_at (conditional completion mark preserves it).
		duplicate := internal.JobStatus{Final: true, Succeeded: 1, Description: "retry"}
		plan, err = persistIncomingReport(duplicate,
			func(st internal.JobStatus) (bool, error) { return db.writeIfNoFinal(st) },
			func(st internal.JobStatus) error { return db.writeAuthoritative(st) },
			func(internal.JobStatus) error { t.Fatal("final must not use conditional step write"); return nil })
		if err != nil || !plan.authoritative || plan.notify {
			t.Fatalf("duplicate final: plan=%+v err=%v, want overwrite without notify", plan, err)
		}
		db.markCompleted()
		if db.status != mustMarshalStatus(t, duplicate) || !db.completedAt.Equal(firstCompletedAt) {
			t.Errorf("duplicate final status=%s completedAt=%v, want %s and original %v", db.status, db.completedAt, mustMarshalStatus(t, duplicate), firstCompletedAt)
		}
	})

	t.Run("two concurrent finals reading active notify once", func(t *testing.T) {
		db := &fakeCompletionStore{}
		// Both requests read active before either writes; the atomic conditional
		// final write, not the snapshot, decides who notifies.
		oldStatus := mustMarshalStatus(t, internal.JobStatus{Active: 1})
		runFinal := func(st internal.JobStatus) (incomingReportPlan, error) {
			var snapshot internal.JobStatus
			if err := json.Unmarshal([]byte(oldStatus), &snapshot); err != nil {
				t.Fatal(err)
			}
			if snapshot.Final {
				t.Fatal("fixture must start non-final")
			}
			return persistIncomingReport(st,
				func(s internal.JobStatus) (bool, error) { return db.writeIfNoFinal(s) },
				func(s internal.JobStatus) error { return db.writeAuthoritative(s) },
				func(internal.JobStatus) error { t.Fatal("final must use conditional final write"); return nil })
		}
		p1, err := runFinal(internal.JobStatus{Final: true, Succeeded: 1, Description: "runner A"})
		if err != nil {
			t.Fatal(err)
		}
		p2, err := runFinal(internal.JobStatus{Final: true, Failed: 1, Description: "runner B"})
		if err != nil {
			t.Fatal(err)
		}
		if int(boolToInt(p1.notify)+boolToInt(p2.notify)) != 1 {
			t.Fatalf("notifications = %v and %v, want exactly one", p1.notify, p2.notify)
		}
	})

	t.Run("conditional final write error suppresses notification", func(t *testing.T) {
		dbErr := errors.New("database unavailable")
		plan, err := persistIncomingReport(validFinal,
			func(internal.JobStatus) (bool, error) { return false, dbErr },
			func(internal.JobStatus) error { t.Fatal("must not fall through to unconditional write on DB error"); return nil },
			func(internal.JobStatus) error { return nil })
		if err != dbErr || !plan.authoritative || plan.notify {
			t.Fatalf("plan=%+v err=%v, want DB error propagated and no notification", plan, err)
		}
	})

	t.Run("per-step report writes conditionally and never notifies", func(t *testing.T) {
		authCalled, condCalled := false, false
		plan, err := persistIncomingReport(step,
			func(internal.JobStatus) (bool, error) { authCalled = true; return false, nil },
			func(internal.JobStatus) error { return nil },
			func(internal.JobStatus) error { condCalled = true; return nil })
		if err != nil || plan.authoritative || plan.notify || authCalled || !condCalled {
			t.Fatalf("plan=%+v err=%v auth=%v cond=%v, want conditional-only write", plan, err, authCalled, condCalled)
		}
	})
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func TestPersistedOutcome(t *testing.T) {
	cases := []struct {
		name       string
		status     string
		wantFailed bool
		wantOK     bool
	}{
		{"valid success", mustMarshalStatus(t, internal.JobStatus{Final: true, Succeeded: 1}), false, true},
		{"valid failure", mustMarshalStatus(t, internal.JobStatus{Final: true, Failed: 1}), true, true},
		{"non-final success ignored", mustMarshalStatus(t, internal.JobStatus{Succeeded: 1}), false, false},
		{"dirty active status ignored", mustMarshalStatus(t, internal.JobStatus{Final: true, Active: 1, Succeeded: 1}), false, false},
		{"corrupted json", `{not-json`, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			failed, ok := persistedOutcome(tc.status)
			if ok != tc.wantOK || (ok && failed != tc.wantFailed) {
				t.Errorf("persistedOutcome(%q) = (%v, %v), want (%v, %v)", tc.status, failed, ok, tc.wantFailed, tc.wantOK)
			}
		})
	}
}

func TestNormalizedTerminalStatus(t *testing.T) {
	clean := mustMarshalStatus(t, internal.JobStatus{Final: true, Succeeded: 1})
	if _, need := normalizedTerminalStatus(clean, false); need {
		t.Error("clean valid final must not be rewritten")
	}

	dirty := mustMarshalStatus(t, internal.JobStatus{Final: true, Active: 1, Succeeded: 1, Description: "step ok"})
	got, need := normalizedTerminalStatus(dirty, false)
	if !need {
		t.Fatal("dirty active status must be normalized")
	}
	if !internal.IsValidFinalStatus(got) || got.Active != 0 || got.Succeeded != 1 || got.Failed != 0 || got.Description != "step ok" {
		t.Errorf("normalized status = %+v, want clean final success preserving description", got)
	}

	active := mustMarshalStatus(t, internal.JobStatus{Active: 1})
	got, need = normalizedTerminalStatus(active, true)
	if !need || !internal.IsValidFinalStatus(got) || got.Failed != 1 || got.Succeeded != 0 {
		t.Errorf("normalized(active, failed) = %+v need=%v, want clean final failure", got, need)
	}

	if _, need := normalizedTerminalStatus(`{not-json`, false); need {
		t.Error("corrupted status must not be written as normalized")
	}
}

func TestHealStuckCompletedJob(t *testing.T) {
	const name = "neutron-orderservice-build-260917000000-aaaa"
	terminalFailedJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "pipeline"},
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
	runningPod := []internal.PipelinePod{{PodUid: "uid-1", PodName: "pod-1", Phase: "Running"}}

	t.Run("write error defers pod updates and retries next tick", func(t *testing.T) {
		job := internal.PipelineJob{
			Name:   name,
			Status: mustMarshalStatus(t, internal.JobStatus{Succeeded: 1}),
			Pods:   runningPod,
		}
		// The row is selected by the heal pass because its pod is not terminal.
		if !internal.NeedsHeal(job.Status, job.Pods) {
			t.Fatal("fixture must be selected by needsHeal")
		}
		var podUpdates []string
		writeErr := errors.New("database temporarily unavailable")
		deps := healDeps{
			updateTerminal:  func(string, *batchv1.Job, bool) (bool, error) { return false, writeErr },
			writeNormalized: func(string, internal.JobStatus) (bool, error) { t.Fatal("unexpected normalized write"); return false, nil },
			getJob:          func(string) (*internal.PipelineJob, error) { t.Fatal("unexpected re-read"); return nil, nil },
			updatePod:       func(uid, phase string) error { podUpdates = append(podUpdates, uid+"="+phase); return nil },
			markUnknown:     func(*internal.PipelineJob) { t.Fatal("unexpected unknown write") },
		}
		healStuckCompletedJob(job, healJobLookup{job: terminalFailedJob}, deps)
		if len(podUpdates) != 0 {
			t.Fatalf("pod updates after failed job write = %v, want none (retry next tick)", podUpdates)
		}

		// Next tick: DB recovered; the same row is still selected and healed.
		if !internal.NeedsHeal(job.Status, job.Pods) {
			t.Fatal("row must still be selected for retry")
		}
		deps.updateTerminal = func(string, *batchv1.Job, bool) (bool, error) { return true, nil }
		healStuckCompletedJob(job, healJobLookup{job: terminalFailedJob}, deps)
		if len(podUpdates) != 1 || podUpdates[0] != "uid-1=Failed" {
			t.Fatalf("pod updates after retry = %v, want uid-1=Failed", podUpdates)
		}
	})

	t.Run("CAS miss follows persisted final outcome", func(t *testing.T) {
		job := internal.PipelineJob{
			Name:   name,
			Status: mustMarshalStatus(t, internal.JobStatus{Active: 1}),
			Pods:   runningPod,
		}
		freshJob := &internal.PipelineJob{
			Name:   name,
			Status: mustMarshalStatus(t, internal.JobStatus{Final: true, Succeeded: 1}),
			Pods:   []internal.PipelinePod{{PodUid: "uid-1", PodName: "pod-1", Phase: "Pending"}},
		}
		var podUpdates []string
		deps := healDeps{
			// K8s says Failed, but a runner final (Succeeded) landed concurrently.
			updateTerminal:  func(string, *batchv1.Job, bool) (bool, error) { return false, nil },
			writeNormalized: func(string, internal.JobStatus) (bool, error) { t.Fatal("unexpected normalized write"); return false, nil },
			getJob:          func(string) (*internal.PipelineJob, error) { return freshJob, nil },
			updatePod:       func(uid, phase string) error { podUpdates = append(podUpdates, uid+"="+phase); return nil },
			markUnknown:     func(*internal.PipelineJob) { t.Fatal("unexpected unknown write") },
		}
		healStuckCompletedJob(job, healJobLookup{job: terminalFailedJob}, deps)
		if len(podUpdates) != 1 || podUpdates[0] != "uid-1=Succeeded" {
			t.Fatalf("pod updates after CAS miss = %v, want uid-1=Succeeded (persisted outcome, not stale K8s failure)", podUpdates)
		}
	})

	t.Run("K8s gone normalizes dirty active row and converges pods", func(t *testing.T) {
		job := internal.PipelineJob{
			Name:   name,
			Status: mustMarshalStatus(t, internal.JobStatus{Final: true, Active: 1, Succeeded: 1, Description: "step ok"}),
			Pods:   runningPod,
		}
		if !internal.NeedsHeal(job.Status, job.Pods) {
			t.Fatal("dirty active row must be selected by needsHeal")
		}
		var written []internal.JobStatus
		var podUpdates []string
		deps := healDeps{
			updateTerminal: func(string, *batchv1.Job, bool) (bool, error) { t.Fatal("unexpected K8s terminal write"); return false, nil },
			writeNormalized: func(_ string, st internal.JobStatus) (bool, error) {
				written = append(written, st)
				return true, nil
			},
			getJob:      func(string) (*internal.PipelineJob, error) { t.Fatal("unexpected re-read"); return nil, nil },
			updatePod:   func(uid, phase string) error { podUpdates = append(podUpdates, uid+"="+phase); return nil },
			markUnknown: func(*internal.PipelineJob) { t.Fatal("unexpected unknown write") },
		}
		healStuckCompletedJob(job, healJobLookup{gone: true}, deps)
		if len(written) != 1 || !internal.IsValidFinalStatus(written[0]) || written[0].Active != 0 || written[0].Succeeded != 1 {
			t.Fatalf("normalized writes = %+v, want one clean final success", written)
		}
		if len(podUpdates) != 1 || podUpdates[0] != "uid-1=Succeeded" {
			t.Fatalf("pod updates = %v, want uid-1=Succeeded", podUpdates)
		}
	})

	t.Run("K8s gone normalization error skips pod updates", func(t *testing.T) {
		job := internal.PipelineJob{
			Name:   name,
			Status: mustMarshalStatus(t, internal.JobStatus{Final: true, Active: 1, Succeeded: 1}),
			Pods:   runningPod,
		}
		var podUpdates []string
		deps := healDeps{
			updateTerminal:  func(string, *batchv1.Job, bool) (bool, error) { t.Fatal("unexpected K8s write"); return false, nil },
			writeNormalized: func(string, internal.JobStatus) (bool, error) { return false, errors.New("db down") },
			getJob:          func(string) (*internal.PipelineJob, error) { t.Fatal("unexpected re-read"); return nil, nil },
			updatePod:       func(uid, phase string) error { podUpdates = append(podUpdates, uid+"="+phase); return nil },
			markUnknown:     func(*internal.PipelineJob) { t.Fatal("unexpected unknown write") },
		}
		healStuckCompletedJob(job, healJobLookup{gone: true}, deps)
		if len(podUpdates) != 0 {
			t.Fatalf("pod updates = %v, want none when job write failed", podUpdates)
		}
	})

	t.Run("K8s gone clean final converges pods without rewrite", func(t *testing.T) {
		job := internal.PipelineJob{
			Name:   name,
			Status: mustMarshalStatus(t, internal.JobStatus{Final: true, Failed: 1}),
			Pods:   runningPod,
		}
		var podUpdates []string
		deps := healDeps{
			updateTerminal:  func(string, *batchv1.Job, bool) (bool, error) { t.Fatal("unexpected K8s write"); return false, nil },
			writeNormalized: func(string, internal.JobStatus) (bool, error) { t.Fatal("clean final must not be rewritten"); return false, nil },
			getJob:          func(string) (*internal.PipelineJob, error) { t.Fatal("unexpected re-read"); return nil, nil },
			updatePod:       func(uid, phase string) error { podUpdates = append(podUpdates, uid+"="+phase); return nil },
			markUnknown:     func(*internal.PipelineJob) { t.Fatal("unexpected unknown write") },
		}
		healStuckCompletedJob(job, healJobLookup{gone: true}, deps)
		if len(podUpdates) != 1 || podUpdates[0] != "uid-1=Failed" {
			t.Fatalf("pod updates = %v, want uid-1=Failed", podUpdates)
		}
	})

	// Regression for the P1: with the K8s Job gone, a non-final per-step
	// succeeded=1 plus a Running pod must converge to Unknown (clearing the
	// step counter), never be promoted to a protected whole-job success.
	t.Run("K8s gone with step success and running pod converges to Unknown", func(t *testing.T) {
		job := internal.PipelineJob{
			Name:   name,
			Status: mustMarshalStatus(t, internal.JobStatus{Active: 0, Succeeded: 1, Failed: 0}),
			Pods:   runningPod,
		}
		if !internal.NeedsHeal(job.Status, job.Pods) {
			t.Fatal("step-success row with running pod must be selected by needsHeal")
		}
		var podUpdates []string
		deps := healDeps{
			updateTerminal:  func(string, *batchv1.Job, bool) (bool, error) { t.Fatal("must not derive terminal outcome"); return false, nil },
			writeNormalized: func(string, internal.JobStatus) (bool, error) { t.Fatal("must not promote step success to final"); return false, nil },
			getJob:          func(string) (*internal.PipelineJob, error) { t.Fatal("unexpected re-read"); return nil, nil },
			markUnknown: func(dbJob *internal.PipelineJob) {
				status, ok := outcomeUnknownStatus(dbJob.Status)
				if !ok {
					t.Fatal("step success must converge to outcome_unknown")
				}
				if status.Active != 0 || status.Succeeded != 0 || status.Failed != 0 || status.Final || !status.OutcomeUnknown {
					t.Errorf("converged status = %+v, want all counters/flags cleared and outcome_unknown", status)
				}
				convergePodPhases(dbJob.Pods, "Unknown", func(uid, phase string) error {
					podUpdates = append(podUpdates, uid+"="+phase)
					return nil
				})
			},
		}
		healStuckCompletedJob(job, healJobLookup{gone: true}, deps)
		if len(podUpdates) != 1 || podUpdates[0] != "uid-1=Unknown" {
			t.Fatalf("pod updates = %v, want uid-1=Unknown", podUpdates)
		}
	})

	// A dirty historical row carrying both outcomes must not be rejected by
	// both resolveHealOutcome and outcomeUnknownStatus (which would leave
	// active=1 forever). It must converge to a clean Unknown row.
	t.Run("both-outcomes dirty row converges to Unknown after NotFound", func(t *testing.T) {
		job := internal.PipelineJob{
			Name:   name,
			Status: mustMarshalStatus(t, internal.JobStatus{Active: 1, Final: true, Succeeded: 1, Failed: 1}),
			Pods:   runningPod,
		}
		if !internal.NeedsHeal(job.Status, job.Pods) {
			t.Fatal("dirty both-outcomes row must be selected by NeedsHeal")
		}
		lookup := lookupHealJob(fake.NewSimpleClientset(), "pipeline", name)
		if !lookup.gone || lookup.retry || lookup.job != nil {
			t.Fatalf("lookup = %+v, want confirmed NotFound", lookup)
		}
		var converged internal.JobStatus
		var podUpdates []string
		deps := healDeps{
			updateTerminal:  func(string, *batchv1.Job, bool) (bool, error) { t.Fatal("invalid final must not be treated as an outcome"); return false, nil },
			writeNormalized: func(string, internal.JobStatus) (bool, error) { t.Fatal("invalid final must not be normalized"); return false, nil },
			getJob:          func(string) (*internal.PipelineJob, error) { t.Fatal("unexpected re-read"); return nil, nil },
			markUnknown: func(dbJob *internal.PipelineJob) {
				status, ok := outcomeUnknownStatus(dbJob.Status)
				if !ok {
					t.Fatal("both-outcomes dirty row must converge to outcome_unknown")
				}
				converged = status
				convergePodPhases(dbJob.Pods, "Unknown", func(uid, phase string) error {
					podUpdates = append(podUpdates, uid+"="+phase)
					return nil
				})
			},
		}
		healStuckCompletedJob(job, lookup, deps)
		if converged.Active != 0 || converged.Succeeded != 0 || converged.Failed != 0 || converged.Final || !converged.OutcomeUnknown {
			t.Errorf("converged status = %+v, want clean outcome_unknown with all counters cleared", converged)
		}
		if len(podUpdates) != 1 || podUpdates[0] != "uid-1=Unknown" {
			t.Fatalf("pod updates = %v, want uid-1=Unknown", podUpdates)
		}
	})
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

func TestCloseoutReady(t *testing.T) {
	cases := []struct {
		name  string
		state jobCloseoutState
		want  bool
	}{
		{"polling exhausted with active job", jobCloseoutState{podSynced: false}, false},
		{"no cached pods with active job", jobCloseoutState{podSynced: true}, false},
		{"pod get timeout with active job", jobCloseoutState{podSynced: false, retry: true}, false},
		{"job get error", jobCloseoutState{retry: true}, false},
		{"terminal job condition releases even with running pod", jobCloseoutState{podSynced: false, jobTerminal: true}, true},
		{"confirmed job gone releases", jobCloseoutState{podSynced: false, jobGone: true}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := closeoutReady(tc.state); got != tc.want {
				t.Errorf("closeoutReady(%+v) = %v, want %v", tc.state, got, tc.want)
			}
		})
	}
}

func TestSyncFinalPodPhases(t *testing.T) {
	pods := []internal.PipelinePod{{PodUid: "uid-1", PodName: "pod-1"}}

	t.Run("pod NotFound uses runner final phase", func(t *testing.T) {
		var updates []string
		synced, retry := syncFinalPodPhases(pods,
			func(string) (*v1.Pod, error) { return nil, apierrors.NewNotFound(v1.Resource("pods"), "pod-1") },
			func(uid, phase string) error { updates = append(updates, uid+"="+phase); return nil },
			"Failed")
		if !synced || retry || len(updates) != 1 || updates[0] != "uid-1=Failed" {
			t.Fatalf("(synced=%v retry=%v updates=%v), want (true, false, [uid-1=Failed])", synced, retry, updates)
		}
	})

	t.Run("pod Get timeout does not guess a phase", func(t *testing.T) {
		var updates []string
		synced, retry := syncFinalPodPhases(pods,
			func(string) (*v1.Pod, error) { return nil, apierrors.NewTimeoutError("apiserver timeout", 1) },
			func(uid, phase string) error { updates = append(updates, uid+"="+phase); return nil },
			"Failed")
		if synced || !retry || len(updates) != 0 {
			t.Fatalf("(synced=%v retry=%v updates=%v), want (false, true, [])", synced, retry, updates)
		}
	})

	t.Run("running pod stays unsynced without retry", func(t *testing.T) {
		var updates []string
		synced, retry := syncFinalPodPhases(pods,
			func(string) (*v1.Pod, error) { return &v1.Pod{Status: v1.PodStatus{Phase: v1.PodRunning}}, nil },
			func(uid, phase string) error { updates = append(updates, uid+"="+phase); return nil },
			"Failed")
		if synced || retry || len(updates) != 0 {
			t.Fatalf("(synced=%v retry=%v updates=%v), want (false, false, [])", synced, retry, updates)
		}
	})

	t.Run("terminal pod phase is written as observed", func(t *testing.T) {
		var updates []string
		synced, retry := syncFinalPodPhases(pods,
			func(string) (*v1.Pod, error) { return &v1.Pod{Status: v1.PodStatus{Phase: v1.PodSucceeded}}, nil },
			func(uid, phase string) error { updates = append(updates, uid+"="+phase); return nil },
			"Failed")
		if !synced || retry || len(updates) != 1 || updates[0] != "uid-1=Succeeded" {
			t.Fatalf("(synced=%v retry=%v updates=%v), want (true, false, [uid-1=Succeeded])", synced, retry, updates)
		}
	})
}

func TestCloseoutMissingJob(t *testing.T) {
	notFound := apierrors.NewNotFound(batchv1.Resource("jobs"), "neutron-job-1")
	timeout := apierrors.NewTimeoutError("apiserver timeout", 1)
	validFinal := mustMarshalStatus(t, internal.JobStatus{Final: true, Succeeded: 1})

	cases := []struct {
		name   string
		status string
		err    error
		want   bool
	}{
		{"NotFound with valid final closes out", validFinal, notFound, true},
		{"timeout with valid final retries", validFinal, timeout, false},
		{"nil error does not use this branch", validFinal, nil, false},
		{"NotFound with step-only result does not close out", mustMarshalStatus(t, internal.JobStatus{Succeeded: 1}), notFound, false},
		{"NotFound with empty status does not close out", "", notFound, false},
		{"NotFound with corrupted status does not close out", `{not-json`, notFound, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := closeoutMissingJob(tc.status, tc.err); got != tc.want {
				t.Errorf("closeoutMissingJob(%q, %v) = %v, want %v", tc.status, tc.err, got, tc.want)
			}
		})
	}

	// The restart sequence: final persisted, API died before async closeout,
	// K8s Job then deleted. Repeated reconciler ticks close the row once and
	// never refresh completed_at.
	t.Run("repeated ticks preserve first completed_at", func(t *testing.T) {
		db := &fakeCompletionStore{}
		var first time.Time
		for i := 0; i < 3; i++ {
			if !closeoutMissingJob(validFinal, notFound) {
				t.Fatalf("tick %d should close out the row", i)
			}
			db.markCompleted()
			if i == 0 {
				first = db.completedAt
			} else if !db.completedAt.Equal(first) {
				t.Fatalf("tick %d refreshed completed_at: %v -> %v", i, first, db.completedAt)
			}
		}
	})
}
