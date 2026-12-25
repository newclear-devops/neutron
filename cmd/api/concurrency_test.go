package main

import (
	"context"
	"errors"
	"testing"

	"neutron/internal"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	testingk8s "k8s.io/client-go/testing"
)

func TestIsTerminalJob(t *testing.T) {
	tests := []struct {
		name string
		job  *batchv1.Job
		want bool
	}{
		{name: "nil", want: false},
		{name: "pending", job: &batchv1.Job{}, want: false},
		{name: "complete true", job: jobWithCondition(batchv1.JobComplete, "True"), want: true},
		{name: "failed true", job: jobWithCondition(batchv1.JobFailed, "True"), want: true},
		{name: "complete false", job: jobWithCondition(batchv1.JobComplete, "False"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isTerminalJob(tt.job); got != tt.want {
				t.Fatalf("isTerminalJob() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFindBlockingJob(t *testing.T) {
	tests := []struct {
		name       string
		objects    []runtime.Object
		candidates []internal.PipelineJob
		getError   error
		want       string
		wantErr    bool
	}{
		{
			name:       "nonterminal job blocks",
			objects:    []runtime.Object{&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "running", Namespace: "default"}}},
			candidates: []internal.PipelineJob{{Name: "running"}},
			want:       "running",
		},
		{
			name:       "terminal job does not block",
			objects:    []runtime.Object{jobWithCondition(batchv1.JobComplete, "True")},
			candidates: []internal.PipelineJob{{Name: "done"}},
		},
		{
			name:       "deleted job does not block",
			candidates: []internal.PipelineJob{{Name: "deleted"}},
		},
		{
			name:       "Kubernetes error fails closed",
			candidates: []internal.PipelineJob{{Name: "unknown"}},
			getError:   errors.New("Kubernetes unavailable"),
			wantErr:    true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := fake.NewSimpleClientset(tt.objects...)
			if tt.getError != nil {
				client.PrependReactor("get", "jobs", func(t testingk8s.Action) (bool, runtime.Object, error) {
					return true, nil, tt.getError
				})
			}
			got, err := findBlockingJob(context.Background(), client.BatchV1().Jobs("default"), tt.candidates)
			if (err != nil) != tt.wantErr {
				t.Fatalf("findBlockingJob() error = %v, wantErr %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Fatalf("findBlockingJob() = %q, want %q", got, tt.want)
			}
		})
	}
}

// A final report landing while the K8s Job is still Active must not release
// the same-job concurrency slot: ListUncompletedJobKey only excludes completed
// rows, and findBlockingJob checks the K8s Job condition on the candidates.
// MarkJobCompleted therefore belongs to pod closeout, not the final request.
func TestFinalReportDoesNotReleaseConcurrencyBeforePodCloseout(t *testing.T) {
	const name = "neutron-orderservice-build-260917000000-aaaa"
	activeK8sJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Status:     batchv1.JobStatus{Active: 1},
	}
	client := fake.NewSimpleClientset(activeK8sJob)

	finalStatus := mustMarshalStatus(t, internal.JobStatus{Final: true, Succeeded: 1})
	inFlight := internal.PipelineJob{Name: name, Status: finalStatus, Completed: false}
	candidates := []internal.PipelineJob{}
	if !inFlight.Completed {
		candidates = append(candidates, inFlight) // ListUncompletedJobKey predicate
	}
	blocking, err := findBlockingJob(context.Background(), client.BatchV1().Jobs("default"), candidates)
	if err != nil || blocking != name {
		t.Fatalf("findBlockingJob = (%q, %v), want %q (final report alone must not release the slot)", blocking, err, name)
	}

	// Completion is conditional on completed=false so a repeat final report
	// cannot release the placeholder early.
	query, args := internal.MarkCompletedWhere(name)
	if query != "name = ? AND completed = ?" || len(args) != 2 || args[1] != false {
		t.Fatalf("unexpected completion predicate: %q %v", query, args)
	}
	inFlight.Completed = true
	candidates = nil
	blocking, err = findBlockingJob(context.Background(), client.BatchV1().Jobs("default"), candidates)
	if err != nil || blocking != "" {
		t.Fatalf("findBlockingJob after completion = (%q, %v), want no blocker", blocking, err)
	}
}

func jobWithCondition(condition batchv1.JobConditionType, status corev1.ConditionStatus) *batchv1.Job {
	return &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "done", Namespace: "default"}, Status: batchv1.JobStatus{
		Conditions: []batchv1.JobCondition{{Type: condition, Status: status}},
	}}
}
