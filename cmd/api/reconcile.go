package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"neutron/internal"
)

const (
	// reconcileGracePeriod is how long the reconciler waits after a K8s Job
	// reaches a terminal state before assuming the runner's final report will
	// never arrive and closing the job out itself.
	reconcileGracePeriod = 2 * time.Minute
	// reconcileStaleAfter is the terminal age past which a never-reported job
	// is closed out silently instead of sending a late completion notification.
	reconcileStaleAfter = time.Hour
)

// startReconciler launches a background loop that closes out jobs whose K8s
// Job reached a terminal state without the runner delivering its final report
// (checkout conflict, image pull failure, OOM kill, crash). Such jobs would
// otherwise never send a completion notification nor be marked completed.
func (s *Server) startReconciler(ctx context.Context, interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.reconcileOnce()
				// Heal runs on the same tick but as a separate step so a failure
				// to list uncompleted jobs (which returns early from
				// reconcileOnce) does not also block the heal path.
				s.healStuckCompletedJobs()
			}
		}
	}()
}

// reconcileOnce closes out uncompleted jobs whose K8s Job is terminal but that
// never delivered a final runner report. It is deliberately single-instance:
// with multiple API replicas each running a reconciler, a job could be closed
// out (and notified) more than once. The grace window after the K8s terminal
// time is what keeps a normally-finishing job — whose final report arrives
// within that window — from being double-notified.
func (s *Server) reconcileOnce() {
	jobs, err := s.repo.ListUncompletedJobs(7)
	if err != nil {
		log.Printf("reconciler: failed to list uncompleted jobs: %v", err)
		return
	}
	for _, j := range jobs {
		k8sJob, err := s.clientSet.BatchV1().Jobs(s.config.Kubernetes.Namespace).Get(context.Background(), j.Name, metav1.GetOptions{})
		if err != nil {
			// Deleted or not visible in K8s — leave the row alone; the
			// running-siblings endpoint already filters these out.
			continue
		}
		terminalAt, ok := jobTerminalTime(&k8sJob.Status)
		if !ok {
			continue // still running
		}
		age := time.Since(terminalAt)
		if age < reconcileGracePeriod {
			continue // give the runner time to deliver its final report
		}
		failed := k8sJob.Status.Succeeded == 0
		if age > reconcileStaleAfter {
			// Stale zombie (e.g. from before this feature existed): close it
			// out silently instead of sending a flood of late notifications.
			// Still write the terminal status derived from K8s first: if the
			// Job disappears right after, the DB row already has an outcome
			// and healStuckCompletedJobs can converge its pod phases.
			log.Printf("reconciler: closing stale job %s (terminal %s ago, no notification)", j.Name, age.Truncate(time.Second))
			s.updateTerminalStatus(j.Name, k8sJob, failed)
			_ = s.repo.MarkJobCompleted(j.Name)
			continue
		}
		reason := k8sFailureReason(k8sJob)
		if failed && reason == "" {
			reason = "runner 未上报最终状态（容器异常退出或被杀死）"
		}
		s.updateTerminalStatus(j.Name, k8sJob, failed)
		s.notifyJobCompleted(&j, failed, reason)
		_ = s.repo.MarkJobCompleted(j.Name)
		outcome := "succeeded"
		if failed {
			outcome = "failed"
		}
		log.Printf("reconciler: job %s %s without a final runner report (terminal %s ago), sent completion notification", j.Name, outcome, age.Truncate(time.Second))
	}
}

// healStuckCompletedJobs corrects jobs that are marked completed in the DB but
// whose status is still non-terminal (stuck as "running"). This happens when a
// status poll races the runner's final report and overwrites the terminal
// outcome with active:1 before MarkJobCompleted runs. The K8s Job is the
// source of truth for the outcome; the terminal status is written back so the
// status page stops showing these jobs as running.
//
// It runs on its own schedule (once per reconcile tick) rather than as a
// side-effect of the uncompleted-jobs loop above, so a failure to list
// uncompleted jobs does not also block the heal path.
func (s *Server) healStuckCompletedJobs() {
	jobs, err := s.repo.ListStuckCompletedJobs(7)
	if err != nil {
		log.Printf("reconciler: failed to list stuck completed jobs: %v", err)
		return
	}
	for _, j := range jobs {
		lookup := lookupHealJob(s.clientSet, s.config.Kubernetes.Namespace, j.Name)
		if lookup.retry {
			continue
		}

		// The K8s Job is authoritative when it is still around and terminal;
		// when it is confirmed gone (TTL-cleaned), the DB status is the last
		// record — if it already carries a terminal outcome (the runner
		// reported it before the Job was cleaned up), pod phases can still
		// converge from it. If neither source has an outcome, converge to
		// Unknown without guessing success or failure.
		failed, ok := resolveHealOutcome(lookup.job, j.Status)
		if !ok {
			s.markOutcomeUnknown(&j)
			continue
		}
		if lookup.job != nil {
			s.updateTerminalStatus(j.Name, lookup.job, failed)
		}

		// Write back terminal pod phases. The runner's final-report goroutine
		// polls the K8s pod for at most ~10s and can give up before the pod
		// reaches a terminal phase; once the job is marked completed the status
		// page serves DB data only, so the phase would otherwise stay "Running"
		// forever even though the job succeeded.
		convergePodPhases(j.Pods, terminalPodPhase(failed), s.repo.UpdatePodStatus)

		outcome := "succeeded"
		if failed {
			outcome = "failed"
		}
		log.Printf("reconciler: healed stuck completed job %s -> %s", j.Name, outcome)
	}
}

// healJobLookup classifies the K8s Job state for healing a stuck completed row.
// Only a confirmed NotFound allows converging to Unknown; transient API errors
// and non-terminal Jobs must retry on later ticks so a real outcome is never
// discarded prematurely.
type healJobLookup struct {
	job   *batchv1.Job // non-nil only when the K8s Job exists and is terminal
	gone  bool         // true only when K8s confirmed NotFound
	retry bool         // transient error or non-terminal Job: try again next tick
}

func lookupHealJob(client kubernetes.Interface, namespace, name string) healJobLookup {
	k8sJob, err := client.BatchV1().Jobs(namespace).Get(context.Background(), name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return healJobLookup{gone: true}
	case err != nil:
		log.Printf("reconciler: failed to inspect K8s Job %s for heal, will retry: %v", name, err)
		return healJobLookup{retry: true}
	case !hasJobTerminalTime(k8sJob):
		// No CompletionTime and no JobFailed condition (e.g. a Job deleted
		// mid-run, or an unusual terminal state): wait rather than guessing.
		return healJobLookup{retry: true}
	default:
		return healJobLookup{job: k8sJob}
	}
}

// resolveHealOutcome decides the terminal outcome for a stuck completed job.
// k8sJob is non-nil only when the K8s Job is confirmed terminal; when nil (the
// K8s Job is confirmed gone), the persisted status JSON is consulted. Returns
// ok=false when no terminal outcome can be derived from either source.
func resolveHealOutcome(k8sJob *batchv1.Job, statusJSON string) (failed bool, ok bool) {
	if k8sJob != nil {
		return k8sJob.Status.Succeeded == 0, true
	}
	var status internal.JobStatus
	if err := json.Unmarshal([]byte(statusJSON), &status); err != nil {
		return false, false
	}
	if status.Succeeded == 0 && status.Failed == 0 {
		return false, false
	}
	return status.Failed > 0, true
}

// convergePodPhases writes phase to every cached pod that still claims to be
// live, logging failures so a later reconciler tick retries the update.
func convergePodPhases(pods []internal.PipelinePod, phase string, update func(uid, phase string) error) {
	for _, pod := range pods {
		if internal.IsConvergedPodPhase(pod.Phase) {
			continue
		}
		if err := update(pod.PodUid, phase); err != nil {
			log.Printf("reconciler: failed to converge phase of pod %s: %v", pod.PodName, err)
		}
	}
}

// terminalPodPhase returns the K8s pod phase a terminal job outcome maps to.
func terminalPodPhase(failed bool) string {
	if failed {
		return "Failed"
	}
	return "Succeeded"
}

// updateTerminalStatus writes a terminal JobStatus derived from K8s Job
// annotations so the status page (which serves DB data for completed jobs)
// shows an outcome even though the runner never reported one. The final flag
// marks it authoritative so status polls cannot clobber it, and the conditional
// write ensures a late runner final report is never overwritten.
func (s *Server) updateTerminalStatus(jobName string, k8sJob *batchv1.Job, failed bool) {
	_, _ = s.repo.UpdateJobStatusIfNotFinal(jobName, terminalStatusFromK8sJob(k8sJob, failed))
}

// terminalStatusFromK8sJob builds the terminal status derived from a finished
// K8s Job. Final=true protects the recorded outcome from later non-final status
// writes; UpdateJobStatusIfNotFinal prevents it from replacing an earlier
// authoritative final report.
func terminalStatusFromK8sJob(k8sJob *batchv1.Job, failed bool) internal.JobStatus {
	ann := k8sJob.Annotations
	status := internal.JobStatus{
		WebhookType: ann["sourceType"],
		TriggerType: ann["triggerType"],
		RepoUrl:     ann["gitPath"],
		ProjectUrl:  ann["sourceLink"],
		SourceUrl:   ann["sourceUrl"],
		Description: k8sFailureReason(k8sJob),
		Final:       true,
	}
	if failed {
		status.Failed = 1
	} else {
		status.Succeeded = 1
	}
	return status
}

// markOutcomeUnknown converges a completed row whose K8s Job is gone and whose
// status has no terminal outcome. It does not guess succeeded/failed; it clears
// the misleading active flag, records OutcomeUnknown and moves cached pod
// phases off "Running" so the UI stops showing a live run. Pod convergence is
// retried independently so an interrupted pod write heals on a later tick.
func (s *Server) markOutcomeUnknown(dbJob *internal.PipelineJob) {
	if !isOutcomeUnknownStatus(dbJob.Status) {
		status, ok := outcomeUnknownStatus(dbJob.Status)
		if !ok {
			return
		}
		updated, err := s.repo.UpdateJobStatusIfNotFinal(dbJob.Name, status)
		if err != nil || !updated {
			// A final outcome landed concurrently, or the write failed: do not
			// touch pod phases on the basis of an unwritten status.
			return
		}
		log.Printf("reconciler: marked completed job %s outcome unknown (K8s Job gone, no terminal status)", dbJob.Name)
	}
	convergePodPhases(dbJob.Pods, "Unknown", s.repo.UpdatePodStatus)
}

func isOutcomeUnknownStatus(statusJSON string) bool {
	var status internal.JobStatus
	return json.Unmarshal([]byte(statusJSON), &status) == nil && status.OutcomeUnknown
}

// outcomeUnknownStatus converts a non-terminal status into an explicit
// outcome-unknown status, preserving descriptive fields. Returns ok=false when
// there is nothing to converge (corrupted JSON, already unknown, or a final
// terminal outcome that must not be touched).
func outcomeUnknownStatus(statusJSON string) (internal.JobStatus, bool) {
	var status internal.JobStatus
	if statusJSON != "" {
		if err := json.Unmarshal([]byte(statusJSON), &status); err != nil {
			return internal.JobStatus{}, false
		}
	}
	if status.Skipped || status.OutcomeUnknown || status.Succeeded > 0 || status.Failed > 0 || status.Final {
		return internal.JobStatus{}, false
	}
	status.Active = 0
	status.OutcomeUnknown = true
	status.Description = "Kubernetes Job 已不存在，任务结果未知"
	return status, true
}

func hasJobTerminalTime(k8sJob *batchv1.Job) bool {
	_, ok := jobTerminalTime(&k8sJob.Status)
	return ok
}

// jobTerminalTime returns when the K8s Job reached a terminal state, and
// whether it is terminal at all.
func jobTerminalTime(st *batchv1.JobStatus) (time.Time, bool) {
	if st.CompletionTime != nil {
		return st.CompletionTime.Time, true
	}
	for _, c := range st.Conditions {
		if c.Type == batchv1.JobFailed && c.Status == v1.ConditionTrue && !c.LastTransitionTime.IsZero() {
			return c.LastTransitionTime.Time, true
		}
	}
	return time.Time{}, false
}

// k8sFailureReason returns the JobFailed condition reason/message, if present.
func k8sFailureReason(k8sJob *batchv1.Job) string {
	for _, c := range k8sJob.Status.Conditions {
		if c.Type == batchv1.JobFailed && c.Status == v1.ConditionTrue {
			if c.Message != "" {
				return fmt.Sprintf("%s: %s", c.Reason, c.Message)
			}
			return c.Reason
		}
	}
	return ""
}
