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
			// A confirmed NotFound with an already-persisted final outcome is
			// closed out idempotently: e.g. the API restarted before the async
			// pod closeout ran, or handleKill wrote final before failing to
			// mark completed. Never guess an outcome or re-notify; leftover pod
			// phases are handled by healStuckCompletedJobs.
			if closeoutMissingJob(j.Status, err) {
				if _, markErr := s.repo.MarkJobCompleted(j.Name); markErr != nil {
					log.Printf("reconciler: failed to close completed row %s with final status: %v", j.Name, markErr)
				} else {
					log.Printf("reconciler: closed completed row %s with persisted final status (K8s Job gone)", j.Name)
				}
			}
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
			wrote, ready := s.ensureTerminalStatus(j.Name, k8sJob, failed)
			if !ready {
				continue
			}
			if _, err := s.repo.MarkJobCompleted(j.Name); err != nil {
				log.Printf("reconciler: failed to mark stale job %s completed, will retry: %v", j.Name, err)
				continue
			}
			if wrote {
				s.convergeCompletedPods(j.Name, failed)
			}
			continue
		}
		reason := k8sFailureReason(k8sJob)
		if failed && reason == "" {
			reason = "runner 未上报最终状态（容器异常退出或被杀死）"
		}
		wrote, ready := s.ensureTerminalStatus(j.Name, k8sJob, failed)
		if !ready {
			continue
		}
		// Only notify when this call wrote the first valid final status; a CAS
		// miss means a runner final report (or an earlier reconcile) already
		// owned the notification. Marking completed preserves completed_at.
		if wrote {
			s.notifyJobCompleted(&j, failed, reason)
		}
		if _, err := s.repo.MarkJobCompleted(j.Name); err != nil {
			log.Printf("reconciler: failed to mark job %s completed: %v", j.Name, err)
		}
		if wrote {
			s.convergeCompletedPods(j.Name, failed)
		}
		outcome := "succeeded"
		if failed {
			outcome = "failed"
		}
		log.Printf("reconciler: job %s %s without a final runner report (terminal %s ago)", j.Name, outcome, age.Truncate(time.Second))
	}
}

// ensureTerminalStatus persists a K8s-derived terminal outcome and reports
// whether the row is ready to be marked completed. On a DB write error it
// returns ready=false so the caller defers both notification and completion,
// leaving the row for the next reconciler tick. On a CAS miss it re-reads the
// persisted status and only accepts completion when a valid final outcome
// already exists; wrote=false tells the caller not to send a second notification.
func (s *Server) ensureTerminalStatus(jobName string, k8sJob *batchv1.Job, failed bool) (wrote bool, ready bool) {
	updated, err := s.updateTerminalStatus(jobName, k8sJob, failed)
	var existing internal.JobStatus
	if !updated && err == nil {
		existing, err = s.repo.GetJobStatus(jobName)
	}
	wrote, ready = terminalWriteDecision(updated, err, existing)
	if !ready {
		log.Printf("reconciler: terminal outcome for %s not persisted (will retry): %v", jobName, err)
	}
	return wrote, ready
}

// terminalWriteDecision decides whether a completion notification (wrote) and
// completion marking (ready) are allowed after attempting to persist a
// K8s-derived terminal status. A DB error defers both; a CAS miss is accepted
// only when a valid final outcome is already persisted, without re-notifying.
func terminalWriteDecision(updated bool, err error, existing internal.JobStatus) (wrote bool, ready bool) {
	if err != nil {
		return false, false
	}
	if updated {
		return true, true
	}
	return false, isFinalReport(existing)
}

// closeoutMissingJob reports whether an uncompleted row whose K8s Job lookup
// failed can be closed out from its persisted status. Only a confirmed NotFound
// plus a valid job-level final outcome qualifies: transient K8s API errors and
// rows carrying only per-step results must never be closed out here.
func closeoutMissingJob(statusJSON string, k8sErr error) bool {
	if !apierrors.IsNotFound(k8sErr) {
		return false
	}
	var status internal.JobStatus
	if err := json.Unmarshal([]byte(statusJSON), &status); err != nil {
		return false
	}
	return isFinalReport(status)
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
	deps := healDeps{
		updateTerminal:  s.updateTerminalStatus,
		writeNormalized: s.repo.UpdateDerivedTerminalStatus,
		getJob:          s.repo.GetJobByName,
		updatePod:       s.repo.UpdatePodStatusIfNotTerminal,
		markUnknown:     s.markOutcomeUnknown,
	}
	for _, j := range jobs {
		lookup := lookupHealJob(s.clientSet, s.config.Kubernetes.Namespace, j.Name)
		healStuckCompletedJob(j, lookup, deps)
	}
}

// healDeps bundles the side effects one heal attempt needs so the decision
// logic can be exercised with injected write failures and CAS misses.
type healDeps struct {
	updateTerminal  func(jobName string, k8sJob *batchv1.Job, failed bool) (bool, error)
	writeNormalized func(jobName string, status internal.JobStatus) (bool, error)
	getJob          func(jobName string) (*internal.PipelineJob, error)
	updatePod       func(uid, phase string) error
	markUnknown     func(dbJob *internal.PipelineJob)
}

// healStuckCompletedJob heals one stuck completed row.
//
// The K8s Job is authoritative when it is still around and terminal; when it is
// confirmed gone (TTL-cleaned), the DB status is the last record — if it already
// carries a terminal outcome (the runner reported it before the Job was cleaned
// up), pod phases can still converge from it. If neither source has an outcome,
// converge to Unknown without guessing success or failure.
//
// A status write failure skips pod convergence for this tick so the row stays
// in the stuck set and is retried; a CAS miss (a valid final outcome landed
// concurrently, e.g. a runner final report) re-reads the row and converges pods
// toward the outcome actually persisted instead of the stale snapshot.
func healStuckCompletedJob(j internal.PipelineJob, lookup healJobLookup, deps healDeps) {
	if lookup.retry {
		return
	}
	failed, ok := resolveHealOutcome(lookup.job, j.Status)
	if !ok {
		deps.markUnknown(&j)
		return
	}

	pods := j.Pods
	switch {
	case lookup.job != nil:
		updated, err := deps.updateTerminal(j.Name, lookup.job, failed)
		if err != nil {
			log.Printf("reconciler: failed to write terminal outcome for %s, will retry: %v", j.Name, err)
			return
		}
		if !updated {
			freshFailed, freshPods, ok := reloadHealedOutcome(deps, j.Name)
			if !ok {
				return
			}
			failed, pods = freshFailed, freshPods
		}
	default:
		// K8s Job is confirmed gone: the DB status is the only outcome source.
		// Normalize a dirty row (e.g. active:1 alongside succeeded:1) so it
		// leaves the stuck set.
		normalized, needWrite := normalizedTerminalStatus(j.Status, failed)
		if needWrite {
			updated, err := deps.writeNormalized(j.Name, normalized)
			if err != nil {
				log.Printf("reconciler: failed to normalize terminal outcome for %s, will retry: %v", j.Name, err)
				return
			}
			if !updated {
				freshFailed, freshPods, ok := reloadHealedOutcome(deps, j.Name)
				if !ok {
					return
				}
				failed, pods = freshFailed, freshPods
			}
		}
	}

	// Write back terminal pod phases. The runner's final-report goroutine polls
	// the K8s pod for at most ~10s and can give up before the pod reaches a
	// terminal phase; once the job is marked completed the status page serves
	// DB data only, so the phase would otherwise stay "Running" forever even
	// though the job succeeded.
	convergePodPhases(pods, terminalPodPhase(failed), deps.updatePod)

	outcome := "succeeded"
	if failed {
		outcome = "failed"
	}
	log.Printf("reconciler: healed stuck completed job %s -> %s", j.Name, outcome)
}

// reloadHealedOutcome refreshes the row after a terminal CAS miss and derives
// the outcome to converge pods toward from the persisted valid final status.
// ok=false means nothing was persisted yet (or the read failed): retry next tick.
func reloadHealedOutcome(deps healDeps, jobName string) (failed bool, pods []internal.PipelinePod, ok bool) {
	fresh, err := deps.getJob(jobName)
	if err != nil {
		log.Printf("reconciler: failed to re-read %s after terminal CAS miss, will retry: %v", jobName, err)
		return false, nil, false
	}
	failed, ok = persistedOutcome(fresh.Status)
	if !ok {
		return false, nil, false
	}
	return failed, fresh.Pods, true
}

// persistedOutcome extracts the outcome from a persisted status, accepting
// only the canonical valid final shape. ok=false when the row holds no valid
// final outcome (the next tick will heal or mark it Unknown).
func persistedOutcome(statusJSON string) (failed bool, ok bool) {
	var status internal.JobStatus
	if err := json.Unmarshal([]byte(statusJSON), &status); err != nil {
		return false, false
	}
	if !internal.IsValidFinalStatus(status) {
		return false, false
	}
	return status.Failed == 1, true
}

// normalizedTerminalStatus cleans a persisted status whose K8s Job is gone
// into a canonical final status (active=0, final=true, exactly one outcome
// flag), preserving descriptive fields. needWrite=false means the row is
// already a clean valid final status.
func normalizedTerminalStatus(statusJSON string, failed bool) (status internal.JobStatus, needWrite bool) {
	if err := json.Unmarshal([]byte(statusJSON), &status); err != nil {
		return internal.JobStatus{}, false
	}
	if internal.IsValidFinalStatus(status) {
		return status, false
	}
	status.Active = 0
	status.Skipped = false
	status.OutcomeUnknown = false
	status.Final = true
	status.Succeeded = 0
	status.Failed = 0
	if failed {
		status.Failed = 1
	} else {
		status.Succeeded = 1
	}
	return status, true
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
// K8s Job is confirmed gone), only a job-level final outcome (final:true with
// exactly one of succeeded:1 / failed:1) in the persisted status is accepted —
// a per-step succeeded/failed report must not be solidified as the whole
// pipeline's result. Returns ok=false when no authoritative outcome exists.
func resolveHealOutcome(k8sJob *batchv1.Job, statusJSON string) (failed bool, ok bool) {
	if k8sJob != nil {
		return k8sJob.Status.Succeeded == 0, true
	}
	var status internal.JobStatus
	if err := json.Unmarshal([]byte(statusJSON), &status); err != nil {
		return false, false
	}
	if !internal.IsFinalOutcome(status) {
		return false, false
	}
	return status.Failed == 1, true
}

// convergeCompletedPods writes terminal pod phases for a job the reconciler
// just closed out, so the same tick's heal pass does not need to re-fetch the
// K8s Job for it.
func (s *Server) convergeCompletedPods(jobName string, failed bool) {
	fresh, err := s.repo.GetJobByName(jobName)
	if err != nil {
		log.Printf("reconciler: failed to load pods of completed job %s: %v", jobName, err)
		return
	}
	convergePodPhases(fresh.Pods, terminalPodPhase(failed), s.repo.UpdatePodStatusIfNotTerminal)
}

// convergePodPhases writes phase to every cached pod that still claims to be
// live, logging failures so a later reconciler tick retries the update.
func convergePodPhases(pods []internal.PipelinePod, phase string, update func(uid, phase string) error) {
	for _, pod := range pods {
		if internal.IsConvergedPodPhase(pod.Phase, phase) {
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
// shows an outcome even though the runner never reported one. The conditional
// write protects an existing valid final outcome (runner or earlier reconcile)
// while allowing recovery of active, Unknown, or malformed-final rows.
func (s *Server) updateTerminalStatus(jobName string, k8sJob *batchv1.Job, failed bool) (bool, error) {
	return s.repo.UpdateDerivedTerminalStatus(jobName, terminalStatusFromK8sJob(k8sJob, failed))
}

// terminalStatusFromK8sJob builds the terminal status derived from a finished
// K8s Job. Final=true protects the recorded outcome from later non-final status
// writes; UpdateDerivedTerminalStatus prevents it from replacing an earlier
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
	if !internal.IsOutcomeUnknownStatus(dbJob.Status) {
		status, ok := outcomeUnknownStatus(dbJob.Status)
		if !ok {
			return
		}
		updated, err := s.repo.UpdateJobStatusIfNotFinal(dbJob.Name, status)
		if err != nil {
			log.Printf("reconciler: failed to mark job %s outcome unknown, will retry: %v", dbJob.Name, err)
			return
		}
		if !updated {
			// A final outcome landed concurrently: do not touch pod phases on
			// the basis of an unwritten status.
			return
		}
		log.Printf("reconciler: marked completed job %s outcome unknown (K8s Job gone, no terminal status)", dbJob.Name)
	} else {
		// Re-read current state: a runner final report may have landed since
		// ListStuckCompletedJobs took its snapshot. Never write Unknown pod
		// phases over a recovered terminal outcome from stale pod data.
		fresh, err := s.repo.GetJobByName(dbJob.Name)
		if err != nil || !internal.IsOutcomeUnknownStatus(fresh.Status) {
			return
		}
		dbJob = fresh
	}
	convergePodPhases(dbJob.Pods, "Unknown", s.repo.UpdatePodStatusIfNotTerminal)
}

// outcomeUnknownStatus converts a status with no authoritative job-level result
// into an explicit outcome-unknown status, preserving descriptive fields. It
// shares IsFinalOutcome with resolveHealOutcome, so a malformed final (no
// outcome, both outcomes, out-of-range counters) converges to Unknown instead
// of being rejected by both paths and left active forever. Returns ok=false
// only for corrupted JSON, skipped, already-unknown, or a job-level final
// outcome (which heal normalizes rather than forgetting).
func outcomeUnknownStatus(statusJSON string) (internal.JobStatus, bool) {
	var status internal.JobStatus
	if statusJSON != "" {
		if err := json.Unmarshal([]byte(statusJSON), &status); err != nil {
			return internal.JobStatus{}, false
		}
	}
	if status.Skipped || status.OutcomeUnknown || internal.IsFinalOutcome(status) {
		return internal.JobStatus{}, false
	}
	// Clear all outcome counters and flags: a residual step-level succeeded/failed
	// must not keep showing up in the UI or in status searches as a job outcome.
	status.Active = 0
	status.Succeeded = 0
	status.Failed = 0
	// Drop a malformed final flag: an Unknown row must not look final, and its
	// only protection should be outcome_unknown.
	status.Final = false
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
