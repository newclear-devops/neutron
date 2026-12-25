# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Neutron is a lightweight CI/CD pipeline system built on Kubernetes. It receives webhooks from code hosting platforms (GitLab, Codeup), parses pipeline definitions from `neutron.yaml` in the repository, and launches Kubernetes Jobs to execute pipeline steps. Each runner reports status back to both the platform (GitLab commit statuses; Codeup no-op) and the Neutron API server for persistence and history tracking.

## Build Commands

```bash
make api      # builds API server → bin/neutron-api (CGO_ENABLED=0, statically linked)
make gitlab   # builds GitLab runner → bin/neutron-gitlab-runner
make codeup   # builds Codeup runner → bin/neutron-codeup-runner

# Full rebuild
make clean && make api && make gitlab && make codeup

# Build Docker images and load into kind
make kind-load

# Run tests (none exist yet)
go test ./...
```

## Architecture

### Three Binaries

**API Server** (`cmd/api/main.go`) — Gin-based HTTP server with SPA frontend:
- `GET /api/config` — returns runtime config (log URL template, namespace) for SPA
- `POST /api/register` — registers a project webhook (stores in MySQL with UUID)
- `POST /webhook/:id` — receives webhooks, auto-detects platform (GitLab/Codeup) via `X-Codeup-Event` header, fetches `neutron.yaml`, creates K8s Jobs. Query params on the webhook URL are passed as env vars to the pod.
- `POST /api/trigger` — programmatic pipeline trigger by repo URL, job name, ref, and custom env vars (bypasses trigger type validation)
- `GET /api/projects` — lists all registered projects
- `GET /api/projects/:id/jobs` — lists a project's jobs, **paginated**: `page` (1-based, capped at 1000), `page_size` (default 20, max 100), `job_name` (exact logical job key) and `all` (`1` drops the 7-day recency window and pages the full history) are query params; the response carries `jobs`, `total`, `page`, `page_size`
- `GET /api/projects/:id/job-names` — distinct logical job keys a project has ever run (**no** recency window, so a job idle for longer than the default window stays selectable), used to populate the filter dropdown (impossible to derive client-side once the list is paginated)
- `GET /api/status/:jobName` — job/pod status (JSON). Served from the DB for completed jobs, otherwise from the K8s API. If the K8s Job no longer exists (TTL cleanup) the DB row is served instead, with `stuck: true` when the row never reached a terminal outcome — no more updates will ever arrive for it. Only when neither exists does it 400. When the row has a parseable spec, the response includes `rerun: {"env": {...}, "reserved": [...], "publish": bool}` (baseline env for the rerun editor, the backend's reserved variable names, and whether the publish-job restriction applies) and `rerunnable: true`; both are driven by the same parse check.
- `POST /api/report/:jobName` — runners push status back to API server for persistence
- `POST /api/report/:jobName/link` — set a test report URL for a job (`{"report_url": "..."}`)
- `POST /api/jobs/:jobName/rerun` — rerun a webhook-created job by recreating a K8s Job from its persisted spec (same commit/trigger). Body is optional and strictly parsed (`env_overrides` map, `env_remove` list; unknown fields/trailing data/`null` → 400). The new row's spec/params snapshot the effective env; the original row is untouched. Reruns still report platform commit status like the original, so a rerun with corrected env refreshes the original commit's check results. Only class-A user variables from the original trigger (`spec.query_params`) can be modified or removed, and new non-reserved variables can be added; system/derived variables (the `reservedEnvNames` list) are immutable and reject both overrides and removals unless a legacy query-param shadow is being removed. Environment changes are rejected for publish jobs (name contains `publish`). Serialized spec/params must fit the MySQL TEXT limit (65,535 bytes each); oversized requests return 400. Only jobs with a parseable stored spec are rerunnable.
- `GET /api/default-pipeline` — returns the global default pipeline (`{"content": "..."}`, empty if unset). Shared by the SPA viewer and the pod-side runner fallback.
- `PUT /api/default-pipeline` — set the global default pipeline (`{"content": "..."}`). Validates non-empty content parses to a `model.Pipeline` with at least one job; empty content disables the fallback.
- SPA: `cmd/api/static/index.html` — vanilla JS with hash-based routing (#/, #/projects, #/project/:id, #/status/:name, #/snippets, #/default-pipeline)

**GitLab Runner** (`cmd/gitlab-runner/`) — runs inside K8s pods for GitLab projects:
- Reads config from environment variables (set by API server when creating the Job)
- Reads `neutron.yaml` from cloned repo, executes steps sequentially
- Uses CompositeReporter: reports to GitLab commit statuses + Neutron API (`/api/report/:jobName`)

**Codeup Runner** (`cmd/codeup-runner/`) — runs inside K8s pods for Codeup projects:
- Same execution logic as GitLab runner
- Uses CompositeReporter: NoOp reporter (Codeup has no status API) + Neutron API (`/api/report/:jobName`)

### Data Flow

1. Webhook → `/webhook/:id` (GitLab or Codeup)
2. API server auto-detects platform, parses webhook, fetches `neutron.yaml` via platform API. If the repo has no `neutron.yaml` (platform API returns 404), it falls back to the global default pipeline (see **Default Pipeline Fallback**); if no default is configured, the request fails.
3. API server creates K8s Job with platform-appropriate runner binary
4. Main container runs runner → reads `neutron.yaml` (or, if absent, fetches the global default via `GET /api/default-pipeline`) → executes steps → reports status to both the platform API and Neutron API (`/api/report/:jobName`)
5. Status queries (`/api/status/:jobName`) return from DB for completed jobs, or K8s API + persist to DB for active jobs

### Key Packages

- `internal/gitlab/` — GitLab webhook parsing (`parser.go`)
- `internal/codeup/` — Codeup webhook parsing (`parser.go`)
- `internal/parser/` — shared parsing logic: `base.go` (fetch neutron.yaml), `path.go` (repo URL → API path conversion for GitLab `%2F` and Codeup `%252F`)
- `internal/launcher/` — shared K8s Job creation (platform-agnostic). Job names are `neutron-<project>-<job>-<YYMMDDHHMMSS>-<4-char hex>` (see **Job Naming** below).
- `internal/model/` — domain models: `Config`, `Pipeline`, `Job`, `Step`, `RunnerConfig` + interfaces: `Reporter`, `PipelineParser`
- `internal/service/` — `Runner` (step execution, supports `SkipTriggerCheck`)
- `internal/repo.go` — MySQL data access (Repository pattern)
- `internal/notify/` — IM notification client (enterprise messaging, attachment format)
- `internal/ccwork/` — CCWork robot webhook client (group notifications, attachment format)
- `internal/reporter/` — Composite reporter (fan-out to multiple backends)
- `cmd/api/` — API server with embedded SPA (static/index.html)
- `cmd/gitlab-runner/` — GitLab runner binary + CompositeReporter (GitLab + Neutron)
- `cmd/codeup-runner/` — Codeup runner binary + CompositeReporter (NoOp + Neutron)

### Database (MySQL)

Tables auto-migrated by GORM:
- `neutron_project` (id, webhook_type, repo_url)
- `neutron_job` (id, project_id, name, **job_name**, status, notify, spec, **params**, completed, completed_at) — `notify` is JSON-encoded `model.Notify`; `spec` is JSON-encoded `model.JobSpec` (rerun snapshot), captured from the job's `neutron.yaml`/webhook at trigger time; `params` is JSON-encoded `model.JobParams` (ref/env/trigger context, see **Trigger Details**). `job_name` is the logical pipeline job key from `neutron.yaml` — it cannot be parsed back out of `name` reliably (both name segments are `[a-z0-9]` and either may be truncated), so it is stored in its own column; empty on rows created before it existed. Indexed on `(project_id, job_name)`. Both `spec` and `params` are MySQL `TEXT` (65,535-byte limit), so rerun validation measures the serialized JSON of each before launching.
- `neutron_pod` (id, job_id, pod_name, pod_uid, phase)
- `neutron_job_report` (id, job_name, report_url, created_at) — test report link per job
- `neutron_setting` (key, value, updated_at) — generic key/value store for global config; currently holds the default pipeline under key `default_pipeline` (see **Default Pipeline Fallback**)

### Configuration

Runtime config is `config.yaml` (gitignored). Shape defined by `internal/model/config.go`: host, port, database (MySQL DSN), salt, log_url (external log platform link template with {namespace} and {podName} placeholders, optional), slowdog_url (slowdog log platform base URL, optional — when set the status page shows a per-pod 日志 link to `{slowdog_url}?pod_name={podName}`), codebase map (url/token/skip_tls_verify per platform: GitLab, Codeup), pod_codebase (pod-side codebase addresses, optional), kubernetes (kube-config path — optional for in-cluster, auto-detected via ServiceAccount; required for out-of-cluster, namespace, git-private-key secret, init-image, checkout-image, image-pull-secrets, **job-ttl-minutes** — see **Job Cleanup (TTL)**, **job-active-deadline-minutes** — see **Stuck Runs: automatic cap and manual kill**, pod-api-url), notify (IM notification config: url, corp_id, app_id, skip_tls_verify), snippets (GitLab-backed snippet store, optional), gateway (codebase API gateway backing the manual trigger toolbar's branch/tag lists, optional), dependency (shared-dependency service backing its DEP_BRANCH dropdown, optional). Most fields can be overridden via environment variables (NEUTRON_*).

### Job Cleanup (TTL)

Finished K8s Jobs and their Pods are reclaimed by Kubernetes itself: every pipeline Job is created with `TTLSecondsAfterFinished` set from `kubernetes.job-ttl-minutes` (`NEUTRON_JOB_TTL_MINUTES`). Without it completed Jobs accumulate forever — nothing in Neutron ever deletes them.

The config unit is **minutes** (easier to reason about); `model.KubernetesConfig.EffectiveJobTtlSeconds` converts to the seconds the K8s field requires.

| `job-ttl-minutes` | effect |
|---|---|
| unset or `0` | default **480** = 8h (`model.DefaultJobTtlMinutes`) |
| positive N | delete the Job N minutes after it reaches a terminal state |
| negative | disabled — no `TTLSecondsAfterFinished` field is set, nothing is auto-cleaned |

Configuring less than `reconcileGracePeriod` (2 min) logs a startup warning: the K8s Job could vanish before the reconciler ever reads it.

Deleting the Job cascades to its Pods via owner references. **DB rows are untouched** — history (`neutron_job` / `neutron_pod`) always lives in MySQL, and the status page serves completed jobs from there, so the UI is unaffected.

**Why the default must stay well above the reconciler's grace period:** for a job whose runner never delivered its final report (checkout conflict, image pull failure, OOM), the K8s Job is the *only* source of truth for the outcome. `healStuckCompletedJobs` derives the terminal status from it; once it is deleted, that row can never converge and stays "running" forever (a documented limitation in `cmd/api/reconcile.go`). 8h leaves ample margin over the reconciler's 30s tick + 2min grace.

**Cleaning up Jobs created before this setting existed:** the TTL applies only to Jobs created after the change. Backfill the existing ones by patching them — Kubernetes then deletes anything already past its TTL:

```bash
kubectl get jobs -o name | grep '^job\.batch/neutron-' | \
  xargs -r -n1 -I{} kubectl patch {} --type=merge -p '{"spec":{"ttlSecondsAfterFinished":28800}}'
```

Before doing that, check whether any row within `ListUncompletedJobs`' 7-day window is still uncompleted (`completed = 0`) — those are precisely the rows that would lose their last source of truth. Let the reconciler close them out first (it does so within ~1h of the K8s Job going terminal), then patch.

### Stuck Runs: automatic cap and manual kill

A run can hang: still active in Kubernetes, never reaching a terminal state (a wedged step, a build that never returns, a Pod that never pulls its image). `TTLSecondsAfterFinished` does not help — it only applies to Jobs that have **finished** — and the reconciler skips Jobs that are not terminal, so such a run keeps its Pods forever and keeps counting as a running sibling in `handleRunningSiblings`.

**Automatic backstop:** every pipeline Job is created with `ActiveDeadlineSeconds` set from `kubernetes.job-active-deadline-minutes` (`NEUTRON_JOB_ACTIVE_DEADLINE_MINUTES`), counted from the Job's start time. Kubernetes terminates the Pods and marks the Job `Failed` with the `DeadlineExceeded` reason; the reconciler then closes the row out and sends the completion notification, exactly as for any other job whose runner never delivered a final report. The deadline also releases the project/job-key concurrency slot such a run would otherwise hold forever. Scheduling and init/checkout time count toward it, so a run stuck before its first step is reclaimed too.

The config unit is **minutes** (easier to reason about); `model.KubernetesConfig.EffectiveJobActiveDeadlineSeconds` converts to the seconds the K8s field requires.

| `job-active-deadline-minutes` | effect |
|---|---|
| unset or `0` | default **1440** = 24h (`model.DefaultJobActiveDeadlineMinutes`) |
| positive N | terminate the run N minutes after it started |
| negative | disabled — no `ActiveDeadlineSeconds` field is set, nothing is ever terminated automatically |

The default is deliberately far longer than any legitimate pipeline, so it only ever fires on a genuinely wedged run. Setting it very low is safe from the reconciler's point of view (unlike the TTL, a terminated Job is *supposed* to be gone), but it will kill slow-but-healthy builds.

**Stopping a run sooner** stays an explicit, confirmed action from the status page (`Kill`, beside `Rerun`). It is shown only while the run is genuinely active — not for the "stuck, Job already gone" case, where recording a failure would assert an outcome nobody actually knows.

**Runs started before this deadline existed:** `ActiveDeadlineSeconds` is only set on Jobs created by a build that carries it. Backfill hung ones by patching them — Kubernetes then terminates anything already past its deadline (substitute the configured value for `86400`):

```bash
kubectl get jobs -o name | grep '^job\.batch/neutron-' | \
  xargs -r -n1 -I{} kubectl patch {} --type=merge -p '{"spec":{"activeDeadlineSeconds":86400}}'
```

If a cluster rejects the patch, terminate those runs individually with `Kill` on the status page instead — it records the same failed outcome and notification.

`POST /api/jobs/:jobName/kill` (`cmd/api/kill.go`):

1. Answers **409** when the row is already completed. That is both the "nothing to kill" answer and what makes a repeated click safe (no second completion notification).
2. Deletes the Kubernetes Job, cascading to its Pods. A Job that is already gone is tolerated, not an error.
3. Records a terminal `failed` status, marks the job completed, and sends the completion notification with the reason `被手动强制终止（Kill）`. The descriptive fields are carried over from the previous status — zeroing them would blank the project/source links on the status page.

**Order matters: the Job is deleted before anything is written.** The reverse order would leave a run recorded as failed whose Kubernetes Job keeps running: invisible, resource-hungry, and with nothing to self-heal it (TTL will not fire on a Job that never terminates). As written, a failed delete leaves the row untouched and the request is simply retryable; the only degraded outcome is a successful delete followed by a failed status write, which lands in the same "stuck, outcome unknown" state a TTL-cleaned never-reported job already has.

Like the rest of the API, the endpoint has no access control — `Rerun` is already exposed at the same trust level.

### Job Concurrency

Each job accepts `parallel: true` in `neutron.yaml`; omitted/false means only one unfinished run per **project + logical job key**. This applies to webhooks, `/api/trigger`, and reruns. A skipped trigger is saved as a completed DB history row whose status contains `skipped: true`; no Kubernetes Job or trigger/completion notification is created. The trigger API returns `{"status":"skipped","skipped":true,...}`; webhook responses include skipped logical job keys in `skipped` while processing other matching jobs normally.

The launch decision is guarded by a MySQL named lock keyed by project and job key, held only across checking and creating/recording a run. Candidate rows are uncompleted DB jobs for that project/key without a recency cutoff. Each candidate is checked in Kubernetes: a missing Job or a Job with a terminal `Complete`/`Failed` condition does not block; any existing nonterminal Job blocks, including Jobs with no active Pod yet. The lock, DB lookup, Kubernetes checks, and create operation share a 30-second deadline. Database, lock, or Kubernetes read errors fail the current trigger closed (trigger API requests return HTTP 503). On an ambiguous K8s create error, the prewritten DB row stays uncompleted unless Kubernetes confirms the Job is absent, so later checks do not accidentally launch a duplicate.

`parallel` comes from the effective job definition: a repository job replaces a same-key default-pipeline job wholesale; `/api/trigger` falls back to the default pipeline when the repository file lacks that key, and repository-less jobs use the whole default pipeline. Webhooks use the repository pipeline (or the whole default pipeline only when the repository has no `neutron.yaml`). Webhook-created job specs persist the `parallel` setting so reruns use the same concurrency policy as the original run. If a same-key job is still running, users must kill it before a nonparallel rerun can start.

### Notifications

Notifications are configured **per job** in the repository's `neutron.yaml`, under each job's optional `notify` block:

```yaml
jobs:
  build:
    trigger: [PUSH, MR]
    notify:
      users:  [zhangsan, lisi]                          # IM personal-message recipients (user ids)
      groups: ["https://ccwork.example.com/robot/send?key=..."]  # CCWork group robot webhook URLs
```

Two channels, sent in parallel (fire-and-forget) on pipeline trigger, rerun, and completion for each job that declares targets:
1. **IM notifications** (`internal/notify/`) — sends to individual users via enterprise IM bot API (`notify.users`). Requires the server-side `notify` config (url/corp_id/app_id); if missing, user targets are skipped with a logged warning.
2. **CCWork group webhooks** (`internal/ccwork/`) — sends to group chats via webhook URLs (`notify.groups`).

Both use structured attachment format with title (head) and body content. A job with no `notify` block sends nothing.

The config is parsed at trigger time and persisted as JSON on `neutron_job.notify`, so the completion handler (`POST /api/report/:jobName`, which only knows the job name) can read the same targets back via the `GetJobByName` lookup it already performs — see `sendJobNotifications` / `notifyJobCompleted` / `marshalNotify` / `parseNotify` in `cmd/api/`.

**Completion semantics:** the runner sends per-step reports plus exactly one job-level final report (`ReportJobFinal`, payload flag `final: true`, sent after the last step). Only the final report triggers the completion notification and `MarkJobCompleted` — per-step reports update status only. A valid final outcome is defined once, by `internal.IsValidFinalStatus`: `final:true`, `active:0`, exactly one of `succeeded:1` / `failed:1`, and neither `skipped` nor `outcome_unknown`; `validateIncomingReport` enforces it at the API boundary (rejects negative counters, malformed `final` combinations, and no-outcome finals with 400) and strips server-derived `skipped` / `outcome_unknown` from client payloads. A duplicate final report (runner retry, or a late runner final after the reconciler already derived one) still overwrites the row — so the runner's outcome and description win — but does not send a second notification or start a second pod-polling goroutine: `persistIncomingReport` first attempts the atomic `WriteFinalStatusIfNoFinal` conditional write; only the first writer of a valid final outcome notifies, and a miss falls through to an unconditional status overwrite. Only that first final writer runs the pod closeout, and `MarkJobCompleted` is only called once `closeoutReady` confirms the K8s Job is terminal by condition (`isTerminalJob`, the same criterion `findBlockingJob` uses) or confirmed `NotFound` — polling exhaustion, an empty cached pod list, or transient Pod/Job Get errors never release the concurrency placeholder while the old Job is still Active. Duplicate final reports neither notify nor close out early. `MarkJobCompleted` itself is conditional (`completed=false→true`) so repeated completions never refresh `completed_at` / stretch history Duration. If the API restarts before async closeout and the K8s Job later disappears, `reconcileOnce` idempotently closes out uncompleted rows via `closeoutMissingJob` only when K8s confirms `NotFound` and the DB already holds a valid job-level final outcome (no new notification, no guessed outcome; leftover pod phases are handled by the heal pass). Jobs whose K8s Job reaches a terminal state without a final report (checkout conflict, image pull failure, OOM kill) are closed out by a background reconciler (`cmd/api/reconcile.go`, 30s tick): it waits 2 minutes after the K8s terminal time for a late final report, then writes a terminal status derived from K8s, sends the completion notification with the K8s failure condition as reason, and marks the job completed. `GET /api/status` is read-only for terminal K8s Jobs (it still returns the live K8s-derived status): it never marks a row completed itself, so the reconciler always gets to close the row and send its notification. Jobs terminal for over an hour are closed silently (no late-notification flood). A terminal status write failure or CAS miss defers both notification and completion to the next tick (a CAS miss with an already-valid final outcome completes without re-notifying). Note: the runner image and API server should be deployed together — an old runner with a new API server degrades to reconciler-driven completion notifications.

**Reconciler heal pass:** the same 30s reconciler tick also runs a heal step (`healStuckCompletedJobs`) that repairs jobs marked `completed` in the DB whose status is not a clean valid final. Candidate selection (`NeedsHeal` / `isStuckJobStatus`) uses the same canonical criterion as the heal itself: for parseable, non-skipped, non-Unknown rows, anything failing `IsValidFinalStatus` (missing `final:true`, residual `active:1`, conflicting/out-of-range counters) is healed regardless of cached pod count or phase, so a step-level `succeeded:1` without a job-level final is never displayed as a whole-job success. Status polls and per-step reports write through `UpdateJobStatusIfNotFinal`, whose atomic predicate (`ConditionalStatusWhere`) refuses to overwrite a valid final outcome (the canonical `IsValidFinalStatus` shape, mirrored in SQL by `validFinalWhereArgs` and verified against the Go contract by a differential test) or a converged `outcome_unknown` row — so a stale `active:1` poll can neither clobber an authoritative outcome nor roll back Unknown. K8s-derived terminal outcomes written by the reconciler or `handleKill` carry `final: true` and write through `UpdateDerivedTerminalStatus`, which refuses to replace an existing valid final outcome but can recover active, dirty-active, Unknown, skipped-flagged, or malformed rows; a late runner final report still writes unconditionally as the authoritative source, and `handleReport` suppresses its duplicate notification. The reconciler also converges cached pod phases right after closing a row out (`convergeCompletedPods`), and `handleKill` now uses the same conditional derived write (409 if a final outcome landed mid-kill), `UpdatePodStatusIfNotTerminal`, and clears server-derived flags. Terminal detection uses the condition-based `jobTerminalTime` (CompletionTime / JobFailed condition), so Jobs terminated via `ActiveDeadlineSeconds` are recognized. The heal re-derives the terminal outcome from the K8s Job (the source of truth); a status write error skips pod convergence for that tick (row stays selected for retry), and a CAS miss re-reads the row and converges pods toward the persisted outcome instead of the stale snapshot. It is idempotent, sends no notification (the final report or reconciler closeout already did), and does not `MarkJobCompleted`. Transient K8s API errors and non-terminal Jobs are retried on later ticks; only when K8s confirms `NotFound` and the DB has no job-level final outcome (`IsFinalOutcome`, shared by `resolveHealOutcome` and `outcomeUnknownStatus` so malformed finals cannot be rejected by both paths) does the heal converge the row to `outcome_unknown: true` (clears `active`/`succeeded`/`failed` so a residual step success is not promoted or found by status searches, sets cached non-terminal pod phases to `Unknown`, retrying failed pod-phase writes on later ticks); when the DB has a job-level final outcome but the row is dirty (e.g. `active:1` alongside `succeeded:1`) and the K8s Job is gone, `normalizedTerminalStatus` rewrites it into a clean final status first. The `unknown` search keyword maps to `outcome_unknown: true`. Pod updates are conditional (`UpdatePodStatusIfNotTerminal`) and phase convergence is target-aware (`IsConvergedPodPhase(phase, target)`), so a cached `Unknown` phase is still overwritten when a real terminal outcome is available, while a terminal phase written by a late report is never clobbered by a stale snapshot. The true outcome remains unrecoverable when the K8s Job is gone, bounded by the 7-day recency window.

### Job Naming

The K8s Job name is `neutron-<project>-<job>-<timestamp>-<suffix>` (`internal/launcher/launcher.go`, `buildJobName`), where:

| segment | source | notes |
|---|---|---|
| `<project>` | repo name extracted from the repo URL (`parser.ExtractRepoName`) | letters/digits only, lowercased, ≤20 chars; **omitted** when nothing usable can be extracted |
| `<job>` | pipeline job key from `neutron.yaml` | lowercased, ≤20 chars; dashes are preserved |
| `<timestamp>` | `YYMMDDHHMMSS` | second granularity; the 3 chars saved versus `YYYYMMDD-HHMMSS` go to the segments above |
| `<suffix>` | 4-char lowercase hex | random |

Projects sharing a default pipeline launch identically named jobs, so without `<project>` their pods are indistinguishable in `kubectl get pods`. The random suffix guarantees that two triggers of the same job within the same second no longer collide (previously the timestamp alone produced `AlreadyExists` on the second trigger).

Both added segments sit *before* / *after* carefully chosen positions: `<timestamp>-<suffix>` must stay at the very end, because consumers locate it from the tail:

- DB recency filters extract the timestamp via `jobTimestampExpr()` (`internal/repo.go`), which counts characters **from the end** and branches on the tail shape. Three layouts have shipped — with the compact timestamp, with the old `YYYYMMDD-HHMMSS` timestamp, and without a random suffix — and all three are normalized back to `YYYYMMDD-HHMMSS` so they compare correctly against `cutoffDays()`. Adding segments at the front is therefore safe and existing rows keep aging out.
- The SPA parses the trailing timestamp for log-expiry/duration via `parseNameTimestamp`, which accepts both timestamp layouts.
- The SPA no longer reverse-engineers the logical key from the name: `getJobLogicalName`/`projectSlug` were deleted once `neutron_job.job_name` existed, because the project and job segments are both `[a-z0-9]` and either can be truncated — the parse could not tell `deploy-to-production-cluster` from its 20-char truncation. The project page lists the generated K8s name as-is and reads the logical key from that column (surfaced in the tooltip).

The whole name is capped at **63 chars** (`jobNameMaxLength`), the K8s label value limit, so the `job-name` label derived from it stays complete. Fixed parts (`neutron` + 4 separators + 12-char timestamp + suffix) take 27 of them, leaving 36 for project+job — each segment is capped at 20, and when they do not both fit the project is trimmed and the job key stays whole.

Because the timestamp omits the century, every reader of the name prefixes `20` when reconstructing a date (`jobTimestampExpr`, `parseNameTimestamp`). That assumption breaks in 2100.

The runner is told its full name via the `FULL_JOB_NAME` env var and reports to `/api/report/<FULL_JOB_NAME>`; the logical `JOB_NAME` (from `neutron.yaml`) is only used to select steps, never to key DB/K8s lookups.

### Job Listings (pagination & filtering)

`GET /api/projects/:id/jobs` and `GET /api/jobs/recent` are paginated (`page_size` ≤ `MaxPageSize`=100, default `DefaultPageSize`=20; `page` ≤ `MaxPage`=1000 — beyond that the OFFSET only buys scanning and `(page-1)*pageSize` overflows; the cap still matters now that `all=1` can ask for an unbounded history) and return `total` alongside the rows. Both used to return **every** row in the 7-day window — including the `status`/`notify`/`spec` text blobs — plus an extra query per row to preload pods, which is the expensive part at a few thousand rows.

Consequences worth remembering:

- **Filtering moved server-side.** The project page's job-name dropdown is built from `GET /api/projects/:id/job-names` (`SELECT DISTINCT job_name`, served by the `idx_job_project_name` index and deliberately unbounded) instead of from the loaded rows, and `job_name` is an exact-match query param. Since the dropdown covers the full history while the list defaults to 7 days, the page carries a `Show all history` toggle that re-requests with `all=1`; without it a job idle for longer than the window would be selectable but always render an empty list.
- **The recent page's search box is server-side too** (`q`). Status words (`running`/`success`/`failed`/…) map onto the flags inside the status JSON; anything else matches the generated name, the job key, the status payload (which carries `repo_url`/`trigger_type`/`webhook_type`), or the owning project's `repo_url`.
- `job_name` is empty on rows created before the column existed; such rows do not appear in the dropdown. The live DB has been backfilled once (parse the K8s name: drop the `neutron-<project>-` prefix and the trailing `-<timestamp>[-<suffix>]`), but rows whose project segment had been trimmed by the length budget could only be recovered approximately. Display does not depend on the column either way — the list renders `name`.

### Trigger Details (ref / env)

The status page shows the run's trigger context — which ref it ran against and which env vars were injected — from `neutron_job.params` (JSON-encoded `model.JobParams`, written at trigger time by both paths):

- **webhook**: ref = `code_ref` (branch/tag name, falling back to the commit SHA for MRs), env = the webhook URL's query params
- **`/api/trigger`**: ref = the `ref` field, env = the `env` object — neither was persisted before, which is why this column exists

`params` is deliberately **not** `JobSpec`: a spec is what makes a job rerunnable, and API-triggered jobs must stay non-rerunnable. The status endpoint exposes it as `params` (plus `jobKey`, the logical job key); both are absent for rows created before this change. Rerun-created rows also carry `params.rerun_from` (the parent job's generated name), shown as a link in the status page's Trigger details.

Values are rendered verbatim — the status page has no access control, so anything passed through `env` is visible to everyone who can open it.

### Webhook URL Parameters

Custom parameters can be passed to pipeline pods by appending query parameters to the webhook URL:

```
POST https://neutron.example.com/webhook/abc-123?DEPLOY_ENV=prod&IMAGE_TAG=v1.2.3
```

All query parameters are injected as environment variables into the K8s Job's main container. Step commands can reference them directly via `$DEPLOY_ENV`, `$IMAGE_TAG`, etc.

### Trigger API

Programmatic pipeline trigger without webhook. Bypasses job trigger type validation.

```
POST /api/trigger
Content-Type: application/json

{
  "repo_url": "git@gitlab.example.com:group/project.git",
  "job_name": "deploy",
  "ref": "v1.2.3",
  "env": {
    "DEPLOY_ENV": "prod",
    "IMAGE_TAG": "v1.2.3"
  }
}
```

- `repo_url` — must match a registered project's repo URL exactly
- `job_name` — the job to execute (from `neutron.yaml`)
- `ref` — git ref to checkout (tag, branch, or commit SHA)
- `env` — optional key-value pairs injected as environment variables

Works for both GitLab and Codeup platforms. The repo URL is converted to a platform-specific API path to fetch `neutron.yaml` at the given ref.

### Manual Trigger Toolbar (UI)

The project page (`#/project/:id`) carries a manual-trigger toolbar to the **right of the "Pipeline history" title**, so a run can be started from the browser instead of a webhook or a hand-rolled `/api/trigger` call. The repo URL is taken from the registered project; the toolbar only collects the remaining three inputs:

| Field | Source |
|-------|--------|
| Ref (branches ⇄ tags) | `GET /api/projects/:id/{branches,tags}` — proxied from the codebase gateway |
| Job name | `GET /api/projects/:id/job-names` (the same option set as the "All jobs" filter), still typeable for a job with no run history yet |
| DEP_BRANCH | `GET /api/dependency/branches` + `/api/dependency/default` |

The ref label is the toggle: it shows the branch list by default and switches to tags on click. Submitting POSTs `{repo_url, job_name, ref, env:{DEP_BRANCH}}` to the existing `/api/trigger`; `DEP_BRANCH` is omitted when the dropdown is empty.

Both upstream services are optional (`gateway.url` / `dependency.url`, or `NEUTRON_GITREPO_GATEWAY_URL` / `NEUTRON_DEPENDENCY_URL`). The API server proxies them — the browser cannot reach them (different origin, internal network), so the SPA never calls the gateway directly. Handlers live in `cmd/api/gateway.go`; the gateway payload is decoded tolerantly (`parseRefItems` accepts a bare array and the `data`/`branches`/`tags` envelopes, with `name`/`branch`/`tag` spellings) because it fronts two platforms. An unconfigured or unreachable service degrades to an "Unavailable" dropdown instead of failing the page, and the project's ref lists are resolved server-side from the project id so the endpoint cannot be pointed at arbitrary repositories.

### Shell Snippets

Snippets are reusable shell scripts stored in MySQL and exposed as `curl | bash` endpoints. Pipelines can reference a snippet by URL instead of duplicating shell code — the raw endpoint (`/s/:name`) returns the script with query parameters prepended as shell variable assignments.

**Database table** `neutron_snippet` (GORM auto-migrated):
- `id` (auto-increment PK), `name` (unique URL slug, `^[a-z0-9][a-z0-9-]*$`), `title` (display name), `content` (shell script body), `description` (free-text), `params` (comma-separated parameter names), `created_at`, `updated_at`

**API endpoints** (registered in `cmd/api/main.go`):
| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/api/snippets` | List all snippets (ordered by name) |
| `POST` | `/api/snippets` | Create a snippet |
| `GET` | `/api/snippets/:name` | Get a single snippet |
| `PATCH` | `/api/snippets/:name` | Update snippet fields (title, content, description, params; name is immutable) |
| `DELETE` | `/api/snippets/:name` | Delete a snippet |
| `GET` | `/s/:name` | Raw endpoint — returns the script content with query params prepended as shell variables. Intended for `curl -s "URL?PARAM=val" \| bash` |

**SPA frontend** (hash route `#/snippets`):
- List page with search/filter, name/title/description table, "View" button per snippet
- "New Snippet" modal — all fields editable, uses `POST /api/snippets`
- View modal — read-only display of snippet metadata, content, parameters, and `curl | bash` usage with copy button. Has an "Edit" button that opens the edit modal.
- Edit modal — pre-fills all fields except name (disabled). Uses `PATCH /api/snippets/:name`. On save, shows a confirmation alert: "Changes will impact all pipelines using this snippet. Continue?"
- Delete with `confirm()` dialog

**Repository methods** (`internal/repo.go` `Snippet` struct + CRUD): `ListSnippets`, `GetSnippetByName`, `CreateSnippet`, `UpdateSnippet` (partial map with `updated_at`), `DeleteSnippet`.

### Default Pipeline Fallback

A single **global** default `neutron.yaml` used when a repository has no `neutron.yaml` of its own. It applies to all registered projects and is edited in the UI.

**Trigger condition:** only when the platform file API returns **404** (file missing). Both GitLab and Codeup return 404 for a missing file, so detection is platform-agnostic. Auth/network/malformed errors are not caught — they still fail as before.

**Mechanism (two consumers of the same stored default):**
1. **API server** (webhook / trigger, same process) reads the default directly from the DB (`GetSetting`) to decide which jobs to launch and match triggers. `parser.Base.Parse()` wraps the 404 in the sentinel `parser.ErrPipelineNotFound`; `handleWebhook` / `handleTrigger` detect it with `errors.Is` and call `Server.defaultPipeline()` (`cmd/api/server.go`). If no default is configured, the request returns 400. `parseWebhook` populates the webhook-derived fields (trigger, SHA, source URL, …) *before* the pipeline fetch, so they remain valid on a 404 and the fallback pipeline can be substituted.
2. **Runner** (pod, separate process) reads `/repo/neutron.yaml`; if the cloned repo lacks it, `service.NewRunner` calls `fetchDefaultPipeline(apiUrl)` → `GET /api/default-pipeline` (reusing the existing `NEUTRON_API_URL` env, no extra config) and uses the returned content. If none is configured, it `log.Fatal`s (unchanged "no pipeline" semantics). Fallback usage is logged on both the server and runner side.

**Storage:** `neutron_setting` key/value table, key `default_pipeline` (const `internal.SettingDefaultPipeline`). Repository methods: `GetSetting(key)` (empty string when unset), `SetSetting(key, value)` (upsert via `clause.OnConflict`).

**API:** `GET /api/default-pipeline` (shared by SPA and runner), `PUT /api/default-pipeline` (validates the YAML parses to a pipeline with ≥1 job; empty content disables the fallback).

**SPA frontend** (hash route `#/default-pipeline`): a read-only YAML viewer (`renderDefaultPipeline`) — a `<textarea readonly>` prefilled from `GET`, with a note explaining that updates must go through `PUT /api/default-pipeline` (body `{"content": "..."}`). There is no Save button in the UI.

**Note:** the default is resolved at runtime and **not snapshotted** into `JobSpec`. A rerun of a fallback job therefore uses the *current* default, not the one active at trigger time (acceptable; defaults change rarely).

### Job-Level Fallback (scope & impact)

On top of the file-level fallback above, there is a **job-level** fallback: when a repository *has* its own `neutron.yaml` but that file does not define a particular job, Neutron looks the job up in the global default pipeline by name.

**Semantics:** the repository job always wins for same-named jobs — the whole job definition is overridden, there is **no field-level merge**. A default job is only consulted when the repository's `neutron.yaml` does not define that job name at all.

**Where it applies (and where it does NOT):**

- **Trigger API** (`POST /api/trigger`) — if `job_name` is missing from the repo's `neutron.yaml`, `handleTrigger` (`cmd/api/server.go`) loads the default pipeline and resolves the job from it.
- **Runner** (pod side) — `service.NewRunner` reads `/repo/neutron.yaml`; if the job is absent there, it fetches `GET /api/default-pipeline` and resolves the job from it.
- **Webhook is unchanged** — webhooks are trigger-driven and never name a job, so they still use only the repo's own `neutron.yaml` (or the default *whole-pipeline* on 404). Default jobs do **not** run on repos that have their own `neutron.yaml` via webhooks.

**Shared resolution logic:** both paths resolve jobs through `model.ResolveJob(repo, def, name)` (`internal/model/pipeline.go`), which enforces the "repo wins" rule in one place. The default pipeline is loaded lazily and at most once per request/run; load/YAML errors are logged (not swallowed) so a broken default is distinguishable from a genuinely missing job.

**Impact to keep in mind when editing the default:** a job added to the default pipeline becomes runnable on **every** registered project that does not already define that job name (via trigger API). Editing the default therefore has a wide blast radius across projects — this is broader than the file-level fallback, which only affects projects with *no* `neutron.yaml` at all.

## Conventions

- Go 1.23.0, Go modules (no vendor)
- Module name: `neutron`
- No test suite or linting config exists yet
- `test.http` contains manual HTTP requests for JetBrains HTTP Client
