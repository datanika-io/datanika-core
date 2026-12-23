# SPEC — Bring an existing dbt project, and start each downstream job from one cause

> **Status:** contract. This pull request does not implement it.
> **Owner:** Product. **Engineering is who it binds.**
> **Issue:** [core#1669](https://github.com/datanika-io/datanika-core/issues/1669). The wait section is [core#1765](https://github.com/datanika-io/datanika-core/issues/1765) part A.
> **Measured on** core `origin/dev` `05fe308e3410cd1cfa7bfba231819251ad0bf2aa` (2026-11-12). Both claims in that issue still hold on that commit. The project-document decisions are made against that tree. The wait paragraph was re-read on 2026-12-23 at `da6fac071213fa4f72acd5bf3d37e0597cf772fd`: `DEPENDENCY_RETRY_COUNTDOWN` is 60, `DEPENDENCY_MAX_RETRIES` is 5, and an unsatisfied node is stored as `{upstream_type}:{upstream_id}`. The wait decision is made against that re-read. Later the same day the outcomes in sections 1 to 4 became one ordered rule, applied on every check. Amended later the same day for four gaps in that decision: which event runs the unscheduled readiness check, that the one follow-up also passes section 7, what `waiting_until` holds during the five-minute wait, and which upstream a failure names when several end together.

---

## What that tree does

### A client cannot bring an existing dbt project

`DbtProjectService.get_project_path` returns `{projects_dir}/tenant_{org_id}/`. `ensure_project` creates `models/`, `macros/`, `tests/`, and `snapshots/`, writes `dbt_project.yml` (name `tenant_{org_id}`, those four path keys, profile of the same name) when the file is absent, and writes `macros/generate_schema_name.sql` when that file is absent. It does not create a `seeds/` directory and the project file has no seed path.

`write_model` writes one model: `models/{schema}/{name}.sql` from `sql_body`, plus a per-model `.yml` (`materialized`, `schema`, and the incremental keys `unique_key`, `strategy`, `updated_at`, `on_schema_change`). An existing `.yml` keeps its `columns`. `write_tests_config` writes column tests into that `.yml` from a transformation's `tests_config`. The accepted generic tests are `not_null`, `unique`, `accepted_values`, and `relationships`.

`write_packages_yml` writes `packages.yml`. `install_packages` runs `dbt deps`. On this commit both are called from `tests/test_services/test_dbt_project.py` and from no route. The API does not call them. `write_snapshot` writes one snapshot file from `snapshot_name`, `sql_body`, `unique_key`, `strategy` (`timestamp` or `check`), and the strategy's columns. Nothing in `datanika/` calls it. There is no macro writer and no singular-test writer.

`POST /api/v1/import` and `POST /api/v1/pipelines/yaml` require `version` 2. The sections they create are `connections`, `uploads`, `pipelines`, and `transformations` (`_IMPORT_SECTIONS`). One call may create at most 1000 objects, summed across those sections. A transformation in that document is `name` plus `sql_body`, with the materialization, schema, incremental config, and `tests_config` the transformation API already accepts. The route table has no project-archive route and no git-remote route.

### A finished extract-load does not start dbt

A `schedules` row has one `target_type`, one `target_id`, and one `cron_expression`. The scheduler's job id is `schedule_{id}`, and `_dispatch_target` starts that one target.

`check_upstream_dependencies` reads `get_upstream`. An edge with no `check_timeframe_value` is skipped. An edge with a timeframe requires a `Run` of status `SUCCESS` whose `finished_at` is inside the window. `check_deps_or_retry` calls that check on a run that has already started (upload, transformation, and pipeline tasks). Unsatisfied deps retry every 60 seconds, five times, then fail the run. The check looks backward. It does not enqueue the next node.

`get_downstream` is defined on `DependencyService` and called from `tests/test_services/test_dependency_service.py` only. `api_v1_routes.py` has no dependency route. Edges are added and removed on the DAG page (`datanika/ui/pages/dag.py`).

`NON_TERMINAL_RUN_STATUSES` is `pending`, `running`, and `cancelling`. `TERMINAL_RUN_STATUSES` is `success`, `failed`, and `cancelled`. `datanika/services/agent_docs.py` tells a caller that cancel stops further loading: a run that has not started stops before anything is read or written, rows already written stay, a model already running finishes, and later loads do not start.

---

## Decision — what bringing a project includes

Bringing a project is one version-2 import document, JSON on `POST /api/v1/import` or YAML on `POST /api/v1/pipelines/yaml`. The document keeps the four sections above and adds the four sections in this decision. Models are the existing `transformations` section. There is no second models key.

The files land in the org's existing `tenant_{org_id}/`. The call is atomic with the import that exists today: a refusal creates nothing, and a failure leaves the project files the org already had.

### Included

| Piece | Document | Where it is written | Record shape |
|---|---|---|---|
| Models | existing `transformations` | `write_model`, column tests via `write_tests_config` | `name`, `sql_body`, and the materialization, `schema_name`, `incremental_config`, `tests_config`, description, tags, and destination the transformation API already takes. Column tests stay `tests_config`. The four generic tests stay the accepted set. |
| Macros | new `macros` | a writer Engineering adds, one file `macros/{name}.sql` | `name`, `sql_body`. Identifier rules match `write_model`. |
| Packages | new `packages` | `write_packages_yml`, then `install_packages` | Hub `package` and `version` only. The same shape `tests/test_services/test_dbt_project.py` writes for `dbt-labs/dbt_utils`. |
| Snapshots | new `snapshots` | `write_snapshot` | `snapshot_name`, `sql_body`, `unique_key`, `strategy` (`timestamp` or `check`), `updated_at` for `timestamp`, `check_cols` for `check`, `target_schema`. |
| Singular tests | new `tests` | a writer Engineering adds, one file `tests/{name}.sql` | `name`, `sql_body`. |

`macros`, `packages`, `snapshots`, and `tests` count toward the same 1000-object cap as the four existing sections.

A key that sends `macros`, `packages`, `snapshots`, or `tests` needs `transformations:write`. The refusal is the existing `insufficient_scope` response, and nothing is created.

Packages are a full set. When the key is present, `packages.yml` is replaced and `dbt deps` runs. When the key is absent, `packages.yml` stays as it is. An empty list writes an empty package list and runs `dbt deps`.

A snapshot is not a transformation and not a schedule target. A transformation whose materialization is `snapshot` stays that transformation. A singular test is not a column test and not a schedule target.

### Refused

The whole call returns 400 and creates nothing when the document contains any of these:

- `project_archive`, `git_remote`, `git_url`, or `files`. Those keys are a refusal. They are not ignored unknown keys.
- `seeds`. `ensure_project` has no seeds directory. A CSV is an upload.
- A package entry that is anything other than Hub `package` plus `version`. A `git` or `revision` entry is a refusal on this boundary. The service method can persist that dict in its own tests; the import does not send it.
- A model, macro, or singular test whose name ends in `.py`, and a declared Python body.
- A macro named `generate_schema_name`.
- A name or schema that resolves outside `tenant_{org_id}/`, or outside the directory that writer owns. The identifier check `write_model` and `write_snapshot` already apply is the floor.

The client does not send `dbt_project.yml`, `profiles.yml`, or `macros/generate_schema_name.sql`. The project name stays `tenant_{org_id}`. Profiles stay the ones `generate_profiles_yml` writes from the destination connection. `dbt_packages/`, `target/`, `logs/`, analyses, exposures, and selectors are not part of this document.

This document does not create dependency edges, and it does not parse `ref()`. Edges remain the ones the DAG page writes. This spec adds no dependency route.

---

## Decision — one starter, so the model runs once

A run that reaches `SUCCESS` considers each **direct** downstream from `get_downstream`. A self-edge starts nothing. A later hop starts when that downstream itself succeeds.

**A node with an active schedule starts only from that schedule.** Upstream success enqueues nothing for it and arms no follow-up. The cron remains the start. `check_upstream_dependencies` still gates that cron run. How long that gate waits, and when an edge with no timeframe holds the run, is the wait section below. The same edge does count as a downstream when the node has no active schedule.

An active schedule is a `schedules` row for that org, `target_type`, and `target_id` with `is_active` true and `deleted_at` null. One such row is enough. Two active schedules on one node already fire twice; this spec leaves that pair alone, and upstream success still enqueues nothing.

A cron run that exhausts the wait below fails. The model does not start early. The next cron fire is the next attempt. Upstream success is not a substitute attempt.

**A node with no active schedule starts when the section 7 readiness check passes.** The check runs when a direct upstream run reaches a terminal status: `success`, `failed`, or `cancelled`. A direct upstream that is still `pending`, `running`, or `cancelling` does not run the check. All three terminal statuses run the same check. The node starts when every windowed direct upstream is satisfied and no direct upstream is in progress. The wait section says when several upstreams count as ready.

- Two successes that land together start one run. The node has at most one run in `NON_TERMINAL_RUN_STATUSES`.
- A success that lands while that run is non-terminal does not start a second concurrent run.
- When the in-progress run reaches a terminal status, at most one follow-up is considered. It is considered when a direct upstream succeeded after that run started and that success was not the cause of the in-progress run. Several of those successes collapse into that one candidate. The candidate starts only when it also passes the section 7 check. An upstream success during the flight does not start it on its own. When the check does not pass, no follow-up run is created and no notification is sent for a run that was not created. The next terminal status of a direct upstream runs the check again.
- If an active schedule exists when the in-progress run ends, the follow-up does not start. The schedule is the only starter from then on.

Example of the follow-up gate. `daily` is in flight from 02:18. `orders` succeeds again at 02:25. That success is the candidate, and `daily` stays the only run in flight. `daily` reaches `success` at 02:30 while `customers` is `running`. The follow-up stays uncreated at 02:30, because section 7 does not pass. `customers` succeeds at 02:40, the check passes section 7, and the one follow-up starts at 02:40. If `customers` is idle at 02:30 and both windowed edges are satisfied, the follow-up starts at 02:30.

The wait is the next section. Every check applies one ordered rule. Work starts only when that rule reaches its last line. A check that reaches an earlier failure line fails the run.

A run that is already working is left to finish by an upstream success. Cancel stops further loading, as `agent_docs.py` says: a run whose work has not started stops before anything is read or written, rows already written stay, and a model already running finishes. Upstream success does not cancel that run, restart it, or replace it.

A manual success, an API success, and a cron success of the upstream all follow this rule. The nodes are uploads, transformations, and pipelines.

The two starters are exclusive. A scheduled model runs from its cron. An unscheduled model runs from the section 7 check, one in flight, with at most one follow-up, and that follow-up starts only when section 7 passes again. The same model is not started by both.

---

## Decision — how long a run waits (2026-12-23)

An existing or AI-written dbt project runs after the load. This section is the wait between a finished load and that run. It replaces the two sentences that kept the wait at 60 seconds and five retries for every case. Times in the examples are UTC. The runs list shows the deadline in the same absolute-time format it already uses for `runs.finished`. The API field `waiting_until` is UTC.

The run status stays one of `pending`, `running`, `cancelling`, `success`, `failed`, `cancelled`. Waiting is not a new status. A waiting run stays `pending`. The API adds `waiting_for` (the upstream names, or an empty list) and `waiting_until` (the deadline, or null). While `waiting_for` is empty, `waiting_until` is null.

Every check of a run that already exists looks at the direct edges and stops at the first line that applies. In progress means `pending`, `running`, or `cancelling`. An edge with no window counts as in progress the same way a windowed edge does. The check repeats every 60 seconds. That cadence is how often the row can move. It is not a count of attempts.

The latest run of an upstream is the one with the greatest `finished_at`. A null `finished_at` is earlier than every timestamp, and the higher run id breaks a tie. Line 2 reads that run only when the upstream is idle. When one upstream has several runs in progress, its `started_at` is the earliest among those runs. A null does not hide an earlier timestamp on another of those runs. If every one of them has a null `started_at`, that upstream sorts after every timestamp.

1. An upstream is in progress. Wait. `waiting_until` is 60 minutes after the check that first saw an upstream in progress. A later upstream that is also in progress does not move that deadline. At the deadline, fail with the section 2 sentence. While this line applies, `/runs` shows that 60-minute deadline.
2. An unsatisfied windowed edge whose latest run `failed` or was `cancelled`. Fail on this check with the section 3 sentence and link that run. When several edges are in this line, name and link the one whose failing or cancelled run has the earliest `finished_at`. A tie goes to the lower edge id, in creation order. This line applies on the first check, during the five-minute clock, and after a long wait. A failed or cancelled upstream is named ahead of an edge that has simply not run.
3. An unsatisfied windowed edge with no recent success. The short deadline is five minutes after this run's first unsatisfied check. The clock does not pause while line 1 applies. When line 1 stops before those five minutes are over, `waiting_until` returns to the short deadline. If the five minutes have already passed, fail on this check with the section 4 sentence. If they have not, wait, and `/runs` shows the short deadline. When several edges are in this line, name the lowest edge id. There is no run to link.
4. Every windowed edge is satisfied. The run proceeds.

The short wait is that clock. It is not a count of attempts. There is no third deadline and no control to change either number. `waiting_until` is the deadline of the line that applies. While `waiting_for` is empty, `waiting_until` is null.

Time spent waiting for a concurrency slot is not this wait. It does not move either deadline. A waiting run holds no concurrency slot. Cancel of a `pending` run still applies: the run stops before anything is read or written.

An upstream the user sees is the upload, transformation, or pipeline name. The stored `{type}:{id}` form is not a user-visible string.

`test_the_in_run_wait_stays_sixty_seconds_and_five_retries` pins the old numbers as the whole wait. The implementation replaces that test with tests of this section. It does not delete the guard.

### 1. Upstream is `pending`, `running`, or `cancelling`

Line 1. The long deadline applies, including when an older success is still inside the freshness window. A table that is mid-write is not ready. The five-minute clock keeps running underneath, and the row keeps showing the 60-minute deadline while this line applies.

Example. Upload `orders` is `running` from 02:00. Model `daily` is scheduled at 02:05 and the run is created then. The check at 02:05 is the first that sees `orders` in progress, so `waiting_until` is 03:05. At 02:06, 02:07, and 02:08 `orders` is still `running`. `daily` stays `pending`, and the row keeps showing 03:05.

### 2. How long at most

60 minutes, as defined above. When the deadline is reached and an upstream is still `pending`, `running`, or `cancelling`, this run becomes `failed`. The reason names one upstream and the deadline. The waiting sentence may list every in-progress name. The failure sentence names one. When several upstreams are still in progress, name the one with the earliest `started_at`, using the upstream timestamp defined above. A tie, including two nulls, goes to the lower edge id, in creation order. The others stay out of the sentence. The sentence still carries the deadline.

Example. Same pair. `orders` is still `running` at 03:05. `daily` becomes `failed` at 03:05. The reason names `orders` and 03:05. If `customers` has `started_at` 02:50 and `orders` has `started_at` 02:40, both still in progress at 03:05, the reason names `orders`.

Two runs of one upstream. `orders` is `running` with `started_at` 02:40 and `pending` with no `started_at`. `customers` is `running` with `started_at` 02:50. Both are still in progress at the deadline. The reason names `orders`, because 02:40 is the earliest start `orders` has. The pending run's missing timestamp does not move `orders` behind `customers`.

### 3. Latest upstream run `failed` or `cancelled`, and none in progress

Line 2. It runs on this check, including the first check and a check during the five-minute clock. The reason names one upstream and links that run, by the earliest `finished_at`, then the lower edge id.

An older `success` whose `finished_at` is still inside the window satisfies the edge when that upstream has no run in progress. A later failure does not veto it. This is the check the code does today, plus the "nothing in progress" condition from section 1. The fail-at-once rule applies only to an edge that has a window and is not satisfied. An edge with no window is section 8.

Example. The edge window is 30 minutes. `orders` last succeeded at 01:00. It fails at 02:04 as run 88, and nothing is in progress at 02:05. `daily` fails on the check at 02:05. The reason names `orders` and links run 88. The five-minute clock does not keep it waiting until 02:10.

Finish time, not creation order. `orders` run 10 finishes at 02:10 with `success`, and run 11 finishes at 02:00 with `failed`. At 02:20 the window is five minutes, so the success is outside it and the edge is unsatisfied. The latest run is run 10, because 02:10 is later than 02:00. Line 2 does not apply. Line 3 does, and the reason does not link run 11.

A failure is named ahead of an edge that has not run. `orders` fails at 02:02 as run 70. `customers` has no run in its window. Nothing is in progress at 02:03. Line 2 applies to `orders` before line 3 applies to `customers`. The reason names `orders` and links run 70.

Several at once, same window. `orders` fails at 02:02 as run 70. `customers` fails at 02:04 as run 71. Nothing is in progress at the 02:05 check. The reason names `orders` and links run 70, because 02:02 is earlier than 02:04. Run 71 is not in the sentence. If both finished at 02:02 and the `orders` edge has the lower id, the reason still names `orders` and links run 70.

The other clock, same window. `orders` succeeded at 01:50 and failed at 02:04, and nothing is in progress at 02:05. The 01:50 success is inside the window, so `daily` runs. The 02:04 failure does not veto it.

### 4. No upstream run in progress, and none recent

Line 3. "None recent" means no `success` inside the window. Two crons can fire seconds apart, before the upstream run exists. A latest run that `failed` or was `cancelled`, with the edge unsatisfied, is line 2, including when this run never saw that upstream in progress.

Example. `orders` is scheduled at 02:00:00 and `daily` at 02:00:10. At 02:00:10 no `orders` run exists. That check is the first unsatisfied check, so `waiting_until` is 02:05:10 and `/runs` shows 02:05:10. Nothing is in progress and the latest run did not fail. At 02:05:10 the five minutes have passed, so `daily` fails with the section 4 sentence naming `orders`. It links no run.

The long deadline, then back. `orders` is `pending` at 02:00:20. The check at 02:01:10 is the first that sees it in progress, so line 1 applies and `waiting_until` becomes 03:01:10. The five-minute clock stays 02:05:10. `orders` succeeds at 02:04, inside its window. The next check finds it idle and the edge satisfied, so line 4 proceeds.

Two upstreams, and the clock has already passed. `daily` is created at 02:05. `orders` is `running`, and `customers` has not run in its window. The check at 02:05 is the first unsatisfied check, so the short deadline is 02:10, and line 1 shows `waiting_until` at 03:05. `orders` succeeds at 02:12, inside its window. The check at 02:13 finds `orders` idle and satisfied. Line 1 no longer applies. The five minutes have passed, so line 3 fails on that check and names `customers`.

The same pair, when the long wait ends inside the five minutes. `orders` succeeds at 02:07, inside its window. The check at 02:08 finds `orders` idle and satisfied. `customers` is still line 3, and 02:10 has not arrived, so `waiting_until` returns to 02:10. If `customers` still has no recent success at 02:10, `daily` fails then with the section 4 sentence naming `customers`.

### 5. Status of a run ended by section 3

`failed`, with the section 3 reason. The same status is used for section 2 and section 4. There is no `skipped` status. A new status would touch the API, billing, and notifications, and it is not part of this contract.

Example. In the first section 3 clock, run 91 of `daily` has status `failed` at 02:05. It does not have a status named skipped.

### 6. Notifications for section 3

Send the model's failure notification too. A failed run already announces `run_failure` from `ExecutionService`, and this run is failed. The upload's notification has already been sent. The model's notification uses the section 3 sentence, not the upload's error text. One notification per failed model run. A run that is only waiting sends none. The same rule applies to a failure under section 2 or section 4: the model's own failure is announced, and the waiting state is not.

Example. `orders` run 88 fails at 02:04 and its failure notification is sent. `daily` run 91 fails at 02:05 and its failure notification is sent, with the sentence that names `orders` and links run 88. In the section 1 clock, `daily` is waiting from 02:05 to 02:12 and no notification is sent for that wait.

### 7. Unscheduled node with several upstreams

The readiness check runs when a direct upstream run reaches `success`, `failed`, or `cancelled`. That terminal status is the event. There is no separate timer, and there is no model run until the check starts one. The same four lines decide it. Lines 1 to 3 leave it unstarted and send no model notification. Line 4 starts it.

Do not start the node until every direct upstream that has a window is satisfied, and no direct upstream is in progress (section 8). `failed` and `cancelled` run this same check. The check starts the node when every windowed edge is satisfied and nothing is in progress, including when a failure leaves an older in-window success on every windowed edge. When the check finds a windowed edge unsatisfied, the node does not start. There is then no model run and no model notification. The upstream's own failure notification is the one the user already gets. The next terminal status of a direct upstream runs the check again.

Example. `daily` has no schedule. Edges from `orders` and `customers` each have a window. `orders` succeeds at 02:10 while `customers` is `running`. The check at 02:10 does not start `daily`. `customers` succeeds at 02:18. The check at 02:18 finds both edges satisfied and nothing in progress, so `daily` starts once, at 02:18. If both succeed at 02:10, `daily` starts once, at 02:10.

Unsatisfied failure. `customers` fails at 02:18 as run 71, its window has no older success, and nothing is in progress. The check at 02:18 starts nothing and sends no model notification. The next terminal status of `orders` or `customers` runs the check again.

Older success still in the window. `orders` succeeded at 01:50 and `customers` succeeded at 01:55, both inside their windows. `customers` fails at 02:18 as run 71, and nothing is in progress. The check at 02:18 finds both edges satisfied, so `daily` starts once, at 02:18. The failure is the event that runs the check.

### 8. Upstream edge with no window

It does not require a recent success. While that upstream is `pending`, `running`, or `cancelling`, it holds the start and it holds an in-run wait, under sections 1 and 2. When that upstream is idle, the edge does not block, even if the latest run `failed` or was `cancelled`. Section 3 does not fail the downstream for this edge.

Example. The edge from `customers` has no window. `customers` is `running` at 02:05, when `daily`'s cron creates its run. Line 1 applies. `customers` fails at 02:12 and is idle. The next check does not fail `daily` for that edge. When every windowed edge is satisfied, `daily` proceeds. If `customers` is idle at 02:05, line 1 does not apply to that edge.

### 9. What the user sees while waiting

On `/runs`, the row shows the localized waiting sentence, including the deadline of the line that applies. The API shows status `pending`, `waiting_for`, and `waiting_until`. Line 1 shows the 60-minute deadline. Line 3 shows the five-minute deadline, including when line 1 has just stopped and that deadline is still ahead. A failure shows the localized failure sentence as the run's error, which is also the notification text. The failure sentence keeps the one name chosen by the line that failed.

Example. In the line 3 clock, from 02:00:10 the row for `daily` shows the waiting sentence until 02:05:10. The API object has status `pending`, `waiting_for` `["orders"]`, and `waiting_until` at 02:05:10 UTC. When `orders` is first seen in progress at 02:01:10, `waiting_until` becomes 03:01:10 UTC. In the two-upstream clock, `orders` succeeds at 02:07 and the check at 02:08 returns `waiting_until` to 02:10 UTC, naming `customers`.

From 02:05 until `orders` finishes in the section 1 clock, `/runs` shows the waiting sentence for `orders` until 03:05 on `daily`. The API object has status `pending`, `waiting_for` `["orders"]`, and `waiting_until` at 03:05 UTC. When two upstreams are in progress, `waiting_for` lists both names and `{name}` in the waiting sentence is those names joined with a comma and a space, in edge-creation order.

### Strings

Engineering adds these keys to all nine locale files. The placeholders `{name}`, `{deadline}`, and `{run_id}` stay as written. `{name}` is one upstream name, or several joined as above. `{deadline}` is the runs-list clock, not a raw ISO string. `{run_id}` is the upstream run's id.

| Key | When |
|---|---|
| `runs.waiting_for` | The row is waiting |
| `runs.wait_upstream_still_running` | Section 2 failure |
| `runs.wait_upstream_failed` | Section 3, upstream `failed` |
| `runs.wait_upstream_cancelled` | Section 3, upstream `cancelled` |
| `runs.wait_upstream_not_in_window` | Section 4 failure |

**en**

- proposed `runs.waiting_for`: Waiting for {name} until {deadline}
- proposed `runs.wait_upstream_still_running`: {name} was still running at {deadline}, so this run did not start.
- proposed `runs.wait_upstream_failed`: {name} failed, so this run did not start. Upstream run: {run_id}.
- proposed `runs.wait_upstream_cancelled`: {name} was cancelled, so this run did not start. Upstream run: {run_id}.
- proposed `runs.wait_upstream_not_in_window`: {name} had no successful run in its time window, so this run did not start.

**ru**

- proposed `runs.waiting_for`: Ожидание «{name}» до {deadline}
- proposed `runs.wait_upstream_still_running`: К {deadline} работа «{name}» ещё не закончилась, поэтому этот запуск не начался.
- proposed `runs.wait_upstream_failed`: Работа «{name}» завершилась с ошибкой, поэтому этот запуск не начался. Запуск выше по цепочке: {run_id}.
- proposed `runs.wait_upstream_cancelled`: Работа «{name}» отменена, поэтому этот запуск не начался. Запуск выше по цепочке: {run_id}.
- proposed `runs.wait_upstream_not_in_window`: У работы «{name}» не было успешного запуска в заданном окне, поэтому этот запуск не начался.

**el**

- proposed `runs.waiting_for`: Αναμονή για {name} έως {deadline}
- proposed `runs.wait_upstream_still_running`: Η εκτέλεση {name} ήταν ακόμη σε εξέλιξη στις {deadline}, οπότε αυτή η εκτέλεση δεν ξεκίνησε.
- proposed `runs.wait_upstream_failed`: Η εκτέλεση {name} απέτυχε, οπότε αυτή η εκτέλεση δεν ξεκίνησε. Εκτέλεση ανάντη: {run_id}.
- proposed `runs.wait_upstream_cancelled`: Η εκτέλεση {name} ακυρώθηκε, οπότε αυτή η εκτέλεση δεν ξεκίνησε. Εκτέλεση ανάντη: {run_id}.
- proposed `runs.wait_upstream_not_in_window`: Η εκτέλεση {name} δεν είχε επιτυχημένη εκτέλεση στο χρονικό της παράθυρο, οπότε αυτή η εκτέλεση δεν ξεκίνησε.

**de**

- proposed `runs.waiting_for`: Warten auf {name} bis {deadline}
- proposed `runs.wait_upstream_still_running`: {name} lief um {deadline} noch, daher hat diese Ausführung nicht begonnen.
- proposed `runs.wait_upstream_failed`: {name} ist fehlgeschlagen, daher hat diese Ausführung nicht begonnen. Vorgelagerte Ausführung: {run_id}.
- proposed `runs.wait_upstream_cancelled`: {name} wurde abgebrochen, daher hat diese Ausführung nicht begonnen. Vorgelagerte Ausführung: {run_id}.
- proposed `runs.wait_upstream_not_in_window`: {name} hatte keine erfolgreiche Ausführung in ihrem Zeitfenster, daher hat diese Ausführung nicht begonnen.

**fr**

- proposed `runs.waiting_for`: En attente de {name} jusqu'à {deadline}
- proposed `runs.wait_upstream_still_running`: {name} était encore en cours à {deadline}, donc cette exécution n'a pas démarré.
- proposed `runs.wait_upstream_failed`: {name} a échoué, donc cette exécution n'a pas démarré. Exécution en amont : {run_id}.
- proposed `runs.wait_upstream_cancelled`: {name} a été annulée, donc cette exécution n'a pas démarré. Exécution en amont : {run_id}.
- proposed `runs.wait_upstream_not_in_window`: {name} n'avait pas d'exécution réussie dans sa fenêtre de temps, donc cette exécution n'a pas démarré.

**es**

- proposed `runs.waiting_for`: Esperando a {name} hasta {deadline}
- proposed `runs.wait_upstream_still_running`: {name} seguía en ejecución a las {deadline}, así que esta ejecución no empezó.
- proposed `runs.wait_upstream_failed`: {name} falló, así que esta ejecución no empezó. Ejecución anterior: {run_id}.
- proposed `runs.wait_upstream_cancelled`: {name} se canceló, así que esta ejecución no empezó. Ejecución anterior: {run_id}.
- proposed `runs.wait_upstream_not_in_window`: {name} no tuvo una ejecución correcta en su ventana de tiempo, así que esta ejecución no empezó.

**zh**

- proposed `runs.waiting_for`: 正在等待 {name}，截止 {deadline}
- proposed `runs.wait_upstream_still_running`: {name} 在 {deadline} 仍在运行，因此本次运行未开始。
- proposed `runs.wait_upstream_failed`: {name} 已失败，因此本次运行未开始。上游运行：{run_id}。
- proposed `runs.wait_upstream_cancelled`: {name} 已取消，因此本次运行未开始。上游运行：{run_id}。
- proposed `runs.wait_upstream_not_in_window`: {name} 在其时间窗口内没有成功的运行，因此本次运行未开始。

**ar**

- proposed `runs.waiting_for`: في انتظار {name} حتى {deadline}
- proposed `runs.wait_upstream_still_running`: كان {name} لا يزال قيد التشغيل عند {deadline}، لذلك لم يبدأ هذا التشغيل.
- proposed `runs.wait_upstream_failed`: فشل {name}، لذلك لم يبدأ هذا التشغيل. التشغيل السابق: {run_id}.
- proposed `runs.wait_upstream_cancelled`: أُلغي {name}، لذلك لم يبدأ هذا التشغيل. التشغيل السابق: {run_id}.
- proposed `runs.wait_upstream_not_in_window`: لم يكن لدى {name} تشغيل ناجح في نافذته الزمنية، لذلك لم يبدأ هذا التشغيل.

**sr**

- proposed `runs.waiting_for`: Чека се {name} до {deadline}
- proposed `runs.wait_upstream_still_running`: Покретање «{name}» се у {deadline} још извршавало, зато ово покретање није почело.
- proposed `runs.wait_upstream_failed`: Покретање «{name}» није успело, зато ово покретање није почело. Узводно покретање: {run_id}.
- proposed `runs.wait_upstream_cancelled`: Покретање «{name}» је отказано, зато ово покретање није почело. Узводно покретање: {run_id}.
- proposed `runs.wait_upstream_not_in_window`: Покретање «{name}» није имало успешно покретање у задатом временском прозору, зато ово покретање није почело.

---

## Out of scope

- Any implementation in this pull request. No import section, no enqueue, no test that performs either behavior.
- Homepage, `/privacy`, `/trust`, `/dpa`.
- Run-cancellation behavior. The sentences in `agent_docs.py` stay.
- Dependency routes, and creating edges by reading `ref()`.
- Collapsing two active crons on one node into one fire.
- A snapshot or a singular test as a schedule target.
- The DuckDB volume. That contract is `docs/specs/SPEC_DUCKDB_SHARED_VOLUME.md`.
- A new run-status value, and a control for the 60-minute limit or the five-minute short wait.
- The implementation of this wait. Part B and part C of core#1765 are not this section.

---

## Done, from the user's side

A client sends one version-2 document and the org's `tenant_{org_id}/` gains those transformations, macros, Hub packages, snapshots, and singular SQL tests. A document that carries an archive, a git remote, a seed, or a git package creates none of them, and the project files already on disk stay as they were.

A finished upload starts a downstream model that has no active schedule, once, and only once every windowed upstream is satisfied and none is mid-write. A direct upstream that finishes `failed` or `cancelled` runs that same check. The model starts when the check finds the windowed set ready, and it stays unstarted when a windowed edge is not. The upload does not start a downstream model that has an active schedule. That scheduled model runs from its cron. While an upstream is still running, the model waits, up to 60 minutes. A finished upstream failure ends the wait on the next check when no older success covers the window. An existing or AI-written dbt project runs after the load, under that wait.
