# NAS Production Operations Guide

Develop, test, and run E2E suites on your local development machine and GitHub Actions CI. Treat the NAS strictly as a production runtime — never edit tracked source code directly on the NAS.

## Day-to-Day Workflow

1. **Develop & test locally** (unit tests, Ruff, `tsc`, Vitest, local Docker integration/E2E).
2. **Push & merge PR** on GitHub after CI passes.
3. **Deploy to NAS** from anywhere (same LAN or remote over Tailscale):
   ```bash
   ssh -o IdentitiesOnly=yes nas '~/apps/JOB_SCRAPER/deploy/nas/deploy.sh'
   ```
   Or trigger the manual **Deploy to NAS** GitHub Actions workflow when on a restricted network where Tailscale is unavailable.

## Scripts Reference

| Script | Purpose | Common Usage |
| :--- | :--- | :--- |
| `deploy/nas/deploy.sh` | Safe pull, pre-deploy snapshot (keep 3), rebuild/restart, and smoke check | `./deploy/nas/deploy.sh` / `--dry-run` / `--branch main` / `--redeploy` |
| `deploy/nas/backup.sh` | Atomic compressed `pg_dump`, `pg_restore -l` integrity verification, rolling retention | `./deploy/nas/backup.sh --bucket daily --keep 3` |
| `deploy/nas/smoke.sh` | Read-only 33-check audit: container/worker health, `/app/runtime` & `/cache/huggingface` and crawler `JOBSDB_HEADED_BROWSER_USER_DATA_DIR` writeability, `401` headers (`-Server`, `nosniff`), `/health` & `/api/ai/overview` JSON, `/api/stats/overview`, Prefect pools & `/api/deployments/filter` (9/9), Alembic checkout alignment, and loopback ports (plus 5 authenticated checks when `SMOKE_BASIC_AUTH` is set) | `./deploy/nas/smoke.sh` / `--skip-port-check` |
| `deploy/nas/rollback.sh` | Detached rollback to previous good commit (optional clean DB restore with `pre-rollback` safety snapshot) | `./deploy/nas/rollback.sh` / `--restore-db <dump> --yes` |

### Preparing the NAS

Merge the keys from `deploy/nas/.env.nas.example` into the NAS-only `.env`. Set distinct production values for `POSTGRES_PASSWORD`, `MEILISEARCH_MASTER_KEY` and `APP_SECRET_KEY`. Use URL-safe database passwords and a Meilisearch key of at least 16 bytes. Keep the original application key so existing encrypted credentials stay readable. Changing a Compose variable does not rotate a password in an existing PostgreSQL data volume. Coordinate any required database credential change with the database owner before deploying. Generate the bcrypt entry for `deploy/nas/auth.caddy` using the example and keep the file private (mode 600).

Set `NAS_UID` and `NAS_GID` to the account that owns that file and `backend/runtime` (defaults 1000 and 1000). During the first non-root upgrade, verify write access to existing runtime data and the Hugging Face cache volume for that account. Preserve browser profiles and cached models; once the ONNX model is cached in `hf_cache`, you can set `HF_HUB_OFFLINE=1` to forbid Hugging Face network checks. Python and migration sources are mounted read-only. The gateway must be able to read its authentication file. Set `NAS_DEPLOY_HEALTH_WAIT_SECONDS` (default `180`) if the host needs a different post-deploy readiness window.

To enable internal SearXNG web search for Company Enrichment (works with any LLM provider including local LiteLLM), set `SEARXNG_BASE_URL=http://searxng:8080` and a random `SEARXNG_SECRET` (`openssl rand -hex 32`) in NAS `.env`. The `searxng` service binds strictly to the internal Docker network with no host port and mounts `deploy/nas/searxng/settings.yml` read-only. When `SEARXNG_BASE_URL` is configured, `deploy.sh` validates `SEARXNG_SECRET`, recreates `searxng` on `settings.yml` updates (or `--redeploy`), and `smoke.sh` verifies `searxng` health plus `format=json` search reachability from both `backend-api` and `prefect-worker-default`.

Run `docker compose -f docker-compose.yml -f docker-compose.nas.yml config --quiet` to check interpolation without printing secrets, `for f in deploy/nas/*.sh; do bash -n "$f"; done` to verify shell syntax, `caddy validate --config /etc/caddy/Caddyfile` (using the container mounts in `.github/workflows/ci.yml`), and `cd backend && .venv/bin/python -m pytest -q -m "not integration and not e2e" tests/test_nas_ops_scripts.py` for offline script contract tests. The first rollout of these scripts starts with the previous checkout's deployment code. Verify the settings and permissions before that rollout.

### Deployment and recovery

Deploy and rollback build the target commit from a temporary Git archive. The archive keeps the project directory name so Compose resolves the same image names. Allow disk space in `TMPDIR` for a clean checkout. Compose reads the existing NAS environment file directly. A build failure leaves the live source tree and running containers untouched.

- `--no-build` reloads bind-mounted Python changes. It runs migration and flow registration separately, then recreates the API and both workers. Image, gateway or Compose changes require a normal build. If a build was interrupted before verification, the next attempt must also rebuild. A successful smoke check clears the `.deploy-image-build` marker.
- A verified unchanged commit skips backups and restarts. Use `--redeploy` for configuration-only changes (which also re-runs migrations, Prefect deployment registration, and recreates the API/workers/gateway). Normal deploys also force-recreate `web-gateway` whenever `deploy/nas/Caddyfile` changes or `--redeploy` is passed, so bind-mounted Caddy configuration updates always take effect. During retries `.deploy-pending` keeps the original code and backup together. A successful smoke check publishes `LAST_GOOD_COMMIT` to `.deploy-state` and clears the pending file.
- A code-only rollback requires the target to recognize the live Alembic revision. With `--restore-db`, reserve room for a second database and the safety dump. The script restores and checks a temporary database before stopping application writers. It swaps database names in one transaction and retains the former database as `jobsdb_before_rollback_*`. The Prefect database stays separate.
- After a database swap, migrations and a full Meilisearch reindex must finish before the application resumes writes. If either fails, inspect the reported recovery database, migrations and index before restarting. Account for retained databases in the NAS disk budget and review them after verification.

### Active Task Guard

The Actions run SHA identifies the workflow version. Check the NAS checkout and the last smoke-verified commit in the preflight log to see what reached the host. These are reported even if active work blocks the remote fetch. A pending deployment or unverified image build means the checkout alone cannot tell you which code the running containers use. Older state files report the verified commit as `unrecorded` until the first successful smoke check.

Deployment and rollback share a lock. They check running, pending and cancelling Prefect flows, the crawl, enrichment, company enrichment and social capture queues, and unexpired browser slots. Waiting AI runs count toward the queue. Checks run before preparation and immediately before checkout (so active work never leaves `HEAD` drifted). A crawl waiting on manual action is reported separately. An idle periodic `poll-batch-enrichment-runs` tick when PostgreSQL reports zero active job or company enrichment runs is also ignored as non-blocking, while any blocking Prefect flow run prints its state, name, and ID. Active work or unavailable status returns exit code 2. Allow the work to finish before retrying. An explicit `--force` can override confirmed active work only. The shared runtime maintenance barrier blocks API mutations, automatic dispatch and catch-up while checkout and validation are in progress. A failed switch keeps the marker until the next guarded release or rollback succeeds. The first upgrade from a version without the barrier still requires a quiet maintenance window.

The 120-second `nas-control` deployment and scheduled automation dispatch run in the crawler pool. The control deployment can start work and always participates in the idle check. Once the maintenance marker blocks dispatch, a running or pending control tick alone can trigger up to six two-second waits. Every retry checks Prefect, all database queues, leases and the marker again. A release proceeds only after a fresh idle observation. Other work, lost visibility or a missing marker immediately halts the normal release. Registration preserves operator pauses. Verify one timer each for `nas-control` and `poll-batch-enrichment-runs`. A paused deployment should remain paused. For a rollback to the schema-compatible release that predates control, use `rollback.sh --commit <sha> --dry-run` first. The guard rejects outstanding source holds and pending schedule debt. During rollback it retires the incompatible timer while preserving operator intent. No database restore is needed for a compatible code rollback.

### Hotfix Playbook

1. **Inspect logs on NAS** (read-only): `docker compose -f docker-compose.yml -f docker-compose.nas.yml logs --tail 100 backend-api`.
2. **Roll back when needed** with `./deploy/nas/rollback.sh`. Add `--restore-db <pre-deploy-dump> --yes` only after confirming the snapshot and acceptable data loss. Retention keeps the newest dumps plus any snapshots still referenced by the verified or pending deployment and the input being restored. The safety backup goes to `~/backups/pre-rollback/`.
3. **Fix properly on your dev machine**: patch code, add a regression test, commit & push, then run `./deploy/nas/deploy.sh --branch <branch>` on NAS.

## Scheduled Backups & Anti-Sleep Hardening

- **Daily `03:30` backup cron** (keeps latest 3 dumps in `~/backups/daily/`, separate from `~/backups/pre-deploy/` and `~/backups/pre-rollback/`). Ensure `mkdir -p ~/backups && chmod 700 ~/backups` first:
  ```cron
  30 3 * * * $HOME/apps/JOB_SCRAPER/deploy/nas/backup.sh --bucket daily --keep 3 >> $HOME/backups/cron-backup.log 2>&1
  ```
- **Prevent Ubuntu Desktop auto-suspend** (one-time `sudo` command on NAS):
  ```bash
  sudo systemctl mask sleep.target suspend.target hibernate.target hybrid-sleep.target
  ```

### Headed Verification Helper on Linux NAS

Start the host helper directly on the NAS (no `CORS_ORIGINS` prefix is required for local `http://127.0.0.1:8080` / `http://localhost:8080`, configured via `MANUAL_ACTION_HELPER_EXTRA_CORS_ORIGINS`):

```bash
python3 backend/scripts/prepare_headed_crawl_worker_host.py --serve
```

- **Automatic Docker CDP bridge**: Chrome stays bound strictly to `127.0.0.1`. On Linux, the helper auto-detects `docker0` (e.g. `172.17.0.1`) and forwards Docker container traffic to live loopback Chrome CDP ports. Override via `MANUAL_ACTION_CDP_BRIDGE_BIND_HOST` (explicit RFC1918 IPv4 or `off`); invalid explicit values fail closed at startup.
- **Peer allowlist**: Controlled by `MANUAL_ACTION_CDP_BRIDGE_ALLOWED_CIDRS` (default `172.16.0.0/12`). You can tighten this in NAS `.env` to your Compose subnet (e.g. `MANUAL_ACTION_CDP_BRIDGE_ALLOWED_CIDRS=172.18.0.0/16`).
- **Preferred CDP port range & optional `ufw` rule**: Newly opened verification browsers allocate ports in `47800–47899` (`MANUAL_ACTION_CDP_PORT_RANGE_START` / `MANUAL_ACTION_CDP_PORT_RANGE_END`). If `ufw` denies incoming traffic by default on the NAS, add a one-time rule:
  ```bash
  sudo ufw allow in from 172.18.0.0/16 to 172.17.0.1 proto tcp port 47800:47899 comment "job-scraper docker cdp bridge"
  ```
  Reopen any pre-existing verification browser running on an ephemeral port via **Close Browser Windows** → **Open Verification Browser** so it binds inside `47800–47899`.
- **Writable NAS browser profile directory**: `docker-compose.nas.yml` defaults `JOBSDB_HEADED_BROWSER_USER_DATA_DIR` for `backend-api` and `prefect-worker-crawler` to `/app/runtime/manual_actions/jobsdb-browser-profile` so non-root containers write inside the bind-mounted `backend/runtime` directory shared with the host helper. If an older host profile lived under `backend/.host_browser_profiles/chromium`, migrate it to `backend/runtime/manual_actions/jobsdb-browser-profile` or re-login via **Open Verification Browser**.

## Enabling the Manual GitHub Actions "Deploy to NAS" Button

The `.github/workflows/deploy-nas.yml` workflow (`workflow_dispatch` only; supports `branch`, `force`, `skip_backup`, `no_build`, `redeploy`, and `dry_run` inputs) lets repository maintainers deploy to the NAS without local Tailscale access. Configure once:

1. **Tailscale ACL**: Define `tagOwners` for `tag:ci` and allow `tag:ci` to reach your NAS on TCP port `22`.
2. **Tailscale OAuth Client**: In Tailscale Admin Console → **Settings → OAuth clients**, create a client with **`auth_keys` (write)** scope and tag `tag:ci`.
3. **Dedicated Deploy SSH Key**: Generate an Ed25519 keypair (`ssh-keygen -t ed25519 -f nas_ci_deploy -N ""`) and append `nas_ci_deploy.pub` to `~/.ssh/authorized_keys` on the NAS.
4. **GitHub Repository Secrets** (Settings → Secrets and variables → Actions):
   - `TS_OAUTH_CLIENT_ID`: Tailscale OAuth client ID
   - `TS_OAUTH_SECRET`: Tailscale OAuth client secret
   - `NAS_SSH_PRIVATE_KEY`: Contents of `nas_ci_deploy`
   - `NAS_SSH_HOST`: NAS Tailscale IP or MagicDNS hostname
   - `NAS_SSH_USER`: NAS SSH username
   - `NAS_SSH_HOST_KEY` *(optional, recommended)*: Output of `ssh-keyscan -t ed25519 <NAS_SSH_HOST>` for pinned host-key verification
5. **Optional Repository Variable**: `NAS_APP_DIR` (defaults to `~/apps/JOB_SCRAPER`).

### Dispatch during maintenance

The NAS API and both process pools share the runtime directory. A release takes an exclusive lock there before creating a maintenance marker. A dispatch already in its admission transaction blocks that step. The marker prevents new API mutations (503) and scheduled dispatch during build, backup, migration and smoke. Normal reads remain available. The release does not edit enabled schedules, automatic AI settings, pauses or reservations. A second idle check still protects against active work, including running control ticks and live browser leases. Only the existing provider status poll may be ignored when both enrichment queues are idle.

A failed pre-switch check clears only the gate created by that attempt. A failed switch leaves dispatch gated across restarts. Re-run the normal deploy or roll back to compatible code and pass smoke before resuming. Preserve any unrecognized marker and investigate it. Revision 0017 adds empty tables with no automatic enrollment. A rollback target must recognize the database revision. Never downgrade a populated ledger or overwrite live data to get around the revision check.

The read-only measurement query accepts explicit start and end timestamps. For example, run the following from the NAS checkout with the database role used by the deployment.

```sh
docker exec -i postgres-db psql -X -U admin -d jobsdb \
  -v window_start=2026-12-19T00:00:00+08 -v window_end=2026-12-20T00:00:00+08 \
  < deploy/nas/measure.sql
```

Runs are grouped by creation, alerts by event time, and details by last recorded completion. Waiting seconds cover the portion of each pause in the window, including a pause that began earlier. Standalone script completion does not end an open manual wait. Listing and detail seconds can include operator waits and overlapping work. Do not add these numbers to derive a throughput rate. Use matched windows and distinct usable publications. Row attempts may include reprocessing and feed reuse. Missing HTTP events mean unknown request counts. Resume requests are a proxy for interventions. A successful item may reuse earlier output and cannot establish model usage or cost by itself.

The `retained_job_ai` table separates historical interactive completions when a current snapshot still identifies the publication. `exact_reuse` requires both reuse markers. `provider_marked` requires a recognized provider and a model name. Both require the job and snapshot timestamps to fall within one completed item interval. A missing or superseded snapshot, duplicate job in a run, conflicting completion or unrecognized marker is `unknown`. These categories count distinct jobs per run. Item durations include local work, provider waits and retries. Use the gateway report for measured requests, tokens and cost. Never combine these publication counts with the counters from the same runs.

On revision 0017 the last result set also groups available run counters by the last measurement update in the window. A resumed run contributes all recorded segments once. Use a window containing the full run or compare snapshots by subtraction. Each segment flushes after the worker drains and excludes time waiting for the operator. A hard process exit can lose the current segment. This telemetry has no role in recovery or quota accounting.

The `worker_cpu_us` and `subprocess_cpu_us` metrics add process CPU time across measured segments. The corresponding `worker_peak_rss_kib` and `subprocess_peak_rss_kib` metrics keep the highest resident set size in KiB, including across restarts and resumes. The `total` column in the report uses the maximum for these two metrics. A peak belongs to the lifetime of the Python process, including any earlier work in a shared process. Separate Prefect processes make per-source comparisons meaningful on NAS. These readings exclude browser children and describe a different scope from Docker memory usage. Keep both measurements.

Run `python -m scripts.benchmark_priority_sources --repeats 3` from the backend directory in a disposable container without network access. Each source runs in a separate Python process by default. Use `--source jobsdb`, `--source ctgoodjobs` or `--source jobstreet_sg` to isolate one. Mock fetches, static documents and live requests are separate counts.

For completed interactive worker segments the gateway report counts adapter requests, including retries and unsupported-parameter fallbacks. A per-100 rate uses distinct successful job IDs or completed employer items. An SDK-supplied zero token count may mean a missing report, so it is treated as unknown. An explicit raw Responses API zero is preserved. USD figures use only the [gateway's response cost header](https://docs.litellm.ai/docs/proxy/pass_through), rounded to the nearest nanodollar per request. An explicit zero denotes a gateway-reported zero. Incomplete receipts or a mismatch with durable item counts leave the corresponding total unknown. The raw per-attempt counters remain available for diagnosing partial coverage. The report never retains headers, quotes model prices, determines billing, or changes any spending controls. Confirm charges against provider billing records.

For both job and company runs, `retry_pct` is the share of observed gateway adapter calls that repeat a request. The count includes transient retries, parameter fallbacks, Responses API turns with no final text, and new model turns to repair invalid structured output. Separate these last three with `parameter_retries`, `empty_response_retries`, and `validation_retries`. A follow-up company search with new evidence starts a new initial request. The report leaves retry figures unknown when initial requests plus retries cannot be reconciled with all calls, including old worker segments. Requests suppressed before reaching the adapter do not count.

Durations ending in `_us` are cumulative microseconds. Stage timings include nested work and can overlap across workers. `active_us` measures elapsed time inside each worker segment. `ready_us` measures explicit browser readiness waits. `stage_us` covers listing transactions, and `publish_us` measures ingestion work that may run inside an outer transaction. `http_attempts` counts generic HTTP hooks, while `http_calls` counts instrumented logical fetches and `navigate_calls` counts browser navigations. None of them counts all network packets. An absent metric is unknown. Preserve this distinction when comparing a browser, a public feed and an HTTP listing.

The worker images precompile Python dependencies during the build. Both NAS workers poll the local Prefect service every four seconds. Set `NAS_WORKER_QUERY_SECONDS=10` before a guarded redeploy to restore the prior polling interval. The setting controls local queue pickup. It leaves website traffic pacing, enrichment limits and scheduling frequencies unchanged.

Compare submission overhead separately from flow execution. On the NAS, run `python3 deploy/nas/measure_queue.py 2026-12-20T11:15:30+08:00 2026-12-20T12:30:30+08:00` with matching bounds. The default covers the latest 100 started runs per deployment, including failures. Add `--max-runs 1000` for a day with a 120-second control timer. Check `at_limit` for every deployment. If true, increase the cap (up to 10,000) or shorten the window. Use a closed window so that new arrivals do not move page boundaries. The start is inclusive and the end exclusive. The local Prefect query prints aggregate seconds and counts only.

Start lag includes polling, capacity waits and interpreter startup. The largest gap between consecutive observed starts, `max_start_gap_s`, can include maintenance or an intentionally paused timer. It excludes the time between the bounds and the first or last observation. A completed Prefect flow can leave a crawl waiting for human input. Use the application report for completed work.

Both NAS workers default to two CPU threads per local ONNX inference session. The default worker has a 1.5 CPU quota and the crawl worker has a 2 CPU quota shared by all their respective processes. Set `NAS_WORKER_ONNX_THREADS` between 1 and 4 before a guarded redeploy to tune these workers. Use 4 to restore the previous ceiling. API search uses its own settings. `embedding_us` measures document vector generation within `index_us`, including lazy model loading. Compare like-sized batches because quantized results can depend on other inputs in a batch.

Incremental updates always publish fresh search documents. They can reuse vectors already stored in Meilisearch when the ordered input texts for an entire ONNX batch, the model and tokenizer files, runtime profile, document identities and float32 vectors match their recorded signatures. Dynamic quantization depends on the other texts in the same batch. One miss recomputes that batch in its original order. A full reindex always recomputes vectors. Existing documents gain signatures on their next normal sync. No reset or backfill is required.

Compare `vectors_reused`, `vectors_computed`, `vector_lookup_us` and `embedding_us` within `index_us`. An unavailable optional read falls back to local computation and backs off for one minute in that process. Set `ONNX_REUSE_INDEXED_VECTORS=false` before a guarded redeploy to turn off reuse. Older workers ignore the signature field.

The failed item count includes the unfinished queue when a run aborts. The interactive report separates failed items with and without a recorded processing attempt. Neither count measures billable model requests. A provider batch uses separate submission and reconciliation steps, so both attempt breakdowns are unavailable for those runs. The `review_required` count identifies items marked `worker_interrupted` at the time of the run. Check saved results and billing records before a manual retry.

The job and company tables report `db_run_s` through database settlement. The job rate `done_per_db_h` uses that interval, which can end before the last index batch is submitted. These column names replace `run_s` and `done_per_h` in positional exports without changing their units. The usage tables also show `worker_segments`, `worker_active_s`, `index_sum_s` and `done_per_worker_h`. Use the worker rate for comparing completed batches with matching counters. Its denominator sums measured execution segments, including in-worker index submission. Queue delays, inactive time between segments and search visibility checks remain separate. The index duration overlaps execution. Measure a full wall-clock window and verify search results independently for end-to-end throughput.

Only a completed `manual_exact_reuse` batch with all targets accounted for as reused and no conflicting model evidence can establish zero requests without provider counters. Missing usage or billing receipts stay unknown. A reused item in a regular batch alone cannot establish its request count.

### Automatic Job Enrichment

The Jobs tab starts with automatic enrichment off and a daily limit of zero. Verify Jobs profile connectivity and cost before enabling it. In **Schedule settings** choose the collection sources, a daily item limit, a batch size of 1–100 and concurrency. The saved profile can only reduce that concurrency. The NAS checks every two minutes. Existing queued work has priority. Jobs added within 24 hours normally receive 70% of available slots. The oldest backlog receives the rest. An empty group frees its slots for the other group. No company job starts here.

The Hong Kong day of admission owns the whole reservation. Stopping a batch, changing the scope and restarting containers do not refund it. A daily item limit cannot enforce a monetary budget. Use the provider's own budget controls as well. The manual launch form has separate scope and limits.

**Pause schedule** stops admission and allows a running batch to drain. **Resume schedule** respects outstanding reservations and cooldowns. After an authentication error, test the Jobs profile successfully and resume. After changing credentials or the model, confirm the profile by saving schedule settings. If the provider is unreachable, keep the schedule paused. Never use a provider timeout as evidence that a running call was free.

If an automatic worker disappears after claiming a job, `worker_interrupted` indicates that a model charge is possible. That job stays out of automatic selection even after midnight. Check the provider receipt and the stored job output before choosing a manual retry. The next confirmed worker may still process items that had never started within the existing reservation.

For a rollback to a release without automatic job support, disable the schedule, allow active work to finish and run the normal rollback preview. A pause alone keeps the policy enabled. Preserve the database and reservation ledger. The SQL report separates completed jobs by Hong Kong day, recent wait time, older completions, model usage and assigned quota.

### Manual exact reuse

When the Jobs provider is unavailable, an operator can still publish exact copies of previously generated Jobs. Run the preview inside the current NAS default worker with local ONNX indexing. It reads the database without reserving anything.

```sh
docker compose -f docker-compose.yml -f docker-compose.nas.yml exec -T prefect-worker-default \
  python -m scripts.manual_job_reuse --source jobsdb --source ctgoodjobs --limit 20
```

Repeat with `--apply` to make one manual run. Omitting `--source` considers all registered sources. The limit is 1–100 jobs. Admission rechecks the current candidates under the manual slot lock. This command only reads previously collected source data, so a paused website stays paused. No generation requests are allowed. It leaves the automatic schedule, reservations and company workflow unchanged.

The worker validates the frozen original and recipient, current skills and publication evidence. Jobs with changed or missing matches are excluded and remain available for later review. Inspect the saved run ID in the Jobs history before starting another run, especially after a dispatch timeout. The NAS control flow can resend a missing receipt and redeliver unfinished work once after a confirmed worker crash. It cannot admit a new manual batch. For a failed run, preview the remaining jobs again. Let every pending or running job finish before rolling back to a worker without this mode.
