# Reserve automatic Job Enrichment before dispatch

Accepted 2026-12-20

## Context

The NAS can run an interactive Job Enrichment alongside scheduled collection and a manual Company Enrichment. A submission timeout cannot establish whether Prefect accepted the run. Charging at completion makes the daily limit vulnerable to a crash or a concurrent tick.

## Decision

Use the existing short NAS control flow for opt-in admissions. An absent policy disables automatic processing. Scope includes collected jobs from selected sources. The manual and social evidence queues remain available separately. Require a tested Jobs profile, freeze its fingerprint and check it again when constructing the client. A profile change requires explicit confirmation. Do not submit company work from this path.

Share the PostgreSQL advisory slot with manual Job Enrichment. Commit the job list, ordered items and one append-only reservation together before contacting Prefect. The Hong Kong date of admission owns the charge. Failures, reuse, stops and retention cleanup never create extra capacity. Count distinct completed jobs and their actual completion dates separately. This job count does not bound monetary cost.

Use a stable Prefect key for missing acknowledgements and a row lock for each claim. Only an explicitly terminal flow may be replaced. Leave uncertain work untouched. One recovery can deliver unstarted items within the original reservation. Preserve completed results and record interrupted calls separately. No automatic retry of a stopped flow. A manual pause survives process and calendar changes and allows already running work to drain.

After a temporary provider outage, retain the retry deadline until a normally charged recovery batch publishes a newly generated result. Once the deadline passes, admit at most three jobs per batch, subject to the usual scope, daily limit, batch size and manual controls. A batch of exact reuses does not prove model availability. Avoid additional health calls. A small batch with exhausted transient retries and no published generation also starts the cooldown. A newer wait or authentication block takes precedence.

## Consequences

A fully used quota can leave unused model capacity after failures. Manual work receives a window between automatic batches. Dedicated crawler workers remain available for scheduled dispatch. A failed authentication closes the automatic queue until a later successful profile test and explicit operator action. An incompatible rollback requires disabling the policy while preserving the ledger.
