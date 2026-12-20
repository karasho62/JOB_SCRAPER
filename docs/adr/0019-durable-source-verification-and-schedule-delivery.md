# 0019. Keep verification and missed schedule state in PostgreSQL

Accepted · 2026-12-20 · #695, #697–#700

## Context

An operator may return days after a challenge. Parking a Prefect process consumes scarce capacity on the NAS and ties progress to a worker lifetime. Several listings, detail jobs and schedules can target one Source.

## Decision

Persist one verification owner per Source, including its manual event sequence. Serialize owner creation and dispatch admission with a transaction-scoped PostgreSQL advisory lock. Link interrupted jobs to the same Source. Workers stop before further requests, drain accepted writes and leave the process. Retain the original plan, claims and checkpoints for the operator. Keep local connection failures, server waits, expired vacancies and identity errors separate.

The owner resumes under its recorded event sequence. A worker can claim a replacement only for that resume. A separately challenged profile becomes the next operator action. Only work paused solely because of a sibling can resume automatically after successful recovery. The short control flow checks original jobs before admitting a catch-up. Keep two independent schedules separate even when they target one Source.

Lock the automation while admitting a scheduled trigger and committing the plan, job, execution and delivery watermark. Coalesce pending triggers per automation. Invalidate obsolete scope ownership on disable, archive, deletion, Source change or phase change. A stale delivery retries the committed job using its original Prefect idempotency key. The application database remains authoritative under ADR-0010.

The control timer shares crawler capacity and the maintenance barrier. Keep the provider batch poll separate. Reapply operator pause state on registration. Refuse rollback across an incompatible verification boundary when pending work would lose its protection.

## Consequences

Recovery can span several short ticks. A busy crawler pool delays the next tick. This bounds simultaneous browser work without raising either worker limit. A deployment unable to verify queue, lease, timer or database state must leave dispatch closed until the state can be verified.
