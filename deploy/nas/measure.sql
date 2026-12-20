-- Run with psql -X -f, specifying window_start and window_end as ISO timestamps
-- with an explicit offset. No job payloads, session identifiers or endpoints.
\set ON_ERROR_STOP on
\pset format unaligned
\pset footer off
\pset null 'NA'
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '25s';
SET LOCAL lock_timeout = '1500ms';
SET LOCAL max_parallel_workers_per_gather = 0;
SET LOCAL TIME ZONE 'Asia/Hong_Kong';
SELECT :'window_start'::timestamptz AS since, :'window_end'::timestamptz AS until,
       now() AS measured_at, version_num FROM alembic_version;
-- Use event time for attempts, job creation for runs and completion for details.
-- Attempts missing in a connector's event stream are unknown, not zero.
-- Staging rows can share a publication. Count published IDs once per source.
WITH bounds AS (
    SELECT :'window_start'::timestamptz AS lo, :'window_end'::timestamptz AS hi
), first_start AS (
    -- A resume can overwrite crawl_jobs.started_at.
    SELECT crawl_job_id, min(created_at) AS first_at FROM crawl_job_events
    WHERE event_type = 'crawl.started' GROUP BY 1
), cohort AS (
    SELECT j.*, coalesce(f.first_at,j.started_at) AS first_at
    FROM crawl_jobs j LEFT JOIN first_start f ON j.id = f.crawl_job_id CROSS JOIN bounds b
    WHERE j.created_at >= b.lo AND j.created_at < b.hi
), runs AS (
    SELECT source_site, count(*) AS runs,
        count(*) FILTER (WHERE status = 'completed') AS finished,
        count(*) FILTER (WHERE status = 'failed') AS failed_runs,
        count(*) FILTER (WHERE status = 'cancelled') AS cancelled,
        count(*) FILTER (WHERE request_payload->>'crawl_phase' = 'listing') AS listing_runs,
        sum((metrics->>'pages_processed')::int) AS pages,
        round(sum(extract(epoch FROM first_at - queued_at))) AS queue_s,
        round(sum(extract(epoch FROM completed_at - first_at))
            FILTER (WHERE request_payload->>'crawl_phase' = 'listing')) AS listing_s,
        round(sum(extract(epoch FROM completed_at - first_at))
            FILTER (WHERE request_payload->>'crawl_phase' = 'detail')) AS detail_s
    FROM cohort GROUP BY 1
), transitions AS (
    -- A standalone script can finish while the logical run still awaits a
    -- person. Count its open interval even if the alert predates the window.
    SELECT j.source_site, e.event_type, e.created_at, b.lo, least(b.hi, now()) AS hi,
        CASE WHEN j.status IN ('failed','completed','cancelled') THEN j.completed_at END AS finished_at,
        lead(e.created_at) OVER (PARTITION BY e.crawl_job_id ORDER BY e.sequence_no) AS next_at
    FROM crawl_job_events e JOIN crawl_jobs j ON j.id=e.crawl_job_id CROSS JOIN bounds b
    WHERE e.event_type IN ('crawl.manual_action_required','crawl.resume_requested',
        'crawl.cancel_requested','crawl.failed','crawl.completed','crawl.cancelled')
      AND e.created_at < b.hi
), waits AS (
    SELECT source_site, round(sum(greatest(0, extract(epoch FROM
         least(next_at, finished_at, hi) - greatest(created_at, lo))))) AS waiting_s
    FROM transitions WHERE event_type='crawl.manual_action_required'
      AND least(next_at, finished_at, hi) > lo
    GROUP BY 1
), events AS (
    SELECT j.source_site, e.event_type, e.payload::jsonb AS p,
        coalesce(e.payload#>>'{manual_action,evidence,reason}', '') IN
            ('cdp_session_unavailable','cdp_browser_closed','browser_target_closed') AS lost_cdp
    FROM crawl_job_events e JOIN crawl_jobs j ON j.id = e.crawl_job_id CROSS JOIN bounds b
    WHERE e.event_type IN ('crawl.manual_action_required', 'crawl.resume_requested')
      AND e.created_at >= b.lo AND e.created_at < b.hi
), alerts AS (
    SELECT source_site,
        count(*) FILTER (WHERE event_type = 'crawl.resume_requested') AS resume_requests,
        count(*) FILTER (WHERE event_type = 'crawl.manual_action_required') AS alerts,
        count(*) FILTER (WHERE event_type = 'crawl.manual_action_required' AND
            NOT lost_cdp AND (coalesce(p#>>'{manual_action,stage}','') NOT IN
               ('browser_session','reuse_open_browser_unavailable','cdp_bridge_unavailable',
                'proxy_unavailable','browser_profile_in_use','profile_lock','headed_display_unavailable')
             OR (p#>>'{manual_action,stage}' = 'browser_session'
                 AND p#>>'{manual_action,evidence,reason}' = 'session_preflight'))
            AND (p#>>'{manual_action,classification}' IN ('waf_challenge','auth_expired','captcha','human_verification')
             OR (p#>>'{manual_action,action_type}' = 'human_verification'
                 AND p#>>'{manual_action,classification}' IS NULL
                 AND p#>>'{manual_action,stage}' IS NOT NULL))) AS challenges,
        count(*) FILTER (WHERE event_type = 'crawl.manual_action_required'
            AND (lost_cdp OR (p#>>'{manual_action,stage}' IN
                ('browser_session','reuse_open_browser_unavailable','cdp_bridge_unavailable')
            AND NOT (p#>>'{manual_action,stage}' = 'browser_session' AND
                     coalesce(p#>>'{manual_action,evidence,reason}', '') = 'session_preflight')))) AS attach_failures
    FROM events GROUP BY 1
), attempts AS (
    SELECT j.source_site, count(*) AS logged_attempts,
        count(*) FILTER (WHERE (e.payload->>'attempt')::int > 1) AS logged_retries,
        count(*) FILTER (WHERE e.payload->>'http_status' = '429') AS logged_429
    FROM crawl_job_events e JOIN crawl_jobs j ON j.id = e.crawl_job_id CROSS JOIN bounds b
    WHERE e.event_type IN ('crawl.listing_page_attempt','crawl.detail_attempt')
      AND e.created_at >= b.lo AND e.created_at < b.hi GROUP BY 1
), details AS (
    SELECT c.source_site,
        sum(c.detail_attempts) AS row_attempts,
        count(*) FILTER (WHERE c.detail_attempts > 1) AS repeated_rows,
        count(*) FILTER (WHERE c.detail_status = 'completed') AS done_rows,
        count(DISTINCT c.published_job_id) FILTER (WHERE c.detail_status = 'completed') AS published,
        count(DISTINCT j.id) FILTER (WHERE c.detail_status = 'completed'
            AND nullif(btrim(j.title),'') IS NOT NULL AND j.company_id IS NOT NULL
            AND nullif(btrim(j.description),'') IS NOT NULL AND NOT j.is_deleted) AS usable,
        count(*) FILTER (WHERE c.detail_status = 'failed') AS failed_rows,
        count(*) FILTER (WHERE c.detail_status = 'terminal_unavailable') AS unavailable
    FROM crawl_job_listings c LEFT JOIN jobs j ON j.id = c.published_job_id CROSS JOIN bounds b
    WHERE c.detail_completed_at >= b.lo AND c.detail_completed_at < b.hi GROUP BY 1
)
SELECT s.source_site, s.listing_concurrency AS lc, s.detail_concurrency AS dc,
       r.runs, r.finished, r.failed_runs, r.cancelled, r.listing_runs, r.pages,
       r.queue_s, r.listing_s, r.detail_s, t.logged_attempts, t.logged_retries, t.logged_429,
       d.done_rows, d.published, d.usable, d.failed_rows, d.unavailable,
       coalesce(a.alerts,0) AS alerts, coalesce(a.challenges,0) AS challenges,
       coalesce(a.resume_requests,0) AS resumes, coalesce(w.waiting_s,0) AS waiting_s,
       round(1000.0 * coalesce(a.resume_requests,0) / nullif(d.usable,0),2) AS resumes_per_1k,
       d.row_attempts, d.repeated_rows, coalesce(a.attach_failures,0) AS attach_failures
FROM scraper_pacing_settings s LEFT JOIN runs r USING (source_site)
LEFT JOIN details d USING (source_site) LEFT JOIN attempts t USING (source_site)
LEFT JOIN alerts a USING (source_site) LEFT JOIN waits w USING (source_site) ORDER BY s.source_site;

-- Matching run cohorts. AI timestamps are UTC without time zone. A completed
-- item may have been reused. Do not infer provider calls from attempt_count.
-- Settlement can commit before the worker's final index submission. Keep the
-- historical DB interval separate from the measured worker segments below.
SET LOCAL TIME ZONE 'UTC';
SELECT 'jobs' AS workload, r.created_at AS created_utc, r.source_type, r.status,
       r.execution_mode, r.total_items, r.completed_items, r.failed_items,
       count(DISTINCT i.job_id) FILTER (WHERE i.status = 'completed') AS unique_done,
       round(extract(epoch FROM r.started_at - r.created_at),1) AS queue_s,
       round(extract(epoch FROM r.completed_at - r.started_at),1) AS db_run_s,
       round(3600 * count(DISTINCT i.job_id) FILTER (WHERE i.status = 'completed')
           / nullif(extract(epoch FROM r.completed_at - r.started_at),0),1) AS done_per_db_h,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM i.completed_at - j.created_at))
           FILTER (WHERE i.status = 'completed'))::numeric/3600,1) AS wait_p50_h,
       round((percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM i.completed_at - j.created_at))
           FILTER (WHERE i.status = 'completed'))::numeric/3600,1) AS wait_p95_h,
       count(DISTINCT i.job_id) FILTER (WHERE i.status = 'completed'
           AND j.created_at < r.created_at - interval '24 hours') AS older_done,
       CASE WHEN r.execution_mode = 'interactive' THEN
           count(*) FILTER (WHERE i.status = 'failed' AND i.attempt_count > 0)
       END AS failed_with_attempt,
       CASE WHEN r.execution_mode = 'interactive' THEN
           count(*) FILTER (WHERE i.status = 'failed' AND i.attempt_count = 0)
       END AS failed_without_attempt,
       count(*) FILTER (WHERE i.error_code = 'worker_interrupted') AS review_required
FROM enrichment_runs r LEFT JOIN enrichment_run_items i ON i.run_id = r.id
LEFT JOIN jobs j ON i.job_id = j.id
WHERE r.created_at >= :'window_start'::timestamptz AND r.created_at < :'window_end'::timestamptz
GROUP BY r.id ORDER BY r.created_at;
SELECT 'employers' AS workload, r.created_at AS created_utc, r.status,
       r.web_search_enabled, r.total_items, r.completed_items, r.failed_items,
       count(DISTINCT i.canonical_employer_id) FILTER (WHERE i.status = 'completed') AS unique_done,
       round(extract(epoch FROM r.started_at - r.created_at),1) AS queue_s,
       round(extract(epoch FROM r.completed_at - r.started_at),1) AS db_run_s
FROM company_enrichment_runs r LEFT JOIN company_enrichment_run_items i ON i.run_id = r.id
WHERE r.created_at >= :'window_start'::timestamptz AND r.created_at < :'window_end'::timestamptz
GROUP BY r.id ORDER BY r.created_at;
SELECT count(*) AS raw_unenriched_now, min(created_at) AS oldest_utc,
       count(*) FILTER (WHERE created_at < now() - interval '24 hours') AS older_now
FROM jobs WHERE NOT is_deleted AND ai_enriched_at IS NULL;

-- The current snapshot can attribute a historical completion only if both
-- writes fall in the same, unambiguous item interval. This is a publication
-- count. It cannot recover inference latency, requests, token usage or cost.
SELECT to_regclass('job_related_jobs_snapshots') IS NOT NULL AS has_job_snapshots \gset
\if :has_job_snapshots
WITH retained_jobs AS (
  SELECT r.id AS run_id, r.created_at, r.source_type, i.job_id,
         j.created_at < r.created_at - interval '24 hours' AS older,
         extract(epoch FROM i.completed_at - i.started_at) AS item_s,
         count(*) OVER (PARTITION BY r.id, i.job_id) AS copies,
         j.ai_enriched_at BETWEEN i.started_at AND i.completed_at
         AND s.completed_at AT TIME ZONE 'UTC' BETWEEN i.started_at AND i.completed_at
         AND s.updated_at AT TIME ZONE 'UTC' BETWEEN i.started_at AND i.completed_at
         AND NOT EXISTS (
           SELECT 1 FROM enrichment_run_items other
           WHERE other.job_id=i.job_id AND other.id<>i.id AND other.status='completed'
             AND s.completed_at AT TIME ZONE 'UTC' BETWEEN other.started_at AND other.completed_at
         ) AS attributable,
         s.model_provenance->>'provider' AS provider,
         CASE WHEN jsonb_typeof(s.model_provenance::jsonb->'name')='string'
              THEN trim(s.model_provenance->>'name') END AS model
  FROM enrichment_runs r JOIN enrichment_run_items i ON i.run_id=r.id
  LEFT JOIN jobs j ON j.id=i.job_id
  LEFT JOIN job_related_jobs_snapshots s ON s.source_job_id=i.job_id
  WHERE r.created_at >= :'window_start'::timestamptz AND r.created_at < :'window_end'::timestamptz
    AND r.execution_mode='interactive' AND i.status='completed'
), labelled AS (
  SELECT run_id, created_at, source_type, job_id, older, item_s,
         CASE WHEN copies=1 AND attributable AND provider='reuse' AND model='exact-content-reuse'
              THEN 'exact_reuse'
              WHEN copies=1 AND attributable AND model NOT IN ('','exact-content-reuse')
                AND provider IN ('custom','openai','anthropic','claude','gemini','zhipu')
              THEN 'provider_marked'
              ELSE 'unknown' END AS publication
  FROM retained_jobs
)
SELECT 'retained_job_ai' AS workload, created_at AS created_utc, source_type, publication,
       count(DISTINCT job_id) AS unique_done,
       count(DISTINCT job_id) FILTER (WHERE older) AS older_done,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY item_s)
              FILTER (WHERE publication<>'unknown'))::numeric,3) AS item_p50_s,
       round((percentile_cont(0.95) WITHIN GROUP (ORDER BY item_s)
              FILTER (WHERE publication<>'unknown'))::numeric,3) AS item_p95_s
FROM labelled GROUP BY run_id, created_at, source_type, publication
ORDER BY created_at, source_type, publication;
\endif

-- One counter row per logical run, merged across finished worker sessions.
-- Parallel/nested stage times overlap. Missing instrumentation stays absent.
SELECT to_regclass('run_measurements') IS NOT NULL AS has_measurements \gset
\if :has_measurements
SELECT m.workload, coalesce(c.source_site, 'all') AS source,
       coalesce(c.request_payload->>'crawl_phase', 'all') AS phase,
       v.name, count(*) AS measured_runs,
       CASE WHEN v.name IN ('worker_peak_rss_kib','subprocess_peak_rss_kib')
            THEN max(v.amount::bigint) ELSE sum(v.amount::bigint) END AS total
FROM run_measurements m
LEFT JOIN crawl_jobs c ON m.workload='crawl' AND c.id::text=m.run_id
CROSS JOIN LATERAL json_each_text(m.counters::json) v(name, amount)
WHERE m.updated_at >= :'window_start'::timestamptz AND m.updated_at < :'window_end'::timestamptz
GROUP BY 1,2,3,4 ORDER BY 1,2,3,4;
-- Match finished worker segments to one logical interactive run. The completion
-- table is authoritative. Missing counters or incomplete token reports are NULL.
WITH counts AS (
  SELECT r.id, r.created_at, r.source_type, r.status, r.total_items, r.failed_items, r.excluded_items,
         count(DISTINCT i.job_id) FILTER (WHERE i.status='completed') AS done
  FROM enrichment_runs r LEFT JOIN enrichment_run_items i ON i.run_id=r.id
  WHERE r.created_at >= :'window_start'::timestamptz AND r.created_at < :'window_end'::timestamptz
  GROUP BY r.id
), usage AS (
  SELECT c.*, m.counters::jsonb AS stats,
         c.done=coalesce((m.counters->>'generated')::int,0)+coalesce((m.counters->>'reused')::int,0)
         AND c.failed_items=coalesce((m.counters->>'failed')::int,0)
         AND c.excluded_items=coalesce((m.counters->>'unsupported')::int,0) AS items_match
  FROM counts c JOIN run_measurements m ON m.workload='job_ai' AND c.id::text=m.run_id
  WHERE m.counters::jsonb ? 'active_us'
), attempts AS (
  SELECT *,
         -- Only the provider-disabled path establishes zero requests without
         -- receipts. Never fill in an unknown bill or missing historical tokens.
         source_type='manual_exact_reuse' AND status='completed' AND items_match
         AND done=total_items AND done>0 AND done=(stats->>'reused')::int
         AND failed_items=0 AND excluded_items=0 AND (stats->>'active_calls')::int>0
         AND NOT (stats ?| ARRAY['provider_calls','initial_requests','inference_calls','provider_blocked',
                                'inference_us','retries','validation_retries','empty_response_retries',
                                'parameter_retries','input_tokens','output_tokens','cached_tokens',
                                'input_reports','output_reports','gateway_cost_reports','gateway_cost_nanos'])
             AS verified_reuse_only,
         CASE WHEN (stats->>'initial_requests')::int + coalesce((stats->>'retries')::int,0)
                        = (stats->>'provider_calls')::int
                 THEN coalesce((stats->>'retries')::int,0) END AS model_retries
  FROM usage
)
SELECT created_at, source_type, status, done, items_match,
  (stats->>'active_calls')::int AS worker_segments,
  round((stats->>'active_us')::numeric/1000000,3) AS worker_active_s,
  round((stats->>'index_us')::numeric/1000000,3) AS index_sum_s,
  CASE WHEN items_match AND status='completed' AND (stats->>'active_calls')::int>0
                 AND done+failed_items+excluded_items=total_items
                 AND (stats->>'active_us')::numeric>0
       THEN round(3600000000.0*done/(stats->>'active_us')::numeric,1) END AS done_per_worker_h,
  coalesce((stats->>'generated')::int,0) AS generated,
  coalesce((stats->>'reused')::int,0) AS reused,
  round((stats->>'inference_us')::numeric/1000000,2) AS inference_sum_s,
  CASE WHEN verified_reuse_only THEN 0
       WHEN items_match THEN round(100*(stats->>'provider_calls')::numeric/nullif(done,0),2) END AS calls_per_100,
  round(100.0*model_retries/nullif((stats->>'provider_calls')::numeric,0),2) AS retry_pct,
  CASE WHEN verified_reuse_only THEN 0 ELSE (stats->>'provider_calls')::int END AS model_requests,
  (stats->>'input_reports')::int AS input_reports,
  (stats->>'output_reports')::int AS output_reports,
  CASE WHEN items_match AND stats->>'input_reports'=stats->>'provider_calls'
       THEN round(100*coalesce((stats->>'input_tokens')::numeric,0)/nullif(done,0),1) END AS input_tokens_per_100,
  CASE WHEN items_match AND stats->>'output_reports'=stats->>'provider_calls'
       THEN round(100*coalesce((stats->>'output_tokens')::numeric,0)/nullif(done,0),1) END AS output_tokens_per_100,
  (stats->>'gateway_cost_reports')::int AS gateway_cost_reports,
  CASE WHEN items_match AND stats->>'gateway_cost_reports'=stats->>'provider_calls'
       THEN coalesce((stats->>'gateway_cost_nanos')::numeric,0)/1000000000 END AS gateway_usd,
  CASE WHEN items_match AND stats->>'gateway_cost_reports'=stats->>'provider_calls'
       THEN round(coalesce((stats->>'gateway_cost_nanos')::numeric,0)/10000000/nullif(done,0),9) END AS gateway_usd_per_100,
       model_retries,
       CASE WHEN model_retries IS NOT NULL THEN coalesce((stats->>'validation_retries')::int,0) END AS validation_retries,
       CASE WHEN model_retries IS NOT NULL THEN coalesce((stats->>'empty_response_retries')::int,0) END AS empty_response_retries,
       CASE WHEN model_retries IS NOT NULL THEN coalesce((stats->>'parameter_retries')::int,0) END AS parameter_retries
FROM attempts ORDER BY created_at;

-- Search requests count HTTP attempts, including retries. Search timings sum
-- across concurrent employers. A follow-up search can skip generation.
WITH usage AS (
  SELECT r.created_at, r.status, r.web_search_enabled, r.completed_items, r.failed_items, r.total_items,
         m.counters::jsonb AS stats,
         r.completed_items=coalesce((m.counters->>'published')::int,0)
         AND r.failed_items=coalesce((m.counters->>'failed')::int,0) AS items_match
  FROM company_enrichment_runs r JOIN run_measurements m
       ON m.workload='company_ai' AND r.id::text=m.run_id
  WHERE r.created_at >= :'window_start'::timestamptz AND r.created_at < :'window_end'::timestamptz
    AND m.counters::jsonb ? 'active_us'
), attempts AS (
  SELECT *, CASE WHEN (stats->>'initial_requests')::int + coalesce((stats->>'retries')::int,0)
                        = (stats->>'provider_calls')::int
                 THEN coalesce((stats->>'retries')::int,0) END AS model_retries
  FROM usage
)
SELECT created_at, status, web_search_enabled, completed_items, items_match,
       (stats->>'active_calls')::int AS worker_segments,
       round((stats->>'active_us')::numeric/1000000,3) AS worker_active_s,
       round((stats->>'index_us')::numeric/1000000,3) AS index_sum_s,
       CASE WHEN items_match AND status='completed' AND (stats->>'active_calls')::int>0
                      AND completed_items+failed_items=total_items
                      AND (stats->>'active_us')::numeric>0
            THEN round(3600000000.0*completed_items/(stats->>'active_us')::numeric,1) END AS done_per_worker_h,
       coalesce((stats->>'search_calls')::int,0) AS searches,
       coalesce((stats->>'http_attempts')::int,0) AS search_requests,
       coalesce((stats->>'cache_hits')::int,0) AS cache_hits,
       coalesce((stats->>'second_search')::int,0) AS second_searches,
       coalesce((stats->>'unchanged_evidence')::int,0) AS unchanged_evidence,
       coalesce((stats->>'followup_calls')::int,0) AS second_generations,
       round((stats->>'search_us')::numeric/1000000,2) AS search_sum_s,
       round((stats->>'inference_us')::numeric/1000000,2) AS inference_sum_s,
       (stats->>'provider_calls')::int AS model_requests,
       (stats->>'input_reports')::int AS input_reports,
       (stats->>'output_reports')::int AS output_reports,
       CASE WHEN items_match AND stats->>'input_reports'=stats->>'provider_calls'
            THEN coalesce((stats->>'input_tokens')::bigint,0) END AS input_tokens,
       CASE WHEN items_match AND stats->>'output_reports'=stats->>'provider_calls'
            THEN coalesce((stats->>'output_tokens')::bigint,0) END AS output_tokens,
       (stats->>'gateway_cost_reports')::int AS gateway_cost_reports,
       CASE WHEN items_match AND stats->>'gateway_cost_reports'=stats->>'provider_calls'
            THEN coalesce((stats->>'gateway_cost_nanos')::numeric,0)/1000000000 END AS gateway_usd,
       CASE WHEN items_match AND stats->>'gateway_cost_reports'=stats->>'provider_calls'
            THEN round(coalesce((stats->>'gateway_cost_nanos')::numeric,0)/10000000/nullif(completed_items,0),9) END AS gateway_usd_per_100,
       round(100.0*model_retries/nullif((stats->>'provider_calls')::numeric,0),2) AS retry_pct,
       model_retries,
       CASE WHEN model_retries IS NOT NULL THEN coalesce((stats->>'validation_retries')::int,0) END AS validation_retries,
       CASE WHEN model_retries IS NOT NULL THEN coalesce((stats->>'empty_response_retries')::int,0) END AS empty_response_retries,
       CASE WHEN model_retries IS NOT NULL THEN coalesce((stats->>'parameter_retries')::int,0) END AS parameter_retries
FROM attempts ORDER BY created_at;

-- A reservation belongs to its Hong Kong admission day. Attribute completions
-- to the day of publication. Deduplicate generated and reused jobs together.
WITH completed AS (
  SELECT DISTINCT ON (i.job_id, ((i.completed_at AT TIME ZONE 'UTC') AT TIME ZONE 'Asia/Hong_Kong')::date)
         i.job_id, ((i.completed_at AT TIME ZONE 'UTC') AT TIME ZONE 'Asia/Hong_Kong')::date AS completed_hk,
         j.created_at >= (q.created_at AT TIME ZONE 'UTC') - interval '24 hours' AS recent,
         extract(epoch FROM i.completed_at - j.created_at) / 60 AS minutes_to_publish
  FROM job_reservations q JOIN enrichment_run_items i ON i.run_id=q.run_id
  JOIN jobs j ON j.id=i.job_id
  WHERE i.status='completed' AND i.completed_at >= :'window_start'::timestamptz
    AND i.completed_at < :'window_end'::timestamptz
  ORDER BY i.job_id, ((i.completed_at AT TIME ZONE 'UTC') AT TIME ZONE 'Asia/Hong_Kong')::date, i.completed_at, i.id
)
SELECT completed_hk, count(*) AS unique_completed,
       count(*) FILTER (WHERE recent) AS recent_completed,
       count(*) FILTER (WHERE NOT recent) AS older_completed,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY minutes_to_publish)
           FILTER (WHERE recent))::numeric,1) AS recent_wait_p50_minutes,
       round((percentile_cont(0.95) WITHIN GROUP (ORDER BY minutes_to_publish)
           FILTER (WHERE recent))::numeric,1) AS recent_wait_p95_minutes
FROM completed GROUP BY completed_hk ORDER BY completed_hk;
SELECT quota_date, sum(reserved) AS automatic_jobs_reserved, sum(recent) AS recent_reserved,
       sum(reserved - recent) AS older_reserved
FROM job_reservations WHERE created_at >= :'window_start'::timestamptz
  AND created_at < :'window_end'::timestamptz
GROUP BY quota_date ORDER BY quota_date;
\endif
ROLLBACK;
