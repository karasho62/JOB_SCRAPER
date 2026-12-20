import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { CollectionWorkspace } from './CollectionWorkspace';
import {
  ACTIVE_SOURCES,
  BALANCED_PACING_PRESETS,
  MANUAL_ACTION_HELPER_COMMANDS,
  MANUAL_ACTION_HELPER_URL,
  POLITE_PACING_PRESETS,
  getStatusBadgeVariant,
  hasActiveOrCancellingRuns,
  isActiveOrCancellingStatus,
  isBrowserBackedSource,
  resolvePrefectUrl,
  type ActiveSourceSite,
  type ScraperPacingSettingsListResponse,
  type CollectionTab,
  type KeywordEntry,
  type MultiSourceLaunchDispatchRequestV1,
  type MultiSourceLaunchPreviewRequestV1,
  type TaskControlBoardProjection,
} from './types';

interface MockJsonResponseOptions {
  status?: number;
  headers?: Record<string, string>;
}

function jsonResponse(
  body: unknown,
  { status = 200, headers = {} }: MockJsonResponseOptions = {},
): Response {
  return new Response(body === null ? 'null' : JSON.stringify(body), {
    status,
    headers: {
      'Content-Type': 'application/json',
      ...headers,
    },
  });
}

function csvResponse(content: string, filename: string): Response {
  return new Response(content, {
    status: 200,
    headers: {
      'Content-Type': 'text/csv; charset=utf-8',
      'Content-Disposition': `attachment; filename="${filename}"`,
    },
  });
}

function renderCollectionWorkspace(options?: {
  initialTab?: CollectionTab;
  onTabChange?: (tab: string) => void;
}) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: {
        retry: false,
        gcTime: 0,
      },
      mutations: {
        retry: false,
      },
    },
  });

  const utils = render(
    <QueryClientProvider client={queryClient}>
      <CollectionWorkspace
        initialTab={options?.initialTab}
        onTabChange={options?.onTabChange}
      />
    </QueryClientProvider>,
  );

  return { ...utils, queryClient };
}

function makeBoard(
  selectedSource: TaskControlBoardProjection['selected_source'] = 'jobsdb',
): TaskControlBoardProjection {
  return {
    selected_source: selectedSource,
    all_clear: false,
    refreshed_at: '2026-11-29T07:30:00Z',
    source_summaries: [
      {
        source_site: 'jobsdb',
        state: 'running',
        active_run_count: 1,
        attention_count: 1,
        upcoming_count: 1,
      },
      {
        source_site: 'jobstreet_sg',
        state: 'all_clear',
        active_run_count: 0,
        attention_count: 0,
        upcoming_count: 0,
      },
      {
        source_site: 'ctgoodjobs',
        state: 'all_clear',
        active_run_count: 0,
        attention_count: 0,
        upcoming_count: 0,
      },
      {
        source_site: 'offertoday',
        state: 'all_clear',
        active_run_count: 0,
        attention_count: 0,
        upcoming_count: 0,
      },
      {
        source_site: 'linkedin',
        state: 'all_clear',
        active_run_count: 0,
        attention_count: 0,
        upcoming_count: 1,
      },
    ],
    needs_attention: [
      {
        item_id: 'attn-1',
        kind: 'manual_action',
        code: 'MANUAL_CHALLENGE',
        priority: 1,
        entity_kind: 'run',
        entity_id: 'run-manual-1',
        source_site: selectedSource,
        title: 'Cloudflare challenge waiting',
        summary: 'Solve challenge in headed browser and resume.',
        primary_action: { action: 'view_task', enabled: true },
        secondary_actions: [{ action: 'cancel', enabled: true }],
      },
    ],
    active_runs: [
      {
        run: {
          crawl_job_id: 'run-active-1',
          source_site: selectedSource,
          crawl_phase: 'listing',
          crawl_mode: 'headless',
          status: 'running',
          trigger_kind: 'scheduled_automation',
          queued_at: '2026-11-29T07:00:00Z',
          started_at: '2026-11-29T07:01:00Z',
          updated_at: '2026-11-29T07:20:00Z',
          listing_workload: {
            page_depth: 10,
            pages_requested: 4,
            estimated_max_pages: 20,
            query_target_count: 2,
            run_page_cap: 12,
          },
          authority: {
            authority_kind: 'dispatch_plan',
            dispatch_plan_id: 'plan-active-1',
            dispatch_plan_fingerprint: 'fp-active-1',
            plan_state: 'consumed',
            authored_scope: {
              source_site: selectedSource,
              mode: 'all',
              classification_ids: [],
            },
            readiness: {
              status: 'ready',
              checked_at: '2026-11-29T07:00:00Z',
            },
            resolved_scope: {
              source_site: selectedSource,
              authored_scope: {
                source_site: selectedSource,
                mode: 'all',
                classification_ids: [],
              },
              classification_expansion_hash: 'hash-1',
              query_target_count: 2,
              query_targets: [],
              selected_classifications: [],
            },
          },
        },
        actions: [
          { action: 'view_task', enabled: true },
          { action: 'cancel', enabled: true },
        ],
      },
    ],
    upcoming: [
      {
        automation_id: 'auto-1',
        name: `Morning ${selectedSource} sweep`,
        source_site: selectedSource,
        crawl_phase: 'listing',
        crawl_mode: 'headless',
        lifecycle_state: 'active',
        authored_scope: {
          source_site: selectedSource,
          mode: 'all',
          classification_ids: [],
        },
        resolved_scope_summary: {
          selected_classification_count: 3,
          query_target_count: 3,
        },
        schedule: {
          cron_expression: '0 4 * * *',
          human_summary: 'Every day at 04:00',
          timezone: 'Asia/Hong_Kong',
          next_run_at: '2026-11-30T04:00:00+08:00',
        },
        created_at: '2026-11-01T00:00:00Z',
        updated_at: '2026-11-28T00:00:00Z',
        actions: [
          { action: 'run_now', enabled: true },
          { action: 'pause', enabled: true },
          { action: 'edit', enabled: true },
          { action: 'archive', enabled: true },
        ],
      },
    ],
    archived_automations: [
      {
        automation_id: 'auto-archived-1',
        name: 'Legacy Weekend Crawl',
        source_site: selectedSource,
        crawl_phase: 'detail',
        crawl_mode: 'headless',
        lifecycle_state: 'archived',
        authored_scope: {
          source_site: selectedSource,
          mode: 'all',
          classification_ids: [],
        },
        schedule: {
          cron_expression: '0 3 * * 0',
          human_summary: 'Weekly Sunday 03:00',
          timezone: 'Asia/Hong_Kong',
          next_run_at: null,
        },
        created_at: '2026-10-01T00:00:00Z',
        updated_at: '2026-11-10T00:00:00Z',
        actions: [
          { action: 'restore', enabled: true },
          { action: 'delete_review', enabled: true },
        ],
      },
    ],
  };
}

function createApiMock(overrides?: {
  proxyPolicyStatus?: number;
  initialOfferTodayKeywords?: KeywordEntry[];
  initialLinkedInKeywords?: KeywordEntry[];
  helperOnline?: boolean;
  reuseAvailable?: boolean;
  manualWorkerCount?: number;
  retryAfter?: string;
  manualLightweightPageMode?: boolean;
  initialBrowserBudget?: number;
  activeBrowserWorkers?: number;
  queuedBrowserWorkers?: number;
  unconfirmedRun?: boolean;
  planExpiry?: string;
}) {
  let browserOpened = false;
  let openedWorkerCount = 1;
  let globalBrowserBudget = overrides?.initialBrowserBudget ?? 6;
  const activeBrowserWorkers = overrides?.activeBrowserWorkers ?? 2;
  const queuedBrowserWorkers = overrides?.queuedBrowserWorkers ?? 1;
  const offerTodayEntries: KeywordEntry[] =
    overrides?.initialOfferTodayKeywords ?? [
      {
        id: 'ot-kw-1',
        classification_id: 'offertoday:it',
        classification_label: 'Information Technology',
        keyword: 'cloud engineer',
        normalized_keyword: 'cloud engineer',
        enabled: true,
        notes: 'Core HK cloud role',
        last_new_job_ids: 14,
        last_duplicate_rate: 0.2,
        last_run_at: '2026-11-28T09:00:00Z',
        updated_at: '2026-11-28T09:00:00Z',
      },
      {
        id: 'ot-kw-2',
        classification_id: 'offertoday:finance',
        classification_label: 'Banking & Finance',
        keyword: 'quant developer',
        normalized_keyword: 'quant developer',
        enabled: false,
        notes: 'Paused for now',
        last_new_job_ids: 3,
        last_duplicate_rate: 0.5,
        last_run_at: '2026-11-27T09:00:00Z',
        updated_at: '2026-11-27T09:00:00Z',
      },
    ];

  const linkedInEntries: KeywordEntry[] =
    overrides?.initialLinkedInKeywords ?? [
      {
        id: 'li-kw-1',
        classification_id: 'linkedin:it',
        classification_label: 'Information Technology',
        keyword: 'platform engineer',
        normalized_keyword: 'platform engineer',
        enabled: true,
        notes: 'LinkedIn HK/SG sweep',
        last_new_job_ids: 22,
        last_duplicate_rate: 0.15,
        last_run_at: '2026-11-28T11:00:00Z',
        updated_at: '2026-11-28T11:00:00Z',
      },
    ];

  const pacingBySource: Record<
    string,
    {
      source_site: string;
      interval_min_seconds: number;
      interval_max_seconds: number;
      burst_size: number;
      burst_pause_seconds: number;
      listing_interval_min_seconds: number;
      listing_interval_max_seconds: number;
      listing_burst_size: number;
      listing_burst_pause_seconds: number;
      listing_concurrency: number;
      detail_concurrency: number;
      lightweight_page_mode: boolean;
    }
  > = {
    jobsdb: {
      source_site: 'jobsdb',
      interval_min_seconds: 1,
      interval_max_seconds: 3,
      burst_size: 20,
      burst_pause_seconds: 30,
      listing_interval_min_seconds: 3,
      listing_interval_max_seconds: 6,
      listing_burst_size: 15,
      listing_burst_pause_seconds: 30,
      listing_concurrency: 1,
      detail_concurrency: 1,
      lightweight_page_mode: false,
    },
    jobstreet_sg: {
      source_site: 'jobstreet_sg',
      interval_min_seconds: 1.5,
      interval_max_seconds: 3.5,
      burst_size: 20,
      burst_pause_seconds: 30,
      listing_interval_min_seconds: 3,
      listing_interval_max_seconds: 6,
      listing_burst_size: 15,
      listing_burst_pause_seconds: 30,
      listing_concurrency: 1,
      detail_concurrency: 1,
      lightweight_page_mode: false,
    },
    ctgoodjobs: {
      source_site: 'ctgoodjobs',
      interval_min_seconds: 2,
      interval_max_seconds: 4,
      burst_size: 15,
      burst_pause_seconds: 40,
      listing_interval_min_seconds: 3,
      listing_interval_max_seconds: 6,
      listing_burst_size: 15,
      listing_burst_pause_seconds: 30,
      listing_concurrency: 1,
      detail_concurrency: 1,
      lightweight_page_mode: false,
    },
    offertoday: {
      source_site: 'offertoday',
      interval_min_seconds: 1,
      interval_max_seconds: 2,
      burst_size: 25,
      burst_pause_seconds: 25,
      listing_interval_min_seconds: 3,
      listing_interval_max_seconds: 6,
      listing_burst_size: 15,
      listing_burst_pause_seconds: 30,
      listing_concurrency: 1,
      detail_concurrency: 1,
      lightweight_page_mode: false,
    },
    linkedin: {
      source_site: 'linkedin',
      interval_min_seconds: 2,
      interval_max_seconds: 5,
      burst_size: 10,
      burst_pause_seconds: 60,
      listing_interval_min_seconds: 4,
      listing_interval_max_seconds: 8,
      listing_burst_size: 8,
      listing_burst_pause_seconds: 60,
      listing_concurrency: 1,
      detail_concurrency: 1,
      lightweight_page_mode: false,
    },
  };

  const proxyPolicyPayload = {
    residential_gateway_configured: true,
    sticky_ttl_minutes: 20,
    quarantine_minutes_challenge: 30,
    quarantine_minutes_network: 10,
    sources: {
      jobsdb: {
        source_site: 'jobsdb',
        mode: 'sticky_session',
        allowed_modes: ['direct', 'sticky_session'],
        configured: true,
        endpoint: 'http://gateway.example:8000',
        active_lease_count: 2,
        quarantined_lease_count: 0,
      },
      jobstreet_sg: {
        source_site: 'jobstreet_sg',
        mode: 'sticky_session',
        allowed_modes: ['direct', 'sticky_session'],
        configured: true,
        endpoint: 'http://gateway.example:8000',
        active_lease_count: 1,
        quarantined_lease_count: 0,
      },
      ctgoodjobs: {
        source_site: 'ctgoodjobs',
        mode: 'rotating_request',
        allowed_modes: ['direct', 'rotating_request'],
        configured: true,
        endpoint: 'http://gateway.example:8000',
        active_lease_count: 4,
        quarantined_lease_count: 1,
      },
      offertoday: {
        source_site: 'offertoday',
        mode: 'direct_or_static_only',
        allowed_modes: ['direct', 'direct_or_static_only'],
        configured: false,
        endpoint: null,
        active_lease_count: 0,
        quarantined_lease_count: 0,
        rotating_pool_forbidden: true,
      },
      linkedin: {
        source_site: 'linkedin',
        mode: 'rotating_request',
        allowed_modes: ['direct', 'rotating_request'],
        configured: true,
        endpoint: 'http://gateway.example:8000',
        active_lease_count: 5,
        quarantined_lease_count: 2,
      },
    },
  };

  const calls: Array<{ method: string; url: string; body?: unknown }> = [];

  const fetchMock = vi.fn(
    async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
      const url = typeof input === 'string' ? input : input.toString();
      const method = (init?.method ?? 'GET').toUpperCase();
      let parsedBody: unknown;
      if (typeof init?.body === 'string' && init.body.trim()) {
        try {
          parsedBody = JSON.parse(init.body);
        } catch {
          parsedBody = init.body;
        }
      }
      calls.push({ method, url, body: parsedBody });

      // Local Host Manual Action Helper
      if (url === `${MANUAL_ACTION_HELPER_URL}/health` && method === 'GET') {
        if (!overrides?.helperOnline) {
          throw new TypeError('Failed to fetch');
        }
        return jsonResponse({
          status: 'ok',
          total_sessions: browserOpened ? 1 : 0,
          live_sessions: browserOpened ? 1 : 0,
          stale_sessions: 0,
        });
      }

      if (
        url === `${MANUAL_ACTION_HELPER_URL}/manual-actions/open-browser` &&
        method === 'POST'
      ) {
        if (!overrides?.helperOnline) {
          throw new TypeError('Failed to fetch');
        }
        const reqBody = (parsedBody ?? {}) as { worker_count?: number };
        const requestedWorkers =
          typeof reqBody.worker_count === 'number' && reqBody.worker_count > 1
            ? reqBody.worker_count
            : 1;
        browserOpened = true;
        openedWorkerCount = requestedWorkers;
        const sessions = Array.from({ length: requestedWorkers }, (_, idx) => ({
          worker_index: idx + 1,
          browser_profile_path:
            idx === 0
              ? '/tmp/profile-jobsdb'
              : `/tmp/profile-jobsdb-w${idx + 1}`,
          debug_port: 9222 + idx,
          status: 'live',
        }));
        return jsonResponse({
          browser_channel: 'msedge',
          browser_profile_path: '/tmp/profile-jobsdb',
          blocked_url: 'https://hk.jobsdb.com/jobs',
          debug_port: 9222,
          status: 'live',
          requested_workers: requestedWorkers,
          ready_workers: requestedWorkers,
          sessions,
        });
      }

      if (
        url === `${MANUAL_ACTION_HELPER_URL}/manual-actions/reuse-status` &&
        method === 'POST'
      ) {
        if (!overrides?.helperOnline) {
          throw new TypeError('Failed to fetch');
        }
        const reqBody = (parsedBody ?? {}) as { worker_count?: number };
        const requestedWorkers =
          typeof reqBody.worker_count === 'number' && reqBody.worker_count > 1
            ? reqBody.worker_count
            : 1;
        const available = overrides?.reuseAvailable ?? browserOpened;
        return jsonResponse(
          available
            ? {
                available: true,
                browser_channel: 'msedge',
                browser_profile_path: '/tmp/profile-jobsdb',
                blocked_url: 'https://hk.jobsdb.com/jobs',
                debug_port: 9222,
                status: 'live',
                requested_workers: requestedWorkers,
                ready_workers: requestedWorkers,
                sessions: Array.from({ length: requestedWorkers }, (_, idx) => ({
                  worker_index: idx + 1,
                  browser_profile_path:
                    idx === 0
                      ? '/tmp/profile-jobsdb'
                      : `/tmp/profile-jobsdb-w${idx + 1}`,
                  debug_port: 9222 + idx,
                  status: 'live',
                })),
              }
            : {
                available: false,
                reason: 'live_browser_not_found',
                requested_workers: requestedWorkers,
                ready_workers: 0,
              },
        );
      }

      if (
        url ===
          `${MANUAL_ACTION_HELPER_URL}/manual-actions/close-profile-windows` &&
        method === 'POST'
      ) {
        if (!overrides?.helperOnline) {
          throw new TypeError('Failed to fetch');
        }
        const closed = browserOpened ? openedWorkerCount : 1;
        browserOpened = false;
        openedWorkerCount = 1;
        return jsonResponse({
          matched_processes: closed,
          closed_processes: closed,
        });
      }

      // Task Control Board
      if (url.startsWith('/api/task-control-board') && method === 'GET') {
        const parsed = new URL(url, 'http://localhost');
        const sourceSite = (parsed.searchParams.get('source_site') ??
          'jobsdb') as TaskControlBoardProjection['selected_source'];
        return jsonResponse(makeBoard(sourceSite), {
          headers: { 'X-Request-ID': 'req-board-101' },
        });
      }

      // Source classifications
      if (url.startsWith('/api/source-classifications/') && method === 'GET') {
        const source = decodeURIComponent(
          url.replace('/api/source-classifications/', '').split('?')[0],
        );
        return jsonResponse({
          source_site: source,
          classifications: [
            {
              id: `${source}:it`,
              label: 'Information Technology',
              native_id: 'it',
              active: true,
            },
            {
              id: `${source}:finance`,
              label: 'Banking & Finance',
              native_id: 'finance',
              active: true,
            },
          ],
        });
      }

      if (url === '/api/automations/auto-1' && method === 'GET') {
        return jsonResponse(makeAutomationDetail('Saved sweep'));
      }

      // Automations review / create / lifecycle / delete
      if (url === '/api/automations/reviews' && method === 'POST') {
        const req = parsedBody as { configuration: { scope: { source_site: string } } };
        return jsonResponse({
          input_fingerprint: 'review-fp-abc123',
          authored_scope: req.configuration.scope,
          resolved_scope: {
            source_site: req.configuration.scope.source_site,
            authored_scope: req.configuration.scope,
            classification_expansion_hash: 'exp-1',
            query_target_count: 2,
            query_targets: [],
            selected_classifications: [],
          },
          schedule_summary: {
            cron_expression: '0 4 * * *',
            human_summary: 'Every day at 04:00',
            timezone: 'Asia/Hong_Kong',
            next_run_at: '2026-11-30T04:00:00+08:00',
          },
          readiness: {
            status: 'ready',
            checked_at: '2026-11-29T07:30:00Z',
            blocking_errors: [],
          },
          listing_workload: {
            estimated_max_pages: 20,
            page_depth: 10,
            query_target_count: 2,
            run_page_cap: 200,
            system_run_page_cap: 5000,
            within_operator_cap: true,
            within_system_cap: true,
          },
        });
      }

      if (url === '/api/automations' && method === 'POST') {
        return jsonResponse(
          {
            created_at: '2026-11-29T07:30:00Z',
            updated_at: '2026-11-29T07:30:00Z',
            snapshot: {
              automation_id: 'auto-new-1',
              lifecycle_state: 'paused',
              configuration: (parsedBody as { configuration: unknown })
                .configuration,
            },
          },
          { status: 201 },
        );
      }

      if (/^\/api\/automations\/[^/]+\/(pause|resume|archive|restore)$/.test(url)) {
        return jsonResponse({
          created_at: '2026-11-01T00:00:00Z',
          updated_at: '2026-11-29T07:31:00Z',
          snapshot: {
            automation_id: 'auto-1',
            lifecycle_state: 'paused',
            configuration: {},
          },
        });
      }

      if (/^\/api\/automations\/[^/]+\/delete-reviews$/.test(url)) {
        return jsonResponse({
          review_token: 'del-token-999',
          expires_at: '2026-11-29T08:00:00Z',
          impact: {
            automation_id: 'auto-archived-1',
            crawl_job_count: 12,
            schedule_execution_count: 15,
            preserved_records: ['crawl_jobs', 'run_history'],
            removed_records: ['automation'],
          },
        });
      }

      if (/^\/api\/automations\/[^/]+$/.test(url) && method === 'DELETE') {
        return jsonResponse({
          automation_id: 'auto-archived-1',
          crawl_job_count: 12,
          schedule_execution_count: 15,
          preserved_records: ['crawl_jobs', 'run_history'],
          removed_records: ['automation'],
        });
      }

      // Multi-Source Launch endpoints
      if (
        url === '/api/dispatch-plans/multi-source/backlog-summary' &&
        method === 'GET'
      ) {
        return jsonResponse({
          global_browser_worker_budget: globalBrowserBudget,
          active_browser_workers: activeBrowserWorkers,
          queued_browser_workers: queuedBrowserWorkers,
          sources: [
            {
              source_site: 'jobsdb',
              label: 'JobsDB',
              pending_detail_count: 120,
              has_active_detail_conflict: false,
              active_detail_crawl_job_id: null,
              active_run_count: 0,
              default_crawl_mode: 'headless',
              supported_crawl_modes: ['headless', 'headed'],
              default_max_pages: 3,
              listing_concurrency: 2,
              detail_concurrency: 3,
              lightweight_page_mode: true,
              is_browser_backed: true,
            },
            {
              source_site: 'jobstreet_sg',
              label: 'JobStreet SG',
              pending_detail_count: 45,
              has_active_detail_conflict: true,
              active_detail_crawl_job_id: 'run-active-sg',
              active_run_count: 1,
              default_crawl_mode: 'headless',
              supported_crawl_modes: ['headless', 'headed'],
              default_max_pages: 3,
              listing_concurrency: 2,
              detail_concurrency: 3,
              lightweight_page_mode: false,
              is_browser_backed: true,
            },
            {
              source_site: 'ctgoodjobs',
              label: 'CTgoodjobs',
              pending_detail_count: 0,
              has_active_detail_conflict: false,
              active_detail_crawl_job_id: null,
              active_run_count: 0,
              default_crawl_mode: 'headed',
              supported_crawl_modes: ['headless', 'headed'],
              default_max_pages: 3,
              listing_concurrency: 2,
              detail_concurrency: 2,
              lightweight_page_mode: false,
              is_browser_backed: true,
            },
            {
              source_site: 'offertoday',
              label: 'OfferToday',
              pending_detail_count: 30,
              has_active_detail_conflict: false,
              active_detail_crawl_job_id: null,
              active_run_count: 0,
              default_crawl_mode: 'headless',
              supported_crawl_modes: ['headless', 'headed'],
              default_max_pages: 3,
              listing_concurrency: 1,
              detail_concurrency: 2,
              lightweight_page_mode: false,
              is_browser_backed: true,
            },
            {
              source_site: 'linkedin',
              label: 'LinkedIn Jobs',
              pending_detail_count: 80,
              has_active_detail_conflict: false,
              active_detail_crawl_job_id: null,
              active_run_count: 0,
              default_crawl_mode: 'headless',
              supported_crawl_modes: ['headless'],
              default_max_pages: 3,
              listing_concurrency: 2,
              detail_concurrency: 4,
              lightweight_page_mode: false,
              is_browser_backed: false,
            },
          ],
        });
      }

      if (
        url === '/api/dispatch-plans/multi-source/preview' &&
        method === 'POST'
      ) {
        const req = parsedBody as MultiSourceLaunchPreviewRequestV1;
        const rows = req.sources.map((spec) => {
          const browserBacked = spec.source_site !== 'linkedin';
          if (spec.source_site === 'jobstreet_sg') {
            return {
              source_site: spec.source_site,
              crawl_phase: 'detail',
              crawl_mode: spec.crawl_mode ?? 'headless',
              status: 'skipped_conflict',
              reason: 'Active detail run already in progress for JobStreet SG.',
              backlog_eligible_count: 45,
              selected_target_count: 0,
              detail_run_cap: spec.detail_run_cap ?? null,
              max_pages: null,
              listing_concurrency: 2,
              detail_concurrency: 3,
              lightweight_page_mode: false,
              is_browser_backed: true,
              browser_slots_requested: 0,
              plan_id: null,
              plan_fingerprint: null,
              confirmation_token: null,
              expires_at: null,
            };
          }
          if (spec.source_site === 'ctgoodjobs') {
            return {
              source_site: spec.source_site,
              crawl_phase: 'detail',
              crawl_mode: spec.crawl_mode ?? 'headed',
              status: 'skipped_empty',
              reason: 'No eligible detail targets found in backlog.',
              backlog_eligible_count: 0,
              selected_target_count: 0,
              detail_run_cap: spec.detail_run_cap ?? null,
              max_pages: null,
              listing_concurrency: 2,
              detail_concurrency: 2,
              lightweight_page_mode: false,
              is_browser_backed: true,
              browser_slots_requested: 0,
              plan_id: null,
              plan_fingerprint: null,
              confirmation_token: null,
              expires_at: null,
            };
          }
          const detailConcurrency =
            spec.source_site === 'jobsdb'
              ? 3
              : spec.source_site === 'offertoday'
                ? 2
                : 4;
          const eligible =
            spec.source_site === 'jobsdb'
              ? 120
              : spec.source_site === 'offertoday'
                ? 30
                : 80;
          const selectedCount =
            typeof spec.detail_run_cap === 'number'
              ? Math.min(eligible, spec.detail_run_cap)
              : eligible;
          return {
            source_site: spec.source_site,
            crawl_phase: 'detail',
            crawl_mode: spec.crawl_mode ?? 'headless',
            status: 'ready',
            reason: null,
            backlog_eligible_count: eligible,
            selected_target_count: selectedCount,
            detail_run_cap: spec.detail_run_cap ?? null,
            max_pages: null,
            listing_concurrency: 2,
            detail_concurrency: detailConcurrency,
            lightweight_page_mode: spec.source_site === 'jobsdb',
            is_browser_backed: browserBacked,
            browser_slots_requested: browserBacked ? detailConcurrency : 0,
            plan_id: `ms-plan-${spec.source_site}`,
            plan_fingerprint: `ms-fp-${spec.source_site}`,
            confirmation_token: `ms-token-${spec.source_site}`,
            expires_at: overrides?.planExpiry ?? new Date(Date.now() + 900_000).toISOString(),
          };
        });
        const readyCount = rows.filter((r) => r.status === 'ready').length;
        const totalBrowserSlots = rows.reduce(
          (sum, r) => sum + r.browser_slots_requested,
          0,
        );
        return jsonResponse({
          phase: req.phase,
          global_browser_worker_budget: globalBrowserBudget,
          active_browser_workers: activeBrowserWorkers,
          queued_browser_workers: queuedBrowserWorkers,
          total_browser_slots_requested: totalBrowserSlots,
          ready_count: readyCount,
          skipped_count: rows.length - readyCount,
          rows,
        });
      }

      if (
        url === '/api/dispatch-plans/multi-source/dispatch' &&
        method === 'POST'
      ) {
        const req = parsedBody as MultiSourceLaunchDispatchRequestV1;
        const results = req.items.map((item) => {
          if (overrides?.unconfirmedRun && item.source_site === 'linkedin') {
            return {
              source_site: item.source_site,
              plan_id: item.plan_id,
              status: 'unconfirmed',
              crawl_job_id: 'run-1',
              reason: 'Check this run before launching another one.',
            };
          }
          if (item.source_site === 'offertoday') {
            return {
              source_site: item.source_site,
              plan_id: item.plan_id,
              status: 'skipped_conflict',
              crawl_job_id: null,
              reason: 'Active detail run started before dispatch confirmation.',
            };
          }
          return {
            source_site: item.source_site,
            plan_id: item.plan_id,
            status: 'dispatched',
            crawl_job_id:
              item.source_site === 'jobsdb' ? 'run-manual-1' : 'run-1',
            reason: null,
          };
        });
        const dispatchedCount = results.filter(
          (r) => r.status === 'dispatched',
        ).length;
        const skippedCount = results.filter(
          (r) => r.status === 'skipped_conflict',
        ).length;
        return jsonResponse(
          {
            dispatched_count: dispatchedCount,
            unconfirmed_count: results.filter((row) => row.status === 'unconfirmed').length,
            skipped_count: skippedCount,
            failed_count: 0,
            results,
          },
          { status: 202 },
        );
      }

      // Dispatch plans
      if (url === '/api/dispatch-plans' && method === 'POST') {
        return jsonResponse(
          {
            confirmation_token: 'confirm-dispatch-777',
            plan: {
              plan_id: 'plan-oneoff-1',
              plan_fingerprint: 'fp-oneoff-1',
              state: 'prepared',
              confirmation_required: true,
              detail_target_count: 0,
              prepared_at: '2026-11-29T07:30:00Z',
              expires_at: overrides?.planExpiry ?? new Date(Date.now() + 900_000).toISOString(),
              prepared_by: 'local-operator',
              readiness: {
                status: 'ready',
                checked_at: '2026-11-29T07:30:00Z',
                blocking_errors: [],
              },
              content: {
                source_site: 'jobsdb',
                crawl_phase: 'listing',
                trigger_kind: 'one_off',
                authored_scope: {
                  source_site: 'jobsdb',
                  mode: 'all',
                  classification_ids: [],
                },
                resolved_scope: {
                  source_site: 'jobsdb',
                  authored_scope: {
                    source_site: 'jobsdb',
                    mode: 'all',
                    classification_ids: [],
                  },
                  classification_expansion_hash: 'h1',
                  query_target_count: 4,
                  query_targets: [],
                  selected_classifications: [],
                },
              },
            },
          },
          { status: 201 },
        );
      }

      if (/^\/api\/dispatch-plans\/[^/]+\/dispatch$/.test(url) && method === 'POST') {
        return jsonResponse(
          {
            plan: { plan_id: 'plan-oneoff-1', state: 'consumed' },
            run: {
              crawl_job_id: 'run-dispatched-1',
              source_site: 'jobsdb',
              crawl_phase: 'listing',
              crawl_mode: 'headless',
              status: 'queued',
              trigger_kind: 'one_off',
              queued_at: '2026-11-29T07:32:00Z',
              updated_at: '2026-11-29T07:32:00Z',
              authority: {
                authority_kind: 'dispatch_plan',
                dispatch_plan_id: 'plan-oneoff-1',
                dispatch_plan_fingerprint: 'fp-oneoff-1',
                plan_state: 'consumed',
                authored_scope: {
                  source_site: 'jobsdb',
                  mode: 'all',
                  classification_ids: [],
                },
                readiness: {
                  status: 'ready',
                  checked_at: '2026-11-29T07:32:00Z',
                },
                resolved_scope: {
                  source_site: 'jobsdb',
                  authored_scope: {
                    source_site: 'jobsdb',
                    mode: 'all',
                    classification_ids: [],
                  },
                  classification_expansion_hash: 'h1',
                  query_target_count: 4,
                  query_targets: [],
                  selected_classifications: [],
                },
              },
            },
          },
          { status: 202 },
        );
      }

      // Crawl runs list
      if (url.startsWith('/api/crawl-jobs/tasks?') || url === '/api/crawl-jobs/tasks') {
        return jsonResponse(
          {
            items: [
              {
                crawl_job_id: 'run-1',
                source_site: 'linkedin',
                crawl_phase: 'listing',
                crawl_mode: 'headless',
                status: overrides?.unconfirmedRun ? 'queued' : 'completed',
                persisted_status: overrides?.unconfirmedRun ? 'queued' : 'completed',
                updated_at: '2026-11-29T07:10:00Z',
                queued_at: '2026-11-29T07:00:00Z',
                dispatch_plan_id: 'dp-linkedin-001',
                dispatch_plan_fingerprint: 'fp-sha256-linkedin-001',
                prefect_flow_run_id: overrides?.unconfirmedRun ? null : 'flow-run-abc-123',
                authority: {
                  authority_kind: 'dispatch_plan',
                  dispatch_plan_id: 'dp-linkedin-001',
                  dispatch_plan_fingerprint: 'fp-sha256-linkedin-001',
                  plan_state: 'consumed',
                  authored_scope: {
                    source_site: 'linkedin',
                    mode: 'all',
                    classification_ids: [],
                  },
                  readiness: {
                    status: 'ready',
                    checked_at: '2026-11-29T07:00:00Z',
                  },
                  resolved_scope: {
                    source_site: 'linkedin',
                    authored_scope: {
                      source_site: 'linkedin',
                      mode: 'all',
                      classification_ids: [],
                    },
                    classification_expansion_hash: 'eh1',
                    query_target_count: 10,
                    query_targets: [],
                    selected_classifications: [],
                  },
                },
                listing_completed: true,
                listing_partial: false,
                listing_condition_count: 10,
                listing_natural_condition_count: 10,
                listing_capped_condition_count: 0,
              },
              {
                crawl_job_id: 'run-manual-1',
                source_site: 'jobsdb',
                crawl_phase: 'detail',
                crawl_mode: 'headed',
                status: 'manual_action_required',
                persisted_status: 'manual_action_required',
                updated_at: '2026-11-29T07:15:00Z',
                queued_at: '2026-11-29T07:05:00Z',
                dispatch_plan_id: 'dp-jobsdb-002',
                dispatch_plan_fingerprint: 'fp-sha256-jobsdb-002',
                prefect_flow_run_id: 'flow-run-manual-999',
                prefect_ui_url: 'http://prefect.local:4200/runs/flow-run/flow-run-manual-999',
                authority: {
                  authority_kind: 'dispatch_plan',
                  dispatch_plan_id: 'dp-jobsdb-002',
                  dispatch_plan_fingerprint: 'fp-sha256-jobsdb-002',
                  plan_state: 'consumed',
                  authored_scope: {
                    source_site: 'jobsdb',
                    mode: 'all',
                    classification_ids: [],
                  },
                  readiness: {
                    status: 'ready',
                    checked_at: '2026-11-29T07:05:00Z',
                  },
                  resolved_scope: {
                    source_site: 'jobsdb',
                    authored_scope: {
                      source_site: 'jobsdb',
                      mode: 'all',
                      classification_ids: [],
                    },
                    classification_expansion_hash: 'eh2',
                    query_target_count: 5,
                    query_targets: [],
                    selected_classifications: [],
                  },
                },
                listing_completed: false,
                listing_partial: false,
                listing_condition_count: 0,
                listing_natural_condition_count: 0,
                listing_capped_condition_count: 0,
              },
              {
                crawl_job_id: 'run-failed-1',
                source_site: 'ctgoodjobs',
                crawl_phase: 'listing',
                crawl_mode: 'headed',
                status: 'failed',
                persisted_status: 'failed',
                updated_at: '2026-11-29T06:50:00Z',
                queued_at: '2026-11-29T06:40:00Z',
                dispatch_plan_id: 'dp-ct-003',
                dispatch_plan_fingerprint: 'fp-sha256-ct-003',
                authority: {
                  authority_kind: 'dispatch_plan',
                  dispatch_plan_id: 'dp-ct-003',
                  dispatch_plan_fingerprint: 'fp-sha256-ct-003',
                  plan_state: 'consumed',
                  authored_scope: {
                    source_site: 'ctgoodjobs',
                    mode: 'all',
                    classification_ids: [],
                  },
                  readiness: {
                    status: 'ready',
                    checked_at: '2026-11-29T06:40:00Z',
                  },
                  resolved_scope: {
                    source_site: 'ctgoodjobs',
                    authored_scope: {
                      source_site: 'ctgoodjobs',
                      mode: 'all',
                      classification_ids: [],
                    },
                    classification_expansion_hash: 'eh3',
                    query_target_count: 2,
                    query_targets: [],
                    selected_classifications: [],
                  },
                },
                listing_completed: false,
                listing_partial: false,
                listing_condition_count: 0,
                listing_natural_condition_count: 0,
                listing_capped_condition_count: 0,
              },
            ],
            total: 3,
            page: 1,
            page_size: 15,
            time_range: 'all',
            refreshed_at: '2026-11-29T07:30:00Z',
          },
          { headers: { 'X-Request-ID': 'req-runs-list-01' } },
        );
      }

      // Crawl task detail
      if (url === '/api/crawl-jobs/tasks/run-1' && method === 'GET') {
        return jsonResponse(
          {
            persisted_status: overrides?.unconfirmedRun ? 'queued' : 'completed',
            prefect_flow_run_id: overrides?.unconfirmedRun ? null : 'flow-run-abc-123',
            latest_event_sequence: 1,
            queued_at: '2026-11-29T07:00:00Z',
            started_at: '2026-11-29T07:01:00Z',
            completed_at: '2026-11-29T07:10:00Z',
            updated_at: '2026-11-29T07:10:00Z',
            actions: [{ action: 'view_logs', enabled: true }],
            run: {
              crawl_job_id: 'run-1',
              source_site: 'linkedin',
              crawl_phase: 'listing',
              crawl_mode: 'headless',
              status: overrides?.unconfirmedRun ? 'queued' : 'completed',
              trigger_kind: 'scheduled_automation',
              queued_at: '2026-11-29T07:00:00Z',
              updated_at: '2026-11-29T07:10:00Z',
              listing_workload: {
                page_depth: 10,
                pages_requested: 10,
                estimated_max_pages: 10,
                query_target_count: 10,
                run_page_cap: 200,
              },
              authority: {
                authority_kind: 'dispatch_plan',
                dispatch_plan_id: 'dp-linkedin-001',
                dispatch_plan_fingerprint: 'fp-sha256-linkedin-001',
                plan_state: 'consumed',
                authored_scope: {
                  source_site: 'linkedin',
                  mode: 'all',
                  classification_ids: [],
                },
                readiness: {
                  status: 'ready',
                  checked_at: '2026-11-29T07:00:00Z',
                },
                resolved_scope: {
                  source_site: 'linkedin',
                  authored_scope: {
                    source_site: 'linkedin',
                    mode: 'all',
                    classification_ids: [],
                  },
                  classification_expansion_hash: 'eh1',
                  query_target_count: 10,
                  query_targets: [],
                  selected_classifications: [],
                },
              },
            },
          },
          { headers: { 'X-Request-ID': 'req-detail-run-1' } },
        );
      }

      if (url === '/api/crawl-jobs/tasks/run-manual-1' && method === 'GET') {
        const manualWorkerCount = overrides?.manualWorkerCount ?? 1;
        const manualLightweightPageMode =
          overrides?.manualLightweightPageMode ?? false;
        return jsonResponse(
          {
            persisted_status: 'manual_action_required',
            queued_at: '2026-11-29T07:05:00Z',
            started_at: '2026-11-29T07:06:00Z',
            updated_at: '2026-11-29T07:15:00Z',
            detail_concurrency: manualWorkerCount,
            lightweight_page_mode: manualLightweightPageMode,
            manual_action_guidance: {
              source_site: 'jobsdb',
              retry_after_utc: overrides?.retryAfter,
              message: 'Complete Cloudflare verification in Chrome window.',
              instructions: [
                'Open the active browser window and clear verification.',
                'Click Resume once the job listing page renders.',
              ],
              resume_supported: true,
              resume_strategies: ['fresh_profile', 'reuse_open_browser'],
              reset_supported: true,
              profile_scope: 'fresh',
              worker_count: manualWorkerCount,
            },
            actions: [
              { action: 'cancel', enabled: true },
              {
                action: 'resume_manual_action', enabled: !overrides?.retryAfter,
                reason_code: overrides?.retryAfter ? 'SOURCE_RETRY_AFTER' : null,
              },
              { action: 'reset_browser_profile', enabled: true },
            ],
            run: {
              crawl_job_id: 'run-manual-1',
              source_site: 'jobsdb',
              crawl_phase: 'detail',
              crawl_mode: 'headed',
              status: 'manual_action_required',
              trigger_kind: 'one_off',
              queued_at: '2026-11-29T07:05:00Z',
              updated_at: '2026-11-29T07:15:00Z',
              authority: {
                authority_kind: 'dispatch_plan',
                dispatch_plan_id: 'dp-jobsdb-002',
                dispatch_plan_fingerprint: 'fp-sha256-jobsdb-002',
                plan_state: 'consumed',
                authored_scope: {
                  source_site: 'jobsdb',
                  mode: 'all',
                  classification_ids: [],
                },
                readiness: {
                  status: 'ready',
                  checked_at: '2026-11-29T07:05:00Z',
                },
                resolved_scope: {
                  source_site: 'jobsdb',
                  authored_scope: {
                    source_site: 'jobsdb',
                    mode: 'all',
                    classification_ids: [],
                  },
                  classification_expansion_hash: 'eh2',
                  query_target_count: 5,
                  query_targets: [],
                  selected_classifications: [],
                },
              },
            },
          },
          { headers: { 'X-Request-ID': 'req-detail-manual-1' } },
        );
      }

      if (url === '/api/crawl-jobs/tasks/run-failed-1' && method === 'GET') {
        return jsonResponse(
          {
            persisted_status: 'failed',
            queued_at: '2026-11-29T06:40:00Z',
            updated_at: '2026-11-29T06:50:00Z',
            issue: {
              issue_class: 'network',
              summary: 'Upstream timeout during listing sweep.',
            },
            actions: [{ action: 'view_logs', enabled: true }],
            run: {
              crawl_job_id: 'run-failed-1',
              source_site: 'ctgoodjobs',
              crawl_phase: 'listing',
              crawl_mode: 'headed',
              status: 'failed',
              trigger_kind: 'one_off',
              queued_at: '2026-11-29T06:40:00Z',
              updated_at: '2026-11-29T06:50:00Z',
              authority: {
                authority_kind: 'dispatch_plan',
                dispatch_plan_id: 'dp-ct-003',
                dispatch_plan_fingerprint: 'fp-sha256-ct-003',
                plan_state: 'consumed',
                authored_scope: {
                  source_site: 'ctgoodjobs',
                  mode: 'all',
                  classification_ids: [],
                },
                readiness: {
                  status: 'ready',
                  checked_at: '2026-11-29T06:40:00Z',
                },
                resolved_scope: {
                  source_site: 'ctgoodjobs',
                  authored_scope: {
                    source_site: 'ctgoodjobs',
                    mode: 'all',
                    classification_ids: [],
                  },
                  classification_expansion_hash: 'eh3',
                  query_target_count: 2,
                  query_targets: [],
                  selected_classifications: [],
                },
              },
            },
          },
          { headers: { 'X-Request-ID': 'req-detail-failed-1' } },
        );
      }

      if (overrides?.unconfirmedRun && url === '/api/crawl-jobs/run-1') {
        return jsonResponse({ id: 'run-1', status: 'queued', prefect_flow_run_id: null });
      }

      // Crawl job events
      if (url.startsWith('/api/crawl-jobs/run-failed-1/events')) {
        return jsonResponse({
          total: 2,
          events: [
            {
              id: 1,
              crawl_job_id: 'run-failed-1',
              sequence_no: 1,
              event_type: 'crawl.started',
              emitted_by: 'worker',
              payload: { message: 'Started listing crawl' },
              created_at: '2026-11-29T06:41:00Z',
            },
            {
              id: 2,
              crawl_job_id: 'run-failed-1',
              sequence_no: 7,
              event_type: 'crawl.failed',
              emitted_by: 'worker',
              payload: { error: 'Upstream timeout' },
              created_at: '2026-11-29T06:50:00Z',
            },
          ],
        });
      }

      if (/^\/api\/crawl-jobs\/[^/]+\/events/.test(url)) {
        return jsonResponse({
          total: 1,
          events: [
            {
              id: 10,
              crawl_job_id: 'run-1',
              sequence_no: 1,
              event_type: overrides?.unconfirmedRun ? 'crawl.dispatch_unconfirmed' : 'crawl.completed',
              emitted_by: 'worker',
              payload: { message: overrides?.unconfirmedRun ? 'Check submission' : 'Completed cleanly' },
              created_at: '2026-11-29T07:10:00Z',
            },
          ],
        });
      }

      // Crawl job actions
      if (/^\/api\/crawl-jobs\/[^/]+\/cancel$/.test(url) && method === 'POST') {
        return jsonResponse({ id: 'run-manual-1', status: 'cancelling' });
      }
      if (/^\/api\/crawl-jobs\/[^/]+\/resume$/.test(url) && method === 'POST') {
        return jsonResponse({ id: 'run-manual-1', status: 'queued' });
      }
      if (
        /^\/api\/crawl-jobs\/[^/]+\/reset-browser-profile$/.test(url) &&
        method === 'POST'
      ) {
        return jsonResponse({ status: 'reset', crawl_job_id: 'run-manual-1' });
      }
      if (
        /^\/api\/crawl-jobs\/[^/]+\/dismiss-failed-attention$/.test(url) &&
        method === 'POST'
      ) {
        return jsonResponse({
          crawl_job_id: 'run-failed-1',
          failure_event_sequence: 7,
          dismissal_event_sequence: 8,
          replayed: false,
        });
      }
      if (/^\/api\/crawl-jobs\/[^/]+$/.test(url) && method === 'GET') {
        return jsonResponse({
          id: 'run-failed-1',
          source_site: 'ctgoodjobs',
          status: 'failed',
          prefect_flow_run_id: null,
          prefect_ui_url: null,
        });
      }

      // Keyword Packs (OfferToday & LinkedIn)
      const keywordMatch = url.match(
        /^\/api\/(offertoday|linkedin)-keyword-packs(.*)$/,
      );
      if (keywordMatch) {
        const packSource = keywordMatch[1];
        const rest = keywordMatch[2];
        const list =
          packSource === 'linkedin' ? linkedInEntries : offerTodayEntries;

        const computeCounts = () => {
          const counts: Record<string, number> = {};
          for (const item of list) {
            if (item.enabled) {
              counts[item.classification_id] =
                (counts[item.classification_id] ?? 0) + 1;
            }
          }
          return counts;
        };

        if (rest === '' && method === 'GET') {
          return jsonResponse({
            items: [...list],
            enabled_counts: computeCounts(),
            catalog_fingerprint: `cat-fp-${packSource}-v1`,
            catalog_updated_at: '2026-11-29T07:00:00Z',
          });
        }

        if (rest === '/csv' && method === 'GET') {
          return csvResponse(
            'classification_id,keyword,enabled,notes\n',
            `${packSource}-keyword-packs.csv`,
          );
        }

        if (rest === '/csv/preview' && method === 'POST') {
          return jsonResponse({
            valid: true,
            csv_hash: `csv-hash-${packSource}-1`,
            confirmation_token: `csv-confirm-${packSource}-1`,
            diff: [{ action: 'add', keyword: 'mlops' }],
            errors: [],
            warnings: [],
            resulting_enabled_counts: { [`${packSource}:it`]: 2 },
            workload_impact: { total_enabled: 2 },
          });
        }

        if (rest === '/csv/confirm' && method === 'POST') {
          return jsonResponse({
            added: 1,
            updated: 0,
            disabled: 0,
            csv_hash: `csv-hash-${packSource}-1`,
            resulting_enabled_counts: { [`${packSource}:it`]: 2 },
          });
        }

        if (rest === '/entries' && method === 'POST') {
          const req = parsedBody as {
            classification_id: string;
            keyword: string;
            enabled: boolean;
            notes: string;
          };
          const created: KeywordEntry = {
            id: `${packSource}-kw-${list.length + 10}`,
            classification_id: req.classification_id,
            classification_label:
              req.classification_id.endsWith(':finance')
                ? 'Banking & Finance'
                : 'Information Technology',
            keyword: req.keyword,
            normalized_keyword: req.keyword.toLowerCase(),
            enabled: req.enabled,
            notes: req.notes,
            updated_at: '2026-11-29T07:35:00Z',
          };
          list.push(created);
          return jsonResponse(
            {
              action: 'add',
              catalog_fingerprint: `cat-fp-${packSource}-v2`,
              enabled_counts: computeCounts(),
              entry: created,
              mutation_hash: 'mut-add-1',
            },
            { status: 201 },
          );
        }

        const entryMatch = rest.match(/^\/entries\/([^/]+)$/);
        if (entryMatch) {
          const entryId = decodeURIComponent(entryMatch[1]);
          const idx = list.findIndex((item) => item.id === entryId);
          if (method === 'PATCH' && idx >= 0) {
            const patch = parsedBody as {
              keyword?: string;
              enabled?: boolean;
              notes?: string;
            };
            const updated: KeywordEntry = {
              ...list[idx],
              ...(patch.keyword !== undefined
                ? {
                    keyword: patch.keyword,
                    normalized_keyword: patch.keyword.toLowerCase(),
                  }
                : {}),
              ...(patch.enabled !== undefined ? { enabled: patch.enabled } : {}),
              ...(patch.notes !== undefined ? { notes: patch.notes } : {}),
            };
            list[idx] = updated;
            return jsonResponse({
              action: 'update',
              catalog_fingerprint: `cat-fp-${packSource}-v3`,
              enabled_counts: computeCounts(),
              entry: updated,
              mutation_hash: 'mut-upd-1',
            });
          }
          if (method === 'DELETE' && idx >= 0) {
            list.splice(idx, 1);
            return jsonResponse({
              action: 'delete',
              deleted_entry_id: entryId,
              catalog_fingerprint: `cat-fp-${packSource}-v4`,
              enabled_counts: computeCounts(),
              entry: null,
              mutation_hash: 'mut-del-1',
            });
          }
        }
      }

      // Scraper Pacing
      if (url === '/api/settings/scraper-pacing' && method === 'GET') {
        return jsonResponse({
          active_detail_task_count: 1,
          global_browser_worker_budget: globalBrowserBudget,
          active_browser_workers: activeBrowserWorkers,
          queued_browser_workers: queuedBrowserWorkers,
          items: Object.values(pacingBySource),
        });
      }

      if (
        url === '/api/settings/scraper-pacing/browser-budget' &&
        method === 'PUT'
      ) {
        const req = parsedBody as { global_browser_worker_budget: number };
        globalBrowserBudget = req.global_browser_worker_budget;
        return jsonResponse({
          global_browser_worker_budget: globalBrowserBudget,
          active_browser_workers: activeBrowserWorkers,
          queued_browser_workers: queuedBrowserWorkers,
        });
      }

      if (
        url === '/api/settings/scraper-pacing/polite-preset' &&
        method === 'POST'
      ) {
        for (const sourceSite of Object.keys(
          POLITE_PACING_PRESETS,
        ) as ActiveSourceSite[]) {
          pacingBySource[sourceSite] = {
            source_site: sourceSite,
            ...POLITE_PACING_PRESETS[sourceSite],
          };
        }
        return jsonResponse({
          active_detail_task_count: 1,
          global_browser_worker_budget: globalBrowserBudget,
          active_browser_workers: activeBrowserWorkers,
          queued_browser_workers: queuedBrowserWorkers,
          items: Object.values(pacingBySource),
        });
      }

      if (
        url === '/api/settings/scraper-pacing/balanced-preset' &&
        method === 'POST'
      ) {
        for (const sourceSite of Object.keys(
          BALANCED_PACING_PRESETS,
        ) as ActiveSourceSite[]) {
          pacingBySource[sourceSite] = {
            source_site: sourceSite,
            ...BALANCED_PACING_PRESETS[sourceSite],
          };
        }
        return jsonResponse({
          active_detail_task_count: 1,
          global_browser_worker_budget: globalBrowserBudget,
          active_browser_workers: activeBrowserWorkers,
          queued_browser_workers: queuedBrowserWorkers,
          items: Object.values(pacingBySource),
        });
      }

      const pacingPoliteSourceMatch = url.match(
        /^\/api\/settings\/scraper-pacing\/([^/]+)\/polite-preset$/,
      );
      if (pacingPoliteSourceMatch && method === 'POST') {
        const sourceSite = decodeURIComponent(
          pacingPoliteSourceMatch[1],
        ) as ActiveSourceSite;
        const preset = POLITE_PACING_PRESETS[sourceSite];
        if (preset) {
          pacingBySource[sourceSite] = {
            source_site: sourceSite,
            ...preset,
          };
        }
        return jsonResponse(pacingBySource[sourceSite]);
      }

      const pacingBalancedSourceMatch = url.match(
        /^\/api\/settings\/scraper-pacing\/([^/]+)\/balanced-preset$/,
      );
      if (pacingBalancedSourceMatch && method === 'POST') {
        const sourceSite = decodeURIComponent(
          pacingBalancedSourceMatch[1],
        ) as ActiveSourceSite;
        const preset = BALANCED_PACING_PRESETS[sourceSite];
        if (preset) {
          pacingBySource[sourceSite] = {
            source_site: sourceSite,
            ...preset,
          };
        }
        return jsonResponse(pacingBySource[sourceSite]);
      }

      const pacingUpdateMatch = url.match(
        /^\/api\/settings\/scraper-pacing\/([^/]+)$/,
      );
      if (pacingUpdateMatch && method === 'PUT') {
        const sourceSite = decodeURIComponent(pacingUpdateMatch[1]);
        const update = parsedBody as {
          interval_min_seconds: number;
          interval_max_seconds: number;
          burst_size: number;
          burst_pause_seconds: number;
          listing_interval_min_seconds?: number;
          listing_interval_max_seconds?: number;
          listing_burst_size?: number;
          listing_burst_pause_seconds?: number;
          listing_concurrency?: number;
          detail_concurrency?: number;
          lightweight_page_mode?: boolean;
        };
        const existing = pacingBySource[sourceSite];
        pacingBySource[sourceSite] = {
          source_site: sourceSite,
          interval_min_seconds: update.interval_min_seconds,
          interval_max_seconds: update.interval_max_seconds,
          burst_size: update.burst_size,
          burst_pause_seconds: update.burst_pause_seconds,
          listing_interval_min_seconds:
            update.listing_interval_min_seconds ??
            existing.listing_interval_min_seconds,
          listing_interval_max_seconds:
            update.listing_interval_max_seconds ??
            existing.listing_interval_max_seconds,
          listing_burst_size:
            update.listing_burst_size ?? existing.listing_burst_size,
          listing_burst_pause_seconds:
            update.listing_burst_pause_seconds ??
            existing.listing_burst_pause_seconds,
          listing_concurrency:
            update.listing_concurrency ?? existing.listing_concurrency,
          detail_concurrency:
            update.detail_concurrency ?? existing.detail_concurrency,
          lightweight_page_mode:
            sourceSite === 'linkedin'
              ? false
              : (update.lightweight_page_mode ?? existing.lightweight_page_mode),
        };
        return jsonResponse(pacingBySource[sourceSite]);
      }

      const pacingResetMatch = url.match(
        /^\/api\/settings\/scraper-pacing\/([^/]+)\/reset$/,
      );
      if (pacingResetMatch && method === 'POST') {
        const sourceSite = decodeURIComponent(pacingResetMatch[1]);
        pacingBySource[sourceSite] = {
          source_site: sourceSite,
          interval_min_seconds: 1,
          interval_max_seconds: 3,
          burst_size: 20,
          burst_pause_seconds: 30,
          listing_interval_min_seconds: 3,
          listing_interval_max_seconds: 6,
          listing_burst_size: 15,
          listing_burst_pause_seconds: 30,
          listing_concurrency: 1,
          detail_concurrency: 1,
          lightweight_page_mode: false,
        };
        return jsonResponse(pacingBySource[sourceSite]);
      }

      // Proxy Policy + Capabilities fallback
      if (url === '/api/settings/proxy-policy' && method === 'GET') {
        if (overrides?.proxyPolicyStatus && overrides.proxyPolicyStatus >= 400) {
          return jsonResponse(
            { detail: 'Not found' },
            { status: overrides.proxyPolicyStatus },
          );
        }
        return jsonResponse(proxyPolicyPayload);
      }

      if (url === '/api/capabilities' && method === 'GET') {
        return jsonResponse({ proxy_policy: proxyPolicyPayload });
      }

      return jsonResponse({ detail: `Unhandled ${method} ${url}` }, { status: 404 });
    },
  );

  return { fetchMock, calls };
}

function makeAutomationDetail(name: string) {
  return {
    snapshot: {
      automation_id: 'auto-1',
      lifecycle_state: 'active',
      configuration: {
        name,
        description: '',
        cron_expression: '0 4 * * *',
        timezone: 'Asia/Hong_Kong',
        scope: { source_site: 'jobsdb', mode: 'all', classification_ids: [] },
        listing_settings: { crawl_mode: 'headless', page_depth: 5, run_page_cap: 15 },
      },
    },
  };
}

class ResizeObserverMock {
  observe() {}
  unobserve() {}
  disconnect() {}
}

function holdFirstResponse(path: string) {
  const { fetchMock, calls } = createApiMock();
  let release!: () => void;
  const pending = new Promise<void>((resolve) => { release = resolve; });
  let held = false;
  vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit) => {
    const response = await fetchMock(input, init);
    if (!held && String(input) === path && init?.method === 'POST') {
      held = true;
      await pending;
    }
    return response;
  });
  return {
    calls,
    waitUntilHeld: () => waitFor(() => expect(held).toBe(true)),
    finish: async (client: QueryClient) => {
      await act(async () => { release(); });
      await waitFor(() => expect(client.isMutating()).toBe(0));
    },
  };
}

describe('CollectionWorkspace', () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    vi.stubGlobal('ResizeObserver', ResizeObserverMock);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('switches across all 4 tabs, fires onTabChange, and respects Quiet Health', async () => {
    const { fetchMock } = createApiMock();
    vi.stubGlobal('fetch', fetchMock);
    const onTabChange = vi.fn();
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'automations', onTabChange });

    // Automations tab is visible by default with canonical Job Boards sources
    expect(await screen.findByText('Morning jobsdb sweep')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /JobsDB/i })).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: /JobStreet SG/i }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: /CTgoodjobs/i }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: /OfferToday/i }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: /LinkedIn/i }),
    ).toBeInTheDocument();

    // Quiet Health: zero defensive telemetry banners or review lockouts
    expect(screen.queryByText(/Read status: Current/i)).not.toBeInTheDocument();
    expect(
      screen.queryByText(/I have reviewed current runs/i),
    ).not.toBeInTheDocument();

    // Switch to Crawl Runs
    await user.click(screen.getByRole('tab', { name: /Crawl Runs/i }));
    expect(onTabChange).toHaveBeenCalledWith('runs');
    expect(
      await screen.findByRole('link', { name: /Open in Prefect UI/i }),
    ).toBeInTheDocument();

    // Switch to Keywords
    await user.click(screen.getByRole('tab', { name: /Keywords/i }));
    expect(onTabChange).toHaveBeenCalledWith('keywords');
    expect(await screen.findByText('cloud engineer')).toBeInTheDocument();

    // Switch to Pacing & Proxy
    await user.click(screen.getByRole('tab', { name: /Pacing & Proxy/i }));
    expect(onTabChange).toHaveBeenCalledWith('pacing');
    expect(
      await screen.findByText('Source-Aware Proxy Policy'),
    ).toBeInTheDocument();
  });

  it('supports automations source switching, lifecycle actions, schedule creation sheet, and one-off dispatch', async () => {
    const { fetchMock, calls } = createApiMock();
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'automations' });

    expect(await screen.findByText('Morning jobsdb sweep')).toBeInTheDocument();

    expect(screen.getByText(/Listing pages: 4 \/ 12/)).toBeInTheDocument();

    // Switch source to LinkedIn
    await user.click(screen.getByRole('button', { name: /LinkedIn/i }));
    expect(
      await screen.findByText('Morning linkedin sweep'),
    ).toBeInTheDocument();

    // Pause an active schedule
    await user.click(screen.getByRole('button', { name: /^Pause$/i }));
    await waitFor(() => {
      expect(
        calls.some(
          (call) =>
            call.method === 'POST' &&
            call.url === '/api/automations/auto-1/pause',
        ),
      ).toBe(true);
    });

    // Open New Schedule Sheet -> Review -> Create
    await user.click(screen.getByRole('button', { name: /New Schedule/i }));
    const dialog = await screen.findByRole('dialog');
    await user.type(
      within(dialog).getByLabelText(/Schedule Name/i),
      'Nightly LinkedIn IT',
    );
    await user.click(
      within(dialog).getByRole('button', { name: /Review Schedule/i }),
    );
    expect(
      await within(dialog).findByText(/Schedule Review Ready/i),
    ).toBeInTheDocument();
    await user.click(
      within(dialog).getByRole('button', { name: /Create Schedule/i }),
    );
    await waitFor(() => {
      expect(
        calls.some(
          (call) => call.method === 'POST' && call.url === '/api/automations',
        ),
      ).toBe(true);
    });

    // Open Run Once Sheet -> Prepare Plan -> Dispatch Run
    await user.click(screen.getByRole('button', { name: /Run Once/i }));
    const runDialog = await screen.findByRole('dialog');
    await user.click(
      within(runDialog).getByRole('button', { name: /Prepare Plan/i }),
    );
    expect(
      await within(runDialog).findByText(/Dispatch Plan Prepared/i),
    ).toBeInTheDocument();
    await user.click(
      within(runDialog).getByRole('button', { name: /Dispatch Run/i }),
    );
    await waitFor(() => {
      expect(
        calls.some(
          (call) =>
            call.method === 'POST' &&
            call.url === '/api/dispatch-plans/plan-oneoff-1/dispatch',
        ),
      ).toBe(true);
    });
  });

  it('rejects fractional or excessive page and detail limits before preparation', async () => {
    const { fetchMock, calls } = createApiMock();
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();
    renderCollectionWorkspace({ initialTab: 'automations' });
    await screen.findByText('Morning jobsdb sweep');
    await user.click(screen.getByRole('button', { name: 'Run Once' }));
    const sheet = within(await screen.findByRole('dialog'));
    const prepare = sheet.getByRole('button', { name: 'Prepare Plan' });
    const depth = sheet.getByLabelText('Page Depth per Category');
    const pages = sheet.getByLabelText('Run Page Cap');
    fireEvent.change(depth, { target: { value: '1.5' } });
    await user.click(prepare);
    expect(sheet.getByRole('alert')).toHaveTextContent(/depth must be a positive whole number/i);
    fireEvent.change(depth, { target: { value: '1' } });
    for (const value of ['1.2', '1000000001']) {
      fireEvent.change(pages, { target: { value } });
      await user.click(prepare);
      expect(sheet.getByRole('alert')).toHaveTextContent(/run page cap must be a whole number/i);
    }
    await user.selectOptions(sheet.getByLabelText('Crawl Phase'), 'detail');
    const detail = sheet.getByLabelText('Detail Run Cap');
    for (const value of ['1.2', '1000000001']) {
      fireEvent.change(detail, { target: { value } });
      await user.click(prepare);
      expect(sheet.getByRole('alert')).toHaveTextContent(/detail run cap must be a whole number/i);
    }
    expect(calls.filter((call) => call.url === '/api/dispatch-plans')).toHaveLength(0);
    fireEvent.change(detail, { target: { value: '27' } });
    await user.click(prepare);
    await sheet.findByText(/Dispatch Plan Prepared/);
    expect(calls.find((call) => call.url === '/api/dispatch-plans')?.body).toMatchObject({
      detail_settings: { limit: { kind: 'stop_after', detail_run_cap: 27 } },
    });
  });

  it('detaches a pending plan when its draft changes and permits a fresh review', async () => {
    const held = holdFirstResponse('/api/dispatch-plans');
    const user = userEvent.setup();
    const { queryClient } = renderCollectionWorkspace({ initialTab: 'automations' });
    await screen.findByText('Morning jobsdb sweep');
    await user.click(screen.getByRole('button', { name: 'Run Once' }));
    const sheet = within(await screen.findByRole('dialog'));
    const prepare = sheet.getByRole('button', { name: 'Prepare Plan' });
    await user.click(prepare);
    await held.waitUntilHeld();
    fireEvent.change(sheet.getByLabelText('Run Page Cap'), { target: { value: '24' } });
    await held.finish(queryClient);
    expect(sheet.queryByText(/Dispatch Plan Prepared/)).not.toBeInTheDocument();
    expect(sheet.getByRole('button', { name: 'Dispatch Run' })).toBeDisabled();
    await user.click(prepare);
    await sheet.findByText(/Dispatch Plan Prepared/);
    expect(sheet.getByRole('button', { name: 'Dispatch Run' })).toBeEnabled();
    expect(held.calls.filter((call) => call.url === '/api/dispatch-plans').at(-1)?.body)
      .toMatchObject({ listing_settings: { run_page_cap: 24 } });
  });

  it('does not apply a late review to a reopened schedule', async () => {
    const held = holdFirstResponse('/api/automations/reviews');
    const user = userEvent.setup();
    const { queryClient } = renderCollectionWorkspace({ initialTab: 'automations' });
    await screen.findByText('Morning jobsdb sweep');
    const open = screen.getByRole('button', { name: 'New Schedule' });
    await user.click(open);
    await user.type(screen.getByLabelText('Schedule Name'), 'Expired draft');
    await user.click(screen.getByRole('button', { name: 'Review Schedule' }));
    await held.waitUntilHeld();
    await user.keyboard('{Escape}');
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    await user.click(open);
    await user.type(screen.getByLabelText('Schedule Name'), 'New draft');
    await held.finish(queryClient);
    expect(screen.queryByText(/Schedule Review Ready/)).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Create Schedule' })).toBeDisabled();
  });

  it('does not authorize multi-source dispatch with an outdated selection', async () => {
    const held = holdFirstResponse('/api/dispatch-plans/multi-source/preview');
    const user = userEvent.setup();
    const { queryClient } = renderCollectionWorkspace({ initialTab: 'automations' });
    await screen.findByText('Morning jobsdb sweep');
    await user.click(screen.getByRole('button', { name: 'Multi-Source Launch' }));
    const panel = within(await screen.findByRole('dialog'));
    await panel.findByText('120 pending');
    await user.click(panel.getByRole('button', { name: /Select All Backlogged Sources/i }));
    await user.click(panel.getByRole('button', { name: /Preview Launch Plans/i }));
    await held.waitUntilHeld();
    await user.click(panel.getByLabelText('Select JobsDB'));
    await held.finish(queryClient);
    expect(panel.queryByLabelText('Multi-Source Launch Preview Results')).not.toBeInTheDocument();
    expect(panel.queryByRole('button', { name: /Dispatch Ready/i })).not.toBeInTheDocument();
  });

  async function openMultiSourcePreview(user: ReturnType<typeof userEvent.setup>) {
    const { queryClient } = renderCollectionWorkspace({ initialTab: 'automations' });
    await user.click(await screen.findByRole('button', { name: 'Multi-Source Launch' }));
    const dialog = within(await screen.findByRole('dialog'));
    await user.click(await dialog.findByLabelText('Select JobsDB'));
    await user.click(dialog.getByRole('button', { name: 'Preview Launch Plans' }));
    await dialog.findByLabelText('Multi-Source Launch Preview Results');
    return { queryClient, dialog, dispatch: dialog.getByRole('button', { name: 'Dispatch Ready Plans' }) };
  }

  it('keeps a pending launch and its receipt when dismissed and reopened', async () => {
    const path = '/api/dispatch-plans/multi-source/dispatch';
    const held = holdFirstResponse(path);
    const user = userEvent.setup();
    const { queryClient, dispatch } = await openMultiSourcePreview(user);
    await user.click(dispatch);
    await held.waitUntilHeld();
    await user.keyboard('{Escape}');
    await user.click(screen.getByRole('button', { name: 'Multi-Source Launch' }));
    const pending = within(await screen.findByRole('dialog'));
    expect(pending.getByLabelText('Select JobsDB')).toBeChecked();
    expect(pending.getByLabelText('Select JobsDB')).toBeDisabled();
    expect(pending.getByRole('button', { name: 'Dispatch Ready Plans' })).toBeDisabled();
    await user.click(pending.getByRole('button', { name: 'Hide' }));
    await held.finish(queryClient);
    await user.click(screen.getByRole('button', { name: 'Multi-Source Launch' }));
    const summary = await screen.findByLabelText('Multi-Source Launch Dispatch Summary');
    expect(within(summary).getByText('Dispatched: 1')).toBeInTheDocument();
    expect(held.calls.filter((call) => call.url === path)).toHaveLength(1);
  });

  it('refreshes crawl state and requires a fresh preview after a lost launch response', async () => {
    const user = userEvent.setup();
    const { fetchMock, calls } = createApiMock();
    const dispatchPath = '/api/dispatch-plans/multi-source/dispatch';
    const summaryPath = '/api/dispatch-plans/multi-source/backlog-summary';
    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit) => {
      const result = await fetchMock(input, init);
      if (String(input) === dispatchPath) throw new TypeError('Network response lost');
      return result;
    });
    const { dialog, dispatch } = await openMultiSourcePreview(user);
    const reads = calls.filter((call) => call.url === summaryPath).length;
    await user.click(dispatch);
    await dialog.findByText(/Check Crawl Runs before preparing another batch/);
    expect(dispatch).toBeDisabled();
    expect(calls.filter((call) => call.url === dispatchPath)).toHaveLength(1);
    expect(calls.filter((call) => call.url === summaryPath).length).toBeGreaterThan(reads);
    await user.click(dialog.getByRole('button', { name: 'Preview Launch Plans' }));
    expect(await dialog.findByRole('button', { name: 'Dispatch Ready Plans' })).toBeEnabled();
  });

  it('requires a new plan once a single-source or multi-source preview expires', async () => {
    const options = { planExpiry: new Date(Date.now() - 60_000).toISOString() };
    const { fetchMock, calls } = createApiMock(options);
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();
    const { dialog, dispatch } = await openMultiSourcePreview(user);
    expect(dispatch).toBeDisabled();
    expect(dialog.getByText(/A plan expired/)).toBeInTheDocument();
    await user.keyboard('{Escape}');
    await user.click(screen.getByRole('button', { name: 'Run Once' }));
    const sheet = within(await screen.findByRole('dialog'));
    const prepare = sheet.getByRole('button', { name: 'Prepare Plan' });
    await user.click(prepare);
    await sheet.findByText(/This plan expired/);
    expect(sheet.getByRole('button', { name: 'Dispatch Run' })).toBeDisabled();
    options.planExpiry = new Date(Date.now() + 900_000).toISOString();
    await user.click(prepare);
    await waitFor(() => expect(sheet.getByRole('button', { name: 'Dispatch Run' })).toBeEnabled());
    expect(calls.filter((call) => call.url.endsWith('/dispatch'))).toHaveLength(0);
  });

  it('supports archived schedule restore and permanent delete review flow', async () => {
    const { fetchMock, calls } = createApiMock();
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'automations' });

    expect(await screen.findByText('Morning jobsdb sweep')).toBeInTheDocument();

    // Expand Archived Schedules collapsible
    await user.click(
      screen.getByRole('button', { name: /Archived Schedules/i }),
    );
    expect(screen.getByText('Legacy Weekend Crawl')).toBeInTheDocument();

    // Restore archived schedule
    await user.click(screen.getByRole('button', { name: /^Restore$/i }));
    await waitFor(() => {
      expect(
        calls.some(
          (call) =>
            call.method === 'POST' &&
            call.url === '/api/automations/auto-archived-1/restore',
        ),
      ).toBe(true);
    });

    // Permanent delete -> review impact -> confirm delete
    await user.click(screen.getByRole('button', { name: /^Delete$/i }));
    const confirmDialog = await screen.findByRole('dialog');
    expect(
      await within(confirmDialog).findByText(/Historical crawl runs preserved/i),
    ).toBeInTheDocument();
    await user.click(
      within(confirmDialog).getByRole('button', { name: /Delete Permanently/i }),
    );
    await waitFor(() => {
      expect(
        calls.some(
          (call) =>
            call.method === 'DELETE' &&
            call.url === '/api/automations/auto-archived-1' &&
            (call.body as { review_token?: string })?.review_token ===
              'del-token-999',
        ),
      ).toBe(true);
    });
  });

  it('renders Prefect UI links, collapsed-by-default TechnicalDetails, Manual Action Recovery only for manual_action_required, and run actions', async () => {
    const { fetchMock, calls } = createApiMock();
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'runs' });

    // First run (run-1, completed) has prefect_flow_run_id fallback URL
    const prefectLink = await screen.findByRole('link', {
      name: /Open in Prefect UI/i,
    });
    expect(prefectLink).toHaveAttribute(
      'href',
      'http://127.0.0.1:4200/runs/flow-run/flow-run-abc-123',
    );

    // Manual Action Recovery MUST NOT appear for completed run
    expect(
      screen.queryByText(/Manual Action Recovery/i),
    ).not.toBeInTheDocument();

    // Technical Details starts collapsed; fingerprint & plan ID hidden until expanded
    expect(
      screen.queryByText('fp-sha256-linkedin-001'),
    ).not.toBeInTheDocument();
    await user.click(
      screen.getByRole('button', { name: /Technical Details/i }),
    );
    expect(screen.getByText('dp-linkedin-001')).toBeInTheDocument();
    expect(screen.getByText('fp-sha256-linkedin-001')).toBeInTheDocument();
    expect(screen.getByText('consumed')).toBeInTheDocument();
    expect(screen.getByText('flow-run-abc-123')).toBeInTheDocument();
    expect(screen.getByText('req-detail-run-1')).toBeInTheDocument();

    // Select manual_action_required run -> shows custom prefect_ui_url + Manual Action Recovery
    await user.click(
      screen.getByRole('button', { name: /JobsDB.*Manual Action Required/i }),
    );
    await waitFor(() => {
      expect(
        screen.getByRole('link', { name: /Open in Prefect UI/i }),
      ).toHaveAttribute(
        'href',
        'http://prefect.local:4200/runs/flow-run/flow-run-manual-999',
      );
    });
    expect(screen.getByText(/Manual Action Recovery/i)).toBeInTheDocument();
    expect(
      screen.getByText(/Complete Cloudflare verification/i),
    ).toBeInTheDocument();

    // Trigger Resume and Reset Browser Profile
    await user.click(screen.getByRole('button', { name: /^Resume Run$/i }));
    await waitFor(() => {
      expect(
        calls.some(
          (call) =>
            call.method === 'POST' &&
            call.url === '/api/crawl-jobs/run-manual-1/resume',
        ),
      ).toBe(true);
    });

    await user.click(
      screen.getByRole('button', { name: /^Reset Browser Profile$/i }),
    );
    await waitFor(() => {
      expect(
        calls.some(
          (call) =>
            call.method === 'POST' &&
            call.url === '/api/crawl-jobs/run-manual-1/reset-browser-profile',
        ),
      ).toBe(true);
    });

    // Select failed run -> Dismiss Failed Attention sends expected_failure_event_sequence from events
    await user.click(
      screen.getByRole('button', { name: /CTgoodjobs.*Failed/i }),
    );
    const dismissBtn = await screen.findByRole('button', {
      name: /Dismiss Failed Attention/i,
    });
    await user.click(dismissBtn);
    await waitFor(() => {
      const dismissCall = calls.find(
        (call) =>
          call.method === 'POST' &&
          call.url === '/api/crawl-jobs/run-failed-1/dismiss-failed-attention',
      );
      expect(dismissCall?.body).toEqual({
        expected_failure_event_sequence: 7,
      });
    });

    // Smart polling helper verifies polling activates ONLY for active/cancelling runs
    expect(
      hasActiveOrCancellingRuns([
        { status: 'completed', persisted_status: 'completed' },
        { status: 'failed', persisted_status: 'failed' },
      ]),
    ).toBe(false);
    expect(
      hasActiveOrCancellingRuns([
        { status: 'cancelling', persisted_status: 'cancelling' },
      ]),
    ).toBe(true);
    expect(resolvePrefectUrl(null, 'run-xyz')).toBe(
      'http://127.0.0.1:4200/runs/flow-run/run-xyz',
    );
  });

  it('keeps only the current keyword page mounted and searches across the entire pack', async () => {
    const { fetchMock } = createApiMock({
      initialOfferTodayKeywords: Array.from({ length: 61 }, (_, index) => ({
        id: 'entry-' + index,
        classification_id: 'offertoday:it',
        classification_label: 'Information Technology',
        keyword: 'Term ' + index,
        normalized_keyword: 'term ' + index,
        enabled: true,
        notes: index === 60 ? 'last matching note' : '',
        updated_at: '2026-11-28T09:00:00Z',
      })),
    });
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();
    renderCollectionWorkspace({ initialTab: 'keywords' });
    await screen.findByText('Term 0');
    const table = within(screen.getByRole('table', { name: 'Keyword entries' }));
    expect(table.getAllByRole('switch')).toHaveLength(30);
    expect(table.queryByText('Term 60')).not.toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Next Keywords page' }));
    expect(table.getByText('Term 30')).toBeVisible();
    await user.selectOptions(screen.getByLabelText('Keywords page'), '3');
    expect(table.getAllByRole('switch')).toHaveLength(1);
    expect(table.getByText('Term 60')).toBeVisible();
    const search = screen.getByLabelText('Search keywords');
    fireEvent.change(search, { target: { value: 'matching note' } });
    expect(screen.queryByLabelText('Keywords page')).not.toBeInTheDocument();
    expect(table.getByText('Term 60')).toBeVisible();
    await user.clear(search);
    expect(table.getByText('Term 0')).toBeVisible();
    await user.selectOptions(screen.getByLabelText('Keywords page'), '3');
    await user.click(table.getByRole('button', { name: 'Delete Term 60' }));
    await table.findByText('Term 30');
    expect(screen.getByLabelText('Keywords page')).toHaveValue('2');
  });

  it('does not overwrite the selected add category after a filter change or a background refresh', async () => {
    const { fetchMock, calls } = createApiMock();
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();
    const { queryClient } = renderCollectionWorkspace({ initialTab: 'keywords' });
    await screen.findByText('cloud engineer');
    await user.selectOptions(screen.getByLabelText('Filter keywords by classification'), 'offertoday:it');
    await user.click(screen.getByRole('button', { name: 'Add Keyword' }));
    const category = screen.getByLabelText('New keyword category');
    expect(category).toHaveValue('offertoday:it');
    await user.selectOptions(category, 'offertoday:finance');
    await user.type(screen.getByLabelText('New keyword text'), 'bonds');
    await act(async () => {
      await queryClient.invalidateQueries({ queryKey: ['collection', 'keywords'] });
    });
    expect(category).toHaveValue('offertoday:finance');
    await user.click(screen.getByRole('button', { name: 'Save Keyword' }));
    await screen.findByText('Added keyword "bonds".');
    expect(calls.find((call) => call.url.endsWith('/entries') && call.method === 'POST')?.body)
      .toMatchObject({ classification_id: 'offertoday:finance', keyword: 'bonds' });
  });

  it.each(['edit', 'source'])('discards a late CSV preview after a draft %s change', async (change) => {
    const held = holdFirstResponse('/api/offertoday-keyword-packs/csv/preview');
    const user = userEvent.setup();
    const { queryClient } = renderCollectionWorkspace({ initialTab: 'keywords' });
    await screen.findByText('cloud engineer');
    await user.click(screen.getByRole('button', { name: 'Bulk CSV' }));
    const content = screen.getByLabelText('CSV Content');
    fireEvent.change(content, { target: { value: 'first draft' } });
    await user.click(screen.getByRole('button', { name: 'Preview CSV' }));
    await held.waitUntilHeld();
    if (change === 'source') {
      await user.click(screen.getByRole('button', { name: 'LinkedIn' }));
      await screen.findByText('platform engineer');
      expect(screen.getByRole('button', { name: 'LinkedIn' })).toHaveFocus();
      await user.click(screen.getByRole('button', { name: 'Bulk CSV' }));
      expect(screen.getByLabelText('CSV Content')).toHaveValue('');
    }
    fireEvent.change(screen.getByLabelText('CSV Content'), { target: { value: 'second draft' } });
    await held.finish(queryClient);
    expect(screen.queryByRole('button', { name: 'Confirm CSV Import' })).not.toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Preview CSV' }));
    await screen.findByText('CSV Preview Result');
    expect(screen.getByRole('button', { name: 'Confirm CSV Import' })).toBeEnabled();
    const last = held.calls.filter((call) => call.url.endsWith('/csv/preview')).at(-1);
    expect(last?.url).toContain(change === 'source' ? 'linkedin' : 'offertoday');
    expect(last?.body).toMatchObject({ csv_content: 'second draft' });
  });

  it('shows the actual CSV changes and invalidates approval when the catalog changes', async () => {
    const { fetchMock, calls } = createApiMock();
    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit) => {
      if (!String(input).endsWith('/csv/preview')) return fetchMock(input, init);
      return jsonResponse({
        valid: true, csv_hash: 'hash', confirmation_token: 'token',
        diff: [
          { row: 2, keyword: 'kept term', action: 'unchanged' },
          { row: 3, keyword: 'retired term', action: 'disable', enabled: false },
          ...Array.from({ length: 15 }, (_, index) => ({
            row: index + 4, action: 'add', keyword: 'New term ' + index,
            classification_id: 'offertoday:it', enabled: true,
          })),
        ],
        errors: [], warnings: [{ row: 3, message: 'Last active term' }],
        resulting_enabled_counts: {}, workload_impact: {},
      });
    });
    const user = userEvent.setup();
    const { queryClient } = renderCollectionWorkspace({ initialTab: 'keywords' });
    await screen.findByText('cloud engineer');
    await user.click(screen.getByRole('button', { name: 'Bulk CSV' }));
    fireEvent.change(screen.getByLabelText('CSV Content'), { target: { value: 'sample' } });
    await user.click(screen.getByRole('button', { name: 'Preview CSV' }));
    await screen.findByText(/Changes detected: 16/);
    expect(screen.getByText(/Unchanged: 1/)).toBeVisible();
    expect(screen.getByText('retired term')).toBeVisible();
    expect(screen.queryByText('kept term')).not.toBeInTheDocument();
    expect(screen.getByText(/Last active term/)).toBeVisible();
    expect(screen.getByText('disable')).toBeVisible();
    expect(screen.queryByText('New term 14')).not.toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Next CSV review page' }));
    expect(screen.getByText('New term 14')).toBeVisible();
    const confirm = screen.getByRole('button', { name: 'Confirm CSV Import' });
    expect(confirm).toBeEnabled();
    act(() => {
      queryClient.setQueryData(['collection', 'keywords', 'offertoday'], (old: Record<string, unknown>) => ({
        ...old, catalog_fingerprint: 'new-version',
      }));
    });
    await screen.findByText(/keyword pack changed/i);
    expect(confirm).toBeDisabled();
    expect(calls.some((call) => call.url.endsWith('/csv/confirm'))).toBe(false);
  });

  it('keeps pasted text over late file contents and blocks an expired CSV confirmation', async () => {
    const { fetchMock } = createApiMock();
    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit) => {
      if (!String(input).endsWith('/csv/preview')) return fetchMock(input, init);
      return jsonResponse({
        valid: true, csv_hash: 'hash', confirmation_token: 'token',
        diff: [], errors: [], warnings: [], resulting_enabled_counts: {}, workload_impact: {},
        expires_at: new Date(Date.now() - 60000).toISOString(),
      });
    });
    const user = userEvent.setup();
    renderCollectionWorkspace({ initialTab: 'keywords' });
    await screen.findByText('cloud engineer');
    await user.click(screen.getByRole('button', { name: 'Bulk CSV' }));
    let finish!: (value: string) => void;
    const pending = new Promise<string>((resolve) => { finish = resolve; });
    const file = new File(['first'], 'old.csv', { type: 'text/csv' });
    Object.defineProperty(file, 'text', { value: () => pending });
    await user.upload(screen.getByLabelText('Upload keyword pack CSV'), file);
    const preview = screen.getByRole('button', { name: 'Preview CSV' });
    expect(preview).toBeDisabled();
    const content = screen.getByLabelText('CSV Content');
    fireEvent.change(content, { target: { value: 'pasted' } });
    await act(async () => { finish('old file'); });
    expect(content).toHaveValue('pasted');
    expect(screen.queryByText('old.csv')).not.toBeInTheDocument();
    await user.click(preview);
    await screen.findByText(/preview expired/i);
    expect(screen.getByRole('button', { name: 'Confirm CSV Import' })).toBeDisabled();
  });

  it('supports inline OfferToday & LinkedIn keyword toggle, add, edit, delete, and CSV preview/confirm', async () => {
    const { fetchMock, calls } = createApiMock();
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'keywords' });

    // OfferToday loaded initially with all-categories enabled count badge (no 150 warning)
    expect(await screen.findByText('cloud engineer')).toBeInTheDocument();
    expect(
      screen.getByText('1 enabled (max 150 / category)'),
    ).toBeInTheDocument();

    // Selecting a single category shows per-category X / 150 enabled format
    await user.selectOptions(
      screen.getByLabelText(/Filter keywords by classification/i),
      'offertoday:it',
    );
    expect(screen.getByText('1 / 150 enabled')).toBeInTheDocument();
    await user.selectOptions(
      screen.getByLabelText(/Filter keywords by classification/i),
      'all',
    );

    // Toggle existing keyword switch (PATCH /api/offertoday-keyword-packs/entries/ot-kw-1)
    await user.click(
      screen.getByRole('switch', { name: /Toggle cloud engineer/i }),
    );
    await waitFor(() => {
      expect(
        calls.some(
          (call) =>
            call.method === 'PATCH' &&
            call.url === '/api/offertoday-keyword-packs/entries/ot-kw-1' &&
            (call.body as { enabled?: boolean })?.enabled === false,
        ),
      ).toBe(true);
    });

    // Add Keyword inline (POST /api/offertoday-keyword-packs/entries)
    await user.click(screen.getByRole('button', { name: /Add Keyword/i }));
    await user.type(screen.getByLabelText(/New keyword text/i), 'data engineer');
    await user.type(
      screen.getByLabelText(/New keyword notes/i),
      'High priority HK',
    );
    await user.click(screen.getByRole('button', { name: /Save Keyword/i }));
    expect(await screen.findByText('data engineer')).toBeInTheDocument();
    expect(
      calls.some(
        (call) =>
          call.method === 'POST' &&
          call.url === '/api/offertoday-keyword-packs/entries',
      ),
    ).toBe(true);

    // Edit Keyword inline (PATCH /api/offertoday-keyword-packs/entries/...)
    await user.click(
      screen.getByRole('button', { name: /Edit data engineer/i }),
    );
    const editInput = screen.getByLabelText(/Edit keyword data engineer/i);
    await user.clear(editInput);
    await user.type(editInput, 'senior data engineer');
    await user.click(
      screen.getByRole('button', { name: /Save data engineer/i }),
    );
    expect(await screen.findByText('senior data engineer')).toBeInTheDocument();

    // Delete Keyword inline (DELETE /api/offertoday-keyword-packs/entries/...)
    await user.click(
      screen.getByRole('button', { name: /Delete senior data engineer/i }),
    );
    await waitFor(() => {
      expect(
        screen.queryByText('senior data engineer'),
      ).not.toBeInTheDocument();
    });

    // Switch to LinkedIn keyword packs & run Bulk CSV Download + Preview -> Confirm flow
    await user.click(screen.getByRole('button', { name: /^LinkedIn$/i }));
    expect(await screen.findByText('platform engineer')).toBeInTheDocument();
    expect(
      screen.getByText('1 enabled (max 150 / category)'),
    ).toBeInTheDocument();

    // Live search filtering
    await user.type(screen.getByLabelText(/Search keywords/i), 'nonexistent');
    expect(
      screen.getByText(/No keywords match the current filter/i),
    ).toBeInTheDocument();
    await user.clear(screen.getByLabelText(/Search keywords/i));
    expect(screen.getByText('platform engineer')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /^Download CSV$/i }));
    await waitFor(() => {
      expect(
        calls.some(
          (call) =>
            call.method === 'GET' &&
            call.url === '/api/linkedin-keyword-packs/csv',
        ),
      ).toBe(true);
    });

    await user.click(screen.getByRole('button', { name: /^Bulk CSV$/i }));
    await user.type(
      screen.getByLabelText(/CSV Content/i),
      'classification_id,keyword,enabled,notes\nlinkedin:it,mlops,true,New pack',
    );
    await user.click(screen.getByRole('button', { name: /Preview CSV/i }));
    expect(await screen.findByText(/CSV Preview Result/i)).toBeInTheDocument();
    expect(screen.getByText(/Changes detected: 1/i)).toBeInTheDocument();

    await user.click(
      screen.getByRole('button', { name: /Confirm CSV Import/i }),
    );
    expect(
      await screen.findByText(/CSV import applied: 1 added/i),
    ).toBeInTheDocument();
    expect(
      calls.some(
        (call) =>
          call.method === 'POST' &&
          call.url === '/api/linkedin-keyword-packs/csv/confirm',
      ),
    ).toBe(true);
  }, 30_000);

  it('saves and resets scraper pacing and displays proxy policy (including capabilities fallback)', async () => {
    const { fetchMock, calls } = createApiMock({ proxyPolicyStatus: 404 });
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'pacing' });

    // Canonical Job Boards sources appear in Scraper Pacing & Proxy Policy
    expect(
      await screen.findByLabelText('LinkedIn Min Interval'),
    ).toHaveValue(2);

    // Update LinkedIn detail + listing pacing independently & Save
    const minInput = screen.getByLabelText('LinkedIn Min Interval');
    await user.clear(minInput);
    await user.type(minInput, '3');
    const listingMinInput = screen.getByLabelText(
      'LinkedIn Listing Min Interval',
    );
    await user.clear(listingMinInput);
    await user.type(listingMinInput, '7');
    await user.click(
      screen.getByRole('button', { name: /Save LinkedIn pacing/i }),
    );
    await waitFor(() => {
      const putCall = calls.find(
        (call) =>
          call.method === 'PUT' &&
          call.url === '/api/settings/scraper-pacing/linkedin',
      );
      expect(putCall?.body).toMatchObject({
        interval_min_seconds: 3,
        interval_max_seconds: 5,
        listing_interval_min_seconds: 7,
        listing_interval_max_seconds: 8,
      });
    });

    // Reset LinkedIn pacing
    await user.click(
      screen.getByRole('button', { name: /Reset LinkedIn pacing/i }),
    );
    await waitFor(() => {
      expect(
        calls.some(
          (call) =>
            call.method === 'POST' &&
            call.url === '/api/settings/scraper-pacing/linkedin/reset',
        ),
      ).toBe(true);
    });

    // Proxy Policy fell back to /api/capabilities and shows all routing modes + lease counts
    expect(
      calls.some((call) => call.url === '/api/capabilities'),
    ).toBe(true);
    const jobsdbProxyCard = screen.getByLabelText('JobsDB proxy policy');
    expect(within(jobsdbProxyCard).getByText('Sticky Session')).toBeInTheDocument();
    expect(
      within(jobsdbProxyCard).getAllByText('sticky_session').length,
    ).toBeGreaterThanOrEqual(2);
    expect(within(jobsdbProxyCard).getByText('2')).toBeInTheDocument();

    const linkedinProxyCard = screen.getByLabelText(
      'LinkedIn proxy policy',
    );
    expect(
      within(linkedinProxyCard).getByText('Rotating Request'),
    ).toBeInTheDocument();
    expect(
      within(linkedinProxyCard).getAllByText('rotating_request').length,
    ).toBeGreaterThanOrEqual(2);
    expect(within(linkedinProxyCard).getByText('5')).toBeInTheDocument();

    const offertodayProxyCard = screen.getByLabelText(
      'OfferToday proxy policy',
    );
    expect(
      within(offertodayProxyCard).getByText('Direct / Static Only'),
    ).toBeInTheDocument();
    expect(
      within(offertodayProxyCard).getAllByText('direct_or_static_only').length,
    ).toBeGreaterThanOrEqual(2);
  }, 30_000);

  it('preserves unsaved fields through a refresh and saves each source independently', async () => {
    const { fetchMock } = createApiMock();
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();
    const { queryClient } = renderCollectionWorkspace({ initialTab: 'pacing' });
    const min = await screen.findByLabelText('JobsDB Min Interval');
    const max = screen.getByLabelText('JobsDB Max Interval');
    const second = screen.getByLabelText('LinkedIn Min Interval');
    const budget = screen.getByLabelText('Global Browser Worker Budget');
    for (const [input, value] of [[min, '2'], [second, '1'], [budget, '7']] as const) {
      await user.clear(input);
      await user.type(input, value);
    }
    const refresh = (maximum: number) => {
      act(() => {
        queryClient.setQueryData<ScraperPacingSettingsListResponse>(
          ['collection', 'scraper-pacing'],
          (prev) => prev && ({
            ...prev,
            global_browser_worker_budget: 11,
            items: prev.items.map((item) => ({
              ...item,
              interval_min_seconds: 3,
              interval_max_seconds: maximum,
            })),
          }),
        );
      });
    };
    refresh(8);
    await waitFor(() => expect(max).toHaveValue(8));
    expect(min).toHaveValue(2);
    expect(second).toHaveValue(1);
    expect(budget).toHaveValue(7);
    await user.click(screen.getByRole('button', { name: /Save JobsDB pacing/i }));
    await screen.findByText('Pacing saved.');
    refresh(9);
    await waitFor(() => expect(max).toHaveValue(9));
    expect(min).toHaveValue(3);
    expect(second).toHaveValue(1);
    expect(budget).toHaveValue(7);
  });

  it('refreshes a clean schedule but preserves a draft until the sheet closes', async () => {
    const { fetchMock } = createApiMock();
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();
    const { queryClient } = renderCollectionWorkspace({ initialTab: 'automations' });
    await user.click(await screen.findByRole('button', { name: /^Edit$/i }));
    const name = await screen.findByDisplayValue('Saved sweep');
    const refresh = (label: string) => {
      act(() => {
        queryClient.setQueryData(['collection', 'automation', 'auto-1'], makeAutomationDetail(label));
      });
    };
    refresh('Updated sweep');
    await waitFor(() => expect(name).toHaveValue('Updated sweep'));
    await user.clear(name);
    await user.type(name, 'Draft sweep');
    refresh('External edit');
    const dialog = within(screen.getByRole('dialog'));
    await user.click(dialog.getByLabelText(/Schedule Name/i));
    expect(name).toHaveValue('Draft sweep');
    await user.click(dialog.getByRole('button', { name: /^Cancel$/i }));
    await user.click(await screen.findByRole('button', { name: /^Edit$/i }));
    await screen.findByDisplayValue('Saved sweep');
  });

  it('applies polite anti-rate-limit pacing presets for all sources and per source', async () => {
    const { fetchMock, calls } = createApiMock();
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'pacing' });

    expect(
      await screen.findByLabelText('JobsDB Min Interval'),
    ).toHaveValue(1);

    // Apply Polite Preset across all 5 sources
    await user.click(
      screen.getByRole('button', {
        name: /Apply Polite Preset \(All Sources\)/i,
      }),
    );

    await waitFor(() => {
      expect(
        calls.some(
          (call) =>
            call.method === 'POST' &&
            call.url === '/api/settings/scraper-pacing/polite-preset',
        ),
      ).toBe(true);
    });

    expect(
      await screen.findByText('Polite anti-rate-limit preset applied.'),
    ).toBeInTheDocument();
    expect(screen.getByLabelText('JobsDB Min Interval')).toHaveValue(4);
    expect(screen.getByLabelText('JobsDB Max Interval')).toHaveValue(8);
    expect(screen.getByLabelText('JobsDB Burst Size')).toHaveValue(10);
    expect(screen.getByLabelText('JobsDB Burst Pause')).toHaveValue(60);
    expect(screen.getByLabelText('JobsDB Listing Min Interval')).toHaveValue(
      15,
    );
    expect(screen.getByLabelText('JobsDB Listing Max Interval')).toHaveValue(
      25,
    );
    expect(screen.getByLabelText('JobsDB Listing Burst Size')).toHaveValue(5);
    expect(screen.getByLabelText('JobsDB Listing Burst Pause')).toHaveValue(60);
    expect(screen.getByLabelText('LinkedIn Min Interval')).toHaveValue(5);
    expect(screen.getByLabelText('LinkedIn Max Interval')).toHaveValue(10);
    expect(screen.getByLabelText('LinkedIn Burst Size')).toHaveValue(8);
    expect(screen.getByLabelText('LinkedIn Burst Pause')).toHaveValue(90);
    expect(screen.getByLabelText('OfferToday Min Interval')).toHaveValue(2.5);
    expect(screen.getByLabelText('OfferToday Max Interval')).toHaveValue(5);

    // Reset CTgoodjobs back to defaults, then apply per-source Polite Preset
    await user.click(
      screen.getByRole('button', { name: /Reset CTgoodjobs pacing/i }),
    );
    await waitFor(() => {
      expect(screen.getByLabelText('CTgoodjobs Min Interval')).toHaveValue(1);
    });

    await user.click(
      screen.getByRole('button', { name: /Polite Preset for CTgoodjobs/i }),
    );
    await waitFor(() => {
      expect(
        calls.some(
          (call) =>
            call.method === 'POST' &&
            call.url ===
              '/api/settings/scraper-pacing/ctgoodjobs/polite-preset',
        ),
      ).toBe(true);
    });
    expect(screen.getByLabelText('CTgoodjobs Min Interval')).toHaveValue(3.5);
    expect(screen.getByLabelText('CTgoodjobs Max Interval')).toHaveValue(7);
    expect(screen.getByLabelText('CTgoodjobs Burst Size')).toHaveValue(12);
    expect(screen.getByLabelText('CTgoodjobs Burst Pause')).toHaveValue(60);
    const ctCard = screen.getByLabelText('CTgoodjobs pacing settings');
    expect(
      within(ctCard).getByText('Polite anti-rate-limit preset applied.'),
    ).toBeInTheDocument();
  }, 60_000);

  it('shows Host Helper offline setup commands and disabled browser toolbar when local helper is unreachable', async () => {
    const { fetchMock, calls } = createApiMock({ helperOnline: false });
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'runs' });

    // Completed run selected initially -> MUST NOT probe helper /health
    await screen.findByRole('link', { name: /Open in Prefect UI/i });
    expect(
      calls.some((call) => call.url === `${MANUAL_ACTION_HELPER_URL}/health`),
    ).toBe(false);

    // Select manual_action_required run -> probes /health and renders Helper Offline cleanly without error alert
    await user.click(
      screen.getByRole('button', { name: /JobsDB.*Manual Action Required/i }),
    );

    expect(await screen.findByText('Helper Offline')).toBeInTheDocument();
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    expect(
      screen.getByText(MANUAL_ACTION_HELPER_COMMANDS.windows),
    ).toBeInTheDocument();
    expect(
      screen.getByText(MANUAL_ACTION_HELPER_COMMANDS.unix),
    ).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: /Copy Windows helper command/i }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: /Copy macOS\/Linux helper command/i }),
    ).toBeInTheDocument();

    // Visible-browser buttons disabled while offline
    expect(
      screen.getByRole('button', { name: /Open Verification Browser/i }),
    ).toBeDisabled();
    expect(
      screen.getByRole('button', { name: /Verify Browser Ready/i }),
    ).toBeDisabled();
    expect(
      screen.getByRole('button', { name: /Close Browser Windows/i }),
    ).toBeDisabled();

    // Recheck Helper probes /health again
    const beforeHealthCount = calls.filter(
      (call) => call.url === `${MANUAL_ACTION_HELPER_URL}/health`,
    ).length;
    await user.click(screen.getByRole('button', { name: /Recheck Helper/i }));
    await waitFor(() => {
      const afterHealthCount = calls.filter(
        (call) => call.url === `${MANUAL_ACTION_HELPER_URL}/health`,
      ).length;
      expect(afterHealthCount).toBeGreaterThan(beforeHealthCount);
    });
  });

  it.each([true, false])('shows one source recovery owner and retains the other runs (waiting=%s)', async (waiting) => {
    const { fetchMock } = createApiMock({ helperOnline: true });
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const resp = await fetchMock(input, init);
      if (String(input) !== '/api/crawl-jobs/tasks/run-manual-1') return resp;
      const payload = (await resp.json()) as Record<string, unknown>;
      return jsonResponse({
        ...payload,
        manual_action_guidance: {
          ...(payload.manual_action_guidance as Record<string, unknown>),
          source_wait: waiting, source_hold_owner: waiting ? 'run-owner' : 'run-manual-1',
          event_sequence: 13, deferred_schedules: 2, pause_kind: waiting ? 'sibling' : 'attachment',
        },
      });
    }));
    const user = userEvent.setup();
    renderCollectionWorkspace({ initialTab: 'runs' });
    await screen.findByRole('link', { name: /Open in Prefect UI/i });
    await user.click(screen.getByRole('button', { name: /JobsDB.*Manual Action Required/i }));
    if (waiting) {
      expect(await screen.findByRole('button', { name: 'View verification run' })).toBeInTheDocument();
      expect(screen.queryByRole('button', { name: /Open Verification Browser/i })).not.toBeInTheDocument();
      expect(screen.queryByLabelText('Resume Strategy')).not.toBeInTheDocument();
    } else {
      expect(await screen.findByText(/Checkpoints do not expire.*once each: 2/i)).toBeInTheDocument();
      expect(screen.getByText(/lost its connection to the verification browser/i)).toBeInTheDocument();
      expect(await screen.findByText(/Helper predates recovery diagnostics/i)).toBeInTheDocument();
    }
  });

  it('supports Host Helper connected flow: Open Verification Browser -> auto-select reuse_open_browser -> Verify Browser Ready -> Resume with Strategy & Close Browser Windows', async () => {
    const { fetchMock, calls } = createApiMock({ helperOnline: true });
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'runs' });

    await screen.findByRole('link', { name: /Open in Prefect UI/i });
    await user.click(
      screen.getByRole('button', { name: /JobsDB.*Manual Action Required/i }),
    );

    // Helper Connected badge shown, offline setup box hidden
    expect(await screen.findByText('Helper Connected')).toBeInTheDocument();
    expect(
      screen.queryByText(MANUAL_ACTION_HELPER_COMMANDS.windows),
    ).not.toBeInTheDocument();

    // Initial Resume Strategy is fresh_profile
    const strategySelect = screen.getByLabelText('Resume Strategy');
    expect(strategySelect).toHaveValue('fresh_profile');

    // Step 1: Open Verification Browser -> auto-selects reuse_open_browser
    await user.click(
      screen.getByRole('button', { name: /Open Verification Browser/i }),
    );
    expect(
      await screen.findByText(
        'Verification browser opened — complete verification in the browser window, then click Resume.',
      ),
    ).toBeInTheDocument();
    expect(strategySelect).toHaveValue('reuse_open_browser');
    expect(
      calls.some(
        (call) =>
          call.method === 'POST' &&
          call.url ===
            `${MANUAL_ACTION_HELPER_URL}/manual-actions/open-browser` &&
          (call.body as { crawl_job_id?: string })?.crawl_job_id ===
            'run-manual-1',
      ),
    ).toBe(true);

    // Step 2: Verify Browser Ready -> confirms live session
    await user.click(
      screen.getByRole('button', { name: /Verify Browser Ready/i }),
    );
    expect(
      await screen.findByText(
        /Verification browser session is live and ready to reuse/i,
      ),
    ).toBeInTheDocument();
    expect(
      calls.some(
        (call) =>
          call.method === 'POST' &&
          call.url ===
            `${MANUAL_ACTION_HELPER_URL}/manual-actions/reuse-status` &&
          (call.body as { crawl_job_id?: string })?.crawl_job_id ===
            'run-manual-1',
      ),
    ).toBe(true);

    // Step 3: Resume with Strategy sends reuse_open_browser
    await user.click(
      screen.getByRole('button', { name: /Resume with Strategy/i }),
    );
    await waitFor(() => {
      const resumeCall = calls.find(
        (call) =>
          call.method === 'POST' &&
          call.url === '/api/crawl-jobs/run-manual-1/resume',
      );
      expect(resumeCall?.body).toEqual({ strategy: 'reuse_open_browser' });
    });

    // Close Browser Windows cleans up and switches strategy back to fresh_profile
    await user.click(
      screen.getByRole('button', { name: /Close Browser Windows/i }),
    );
    expect(
      await screen.findByText(
        /Closed 1 automation browser window — ready for Fresh Browser Profile/i,
      ),
    ).toBeInTheDocument();
    expect(strategySelect).toHaveValue('fresh_profile');
    expect(
      calls.some(
        (call) =>
          call.method === 'POST' &&
          call.url ===
            `${MANUAL_ACTION_HELPER_URL}/manual-actions/close-profile-windows` &&
          (call.body as { crawl_job_id?: string })?.crawl_job_id ===
            'run-manual-1',
      ),
    ).toBe(true);
  });

  it('enforces safe source defaults, dispatching status, LinkedIn headless-only mode, edit detail error gating, cancel error handling, empty resume strategies, 8-col CSV placeholder, and pacing bounds', async () => {
    // 1. Source defaults & dispatching status
    const bySource = Object.fromEntries(
      ACTIVE_SOURCES.map((src) => [src.value, src]),
    );
    expect(bySource.jobsdb.defaultPageDepth).toBe(3);
    expect(bySource.jobsdb.defaultRunPageCap).toBe(500);
    expect(bySource.jobstreet_sg.defaultRunPageCap).toBe(500);
    expect(bySource.ctgoodjobs.defaultRunPageCap).toBe(500);
    expect(bySource.offertoday.defaultRunPageCap).toBe(300);
    expect(bySource.linkedin.defaultRunPageCap).toBe(1500);
    expect(bySource.linkedin.supportedCrawlModes).toEqual(['headless']);
    expect(bySource.jobsdb.supportedCrawlModes).toEqual(['headless', 'headed']);
    expect(isActiveOrCancellingStatus('dispatching')).toBe(true);
    expect(getStatusBadgeVariant('dispatching')).toBe('default');

    // 2. LinkedIn AutomationSheet hides headed option + edit detail error disables Review Schedule + Active Run Cancel catches error
    const user = userEvent.setup();
    const { fetchMock: baseMock, calls } = createApiMock();
    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method ?? 'GET').toUpperCase();
        if (url === '/api/crawl-jobs/run-active-1/cancel' && method === 'POST') {
          return jsonResponse(
            { detail: { message: 'Cancel rejected by worker' } },
            { status: 409 },
          );
        }
        if (url === '/api/automations/auto-1' && method === 'GET') {
          return jsonResponse(
            { detail: { message: 'Failed to load automation detail' } },
            { status: 500 },
          );
        }
        if (url === '/api/crawl-jobs/tasks/run-manual-1' && method === 'GET') {
          const resp = await baseMock(input, init);
          const payload = (await resp.json()) as Record<string, unknown>;
          return jsonResponse({
            ...payload,
            actions: [
              { action: 'cancel', enabled: true },
              { action: 'resume_manual_action', enabled: false },
            ],
            manual_action_guidance: {
              ...(payload.manual_action_guidance as Record<string, unknown>),
              resume_strategies: [],
            },
          });
        }
        return baseMock(input, init);
      }),
    );

    renderCollectionWorkspace({ initialTab: 'automations' });
    await screen.findByText(/Morning jobsdb sweep/i);

    // Active run Cancel catches error cleanly into alert banner
    const activeSection = screen.getByRole('region', { name: /Active Runs/i });
    await user.click(
      within(activeSection).getByRole('button', { name: /^Cancel$/i }),
    );
    expect(
      await screen.findByText(/Cancel rejected by worker/i),
    ).toBeInTheDocument();

    // Edit mode detail error surfaces alert & disables Review Schedule
    await user.click(screen.getByRole('button', { name: /^Edit$/i }));
    const editDialog = await screen.findByRole('dialog');
    expect(
      await within(editDialog).findByText(/Failed to load automation detail/i),
    ).toBeInTheDocument();
    expect(
      within(editDialog).getByRole('button', { name: /Review Schedule/i }),
    ).toBeDisabled();
    await user.click(within(editDialog).getByRole('button', { name: /^Cancel$/i }));

    // Switch to LinkedIn -> Run Once hides Headed option and shows polite headless helper note
    await user.click(screen.getByRole('button', { name: /LinkedIn/i }));
    await user.click(screen.getByRole('button', { name: /Run Once/i }));
    const liDialog = await screen.findByRole('dialog');
    const browserModeSelect = within(liDialog).getByLabelText('Browser Mode');
    expect(
      within(browserModeSelect).queryByRole('option', { name: 'Headed' }),
    ).not.toBeInTheDocument();
    expect(
      within(liDialog).getByText(/uses polite headless crawling/i),
    ).toBeInTheDocument();
    await user.click(within(liDialog).getByRole('button', { name: /^Cancel$/i }));

    // Runs tab: empty resume_strategies & disabled resume_manual_action gates Resume with Strategy
    await user.click(screen.getByRole('tab', { name: /Crawl Runs/i }));
    await screen.findByRole('link', { name: /Open in Prefect UI/i });
    await user.click(
      screen.getByRole('button', { name: /JobsDB.*Manual Action Required/i }),
    );
    await waitFor(() => {
      expect(
        screen.getByRole('button', { name: /Resume with Strategy/i }),
      ).toBeDisabled();
    });

    // Keywords tab: CSV textarea uses exact 8-column header placeholder
    await user.click(screen.getByRole('tab', { name: /Keywords/i }));
    await screen.findByText('cloud engineer');
    await user.click(screen.getByRole('button', { name: /^Bulk CSV$/i }));
    expect(screen.getByLabelText('CSV Content')).toHaveAttribute(
      'placeholder',
      'classification_id,classification_label,keyword,enabled,notes,last_new_job_ids,last_duplicate_rate,last_run_at',
    );

    // Pacing tab: rejects blank & out-of-bounds values without sending PUT
    await user.click(screen.getByRole('tab', { name: /Pacing & Proxy/i }));
    const minInput = await screen.findByLabelText('JobsDB Min Interval');
    const jobsdbCard = minInput.closest('[aria-label="JobsDB pacing settings"]')!;
    const putCountBefore = calls.filter(
      (c) => c.method === 'PUT' && c.url.includes('/scraper-pacing/'),
    ).length;

    await user.clear(minInput);
    await user.click(
      within(jobsdbCard as HTMLElement).getByRole('button', {
        name: /Save JobsDB pacing/i,
      }),
    );
    expect(
      await within(jobsdbCard as HTMLElement).findByText(
        /All pacing fields are required/i,
      ),
    ).toBeInTheDocument();

    await user.type(minInput, '0.05');
    await user.click(
      within(jobsdbCard as HTMLElement).getByRole('button', {
        name: /Save JobsDB pacing/i,
      }),
    );
    expect(
      await within(jobsdbCard as HTMLElement).findByText(
        /between 0\.1 and 60 seconds/i,
      ),
    ).toBeInTheDocument();

    const burstSizeInput = screen.getByLabelText('JobsDB Burst Size');
    await user.clear(minInput);
    await user.type(minInput, '1');
    await user.clear(burstSizeInput);
    await user.type(burstSizeInput, '1500');
    await user.click(
      within(jobsdbCard as HTMLElement).getByRole('button', {
        name: /Save JobsDB pacing/i,
      }),
    );
    expect(
      await within(jobsdbCard as HTMLElement).findByText(
        /between 1 and 1000/i,
      ),
    ).toBeInTheDocument();

    expect(
      calls.filter(
        (c) => c.method === 'PUT' && c.url.includes('/scraper-pacing/'),
      ).length,
    ).toBe(putCountBefore);
  }, 60_000);

  it('supports independent listing/detail concurrency (1-10), non-blocking >4 caution banner, validation, and preset/reset restore to 1', async () => {
    const { fetchMock, calls } = createApiMock();
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'pacing' });

    const listingWorkersInput = await screen.findByLabelText(
      'JobsDB Listing Concurrency',
    );
    const detailWorkersInput = screen.getByLabelText(
      'JobsDB Detail Concurrency',
    );
    const jobsdbCard = screen.getByLabelText('JobsDB pacing settings');

    expect(listingWorkersInput).toHaveValue(1);
    expect(detailWorkersInput).toHaveValue(1);
    expect(
      within(jobsdbCard).queryByLabelText('JobsDB high concurrency warning'),
    ).not.toBeInTheDocument();

    // Setting > 4 shows non-blocking inline RAM + direct-IP warning and still allows saving
    await user.clear(listingWorkersInput);
    await user.type(listingWorkersInput, '3');
    await user.clear(detailWorkersInput);
    await user.type(detailWorkersInput, '6');

    const warningBanner = within(jobsdbCard).getByLabelText(
      'JobsDB high concurrency warning',
    );
    expect(warningBanner).toHaveTextContent(/6 isolated workers/i);
    expect(warningBanner).toHaveTextContent(/1800 MB RAM/i);
    expect(warningBanner).toHaveTextContent(/Non-blocking/i);

    await user.click(
      within(jobsdbCard).getByRole('button', { name: /Save JobsDB pacing/i }),
    );
    await waitFor(() => {
      const putCall = calls.find(
        (c) =>
          c.method === 'PUT' &&
          c.url === '/api/settings/scraper-pacing/jobsdb',
      );
      expect(putCall?.body).toMatchObject({
        listing_concurrency: 3,
        detail_concurrency: 6,
      });
    });

    // Out-of-bounds concurrency (0 or 11) is rejected client-side without sending PUT
    const putCountBeforeInvalid = calls.filter(
      (c) => c.method === 'PUT' && c.url === '/api/settings/scraper-pacing/jobsdb',
    ).length;

    await user.clear(detailWorkersInput);
    await user.type(detailWorkersInput, '11');
    await user.click(
      within(jobsdbCard).getByRole('button', { name: /Save JobsDB pacing/i }),
    );
    expect(
      await within(jobsdbCard).findByText(
        /Detail concurrency must be a whole number between 1 and 10/i,
      ),
    ).toBeInTheDocument();

    await user.clear(detailWorkersInput);
    await user.type(detailWorkersInput, '6');
    await user.clear(listingWorkersInput);
    await user.type(listingWorkersInput, '0');
    await user.click(
      within(jobsdbCard).getByRole('button', { name: /Save JobsDB pacing/i }),
    );
    expect(
      await within(jobsdbCard).findByText(
        /Listing concurrency must be a whole number between 1 and 10/i,
      ),
    ).toBeInTheDocument();

    expect(
      calls.filter(
        (c) => c.method === 'PUT' && c.url === '/api/settings/scraper-pacing/jobsdb',
      ).length,
    ).toBe(putCountBeforeInvalid);

    // Polite Preset restores both concurrencies to 1 and clears >4 warning
    await user.click(
      within(jobsdbCard).getByRole('button', {
        name: /Polite Preset for JobsDB/i,
      }),
    );
    await waitFor(() => {
      expect(listingWorkersInput).toHaveValue(1);
      expect(detailWorkersInput).toHaveValue(1);
    });
    expect(
      within(jobsdbCard).queryByLabelText('JobsDB high concurrency warning'),
    ).not.toBeInTheDocument();

    // Bump again, save, and verify Reset also restores both concurrencies to 1
    await user.clear(listingWorkersInput);
    await user.type(listingWorkersInput, '4');
    await user.clear(detailWorkersInput);
    await user.type(detailWorkersInput, '5');
    await user.click(
      within(jobsdbCard).getByRole('button', { name: /Save JobsDB pacing/i }),
    );
    await waitFor(() => {
      expect(
        calls.filter(
          (c) =>
            c.method === 'PUT' &&
            c.url === '/api/settings/scraper-pacing/jobsdb',
        ).length,
      ).toBe(putCountBeforeInvalid + 1);
    });

    await user.click(
      within(jobsdbCard).getByRole('button', { name: /Reset JobsDB pacing/i }),
    );
    await waitFor(() => {
      expect(listingWorkersInput).toHaveValue(1);
      expect(detailWorkersInput).toHaveValue(1);
    });
  }, 60_000);

  it('supports multi-window Host Helper verification recovery when worker_count > 1', async () => {
    const { fetchMock, calls } = createApiMock({
      helperOnline: true,
      manualWorkerCount: 3,
    });
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'runs' });

    await screen.findByRole('link', { name: /Open in Prefect UI/i });
    await user.click(
      screen.getByRole('button', { name: /JobsDB.*Manual Action Required/i }),
    );

    expect(await screen.findByText('3 Isolated Workers')).toBeInTheDocument();
    expect(await screen.findByText('Helper Connected')).toBeInTheDocument();

    // Multi-window Open Verification Browser button includes window count & sends worker_count: 3
    const openBtn = screen.getByRole('button', {
      name: /Open Verification Browser \(3 windows\)/i,
    });
    await user.click(openBtn);

    expect(
      await screen.findByText(
        /Opened 3\/3 isolated verification browser windows/i,
      ),
    ).toBeInTheDocument();
    expect(
      calls.some(
        (call) =>
          call.method === 'POST' &&
          call.url ===
            `${MANUAL_ACTION_HELPER_URL}/manual-actions/open-browser` &&
          (call.body as { crawl_job_id?: string; worker_count?: number })
            ?.crawl_job_id === 'run-manual-1' &&
          (call.body as { worker_count?: number })?.worker_count === 3,
      ),
    ).toBe(true);

    // Verify Browser Ready sends worker_count: 3 and renders ready/requested count
    await user.click(
      screen.getByRole('button', { name: /Verify Browser Ready/i }),
    );
    expect(
      await screen.findByText(
        '3/3 isolated verification browser sessions are live and ready to reuse.',
      ),
    ).toBeInTheDocument();
    expect(
      calls.some(
        (call) =>
          call.method === 'POST' &&
          call.url ===
            `${MANUAL_ACTION_HELPER_URL}/manual-actions/reuse-status` &&
          (call.body as { worker_count?: number })?.worker_count === 3,
      ),
    ).toBe(true);

    // Close Browser Windows closes all 3 windows cleanly
    await user.click(
      screen.getByRole('button', { name: /Close Browser Windows/i }),
    );
    expect(
      await screen.findByText(
        /Closed 3 automation browser windows — ready for Fresh Browser Profile/i,
      ),
    ).toBeInTheDocument();
  });

  it('supports Multi-Source Launch dialog: Select All Backlogged Sources, mixed preview, dispatch ready plans, and partial-skip summary with Inspect Run', async () => {
    const { fetchMock, calls } = createApiMock({
      initialBrowserBudget: 6,
      activeBrowserWorkers: 2,
      queuedBrowserWorkers: 1,
    });
    vi.stubGlobal('fetch', fetchMock);
    const onTabChange = vi.fn();
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'automations', onTabChange });
    expect(await screen.findByText('Morning jobsdb sweep')).toBeInTheDocument();

    // Open Multi-Source Launch dialog from Automations header
    await user.click(
      screen.getByRole('button', { name: /Multi-Source Launch/i }),
    );
    const dialog = await screen.findByRole('dialog');
    expect(
      await within(dialog).findByText('120 pending'),
    ).toBeInTheDocument();
    expect(within(dialog).getByText('Active: 2 / 6')).toBeInTheDocument();
    expect(within(dialog).getByText('Queued: 1')).toBeInTheDocument();
    expect(within(dialog).getByText('HTTP-only (0 slots)')).toBeInTheDocument();

    // LinkedIn Crawl Mode is constrained to headless only
    const linkedinModeSelect = within(dialog).getByLabelText(
      'LinkedIn Jobs Crawl Mode',
    );
    expect(
      within(linkedinModeSelect).queryByRole('option', { name: 'Headed' }),
    ).not.toBeInTheDocument();

    // 1-click Select All Backlogged Sources selects pending > 0 without conflict
    await user.click(
      within(dialog).getByRole('button', {
        name: /Select All Backlogged Sources/i,
      }),
    );
    expect(within(dialog).getByLabelText('Select JobsDB')).toBeChecked();
    expect(within(dialog).getByLabelText('Select OfferToday')).toBeChecked();
    expect(within(dialog).getByLabelText('Select LinkedIn Jobs')).toBeChecked();
    expect(
      within(dialog).getByLabelText('Select JobStreet SG'),
    ).not.toBeChecked();
    expect(
      within(dialog).getByLabelText('Select CTgoodjobs'),
    ).not.toBeChecked();

    // Also include conflicted JobStreet SG and empty CTgoodjobs + cap JobsDB to 50
    await user.click(within(dialog).getByLabelText('Select JobStreet SG'));
    await user.click(within(dialog).getByLabelText('Select CTgoodjobs'));
    await user.type(within(dialog).getByLabelText('JobsDB Detail Cap'), '50');

    // Preview Launch Plans -> mixed ready / skipped_conflict / skipped_empty
    await user.click(
      within(dialog).getByRole('button', { name: /Preview Launch Plans/i }),
    );
    const previewSection = await within(dialog).findByLabelText(
      'Multi-Source Launch Preview Results',
    );
    expect(within(previewSection).getByText('3 ready')).toBeInTheDocument();
    expect(within(previewSection).getByText('2 skipped')).toBeInTheDocument();
    expect(
      within(previewSection).getByText('Total Browser Slots Requested: 5'),
    ).toBeInTheDocument();
    expect(
      within(previewSection).getByText(/Extra workers will queue/i),
    ).toBeInTheDocument();
    expect(
      within(previewSection).getByText('Skipped: Active Run'),
    ).toBeInTheDocument();
    expect(
      within(previewSection).getByText('Skipped: Empty Backlog'),
    ).toBeInTheDocument();
    expect(
      within(previewSection).getAllByText('Ready').length,
    ).toBe(3);

    const previewCall = calls.find(
      (c) =>
        c.method === 'POST' &&
        c.url === '/api/dispatch-plans/multi-source/preview',
    );
    expect(previewCall?.body).toMatchObject({
      phase: 'detail',
      sources: expect.arrayContaining([
        expect.objectContaining({
          source_site: 'jobsdb',
          detail_run_cap: 50,
        }),
      ]),
    });

    // Dispatch Ready Plans -> sends ONLY ready items & shows partial-skip summary
    await user.click(
      within(dialog).getByRole('button', { name: /Dispatch Ready Plans/i }),
    );
    const summarySection = await within(dialog).findByLabelText(
      'Multi-Source Launch Dispatch Summary',
    );
    expect(
      within(summarySection).getByText('Dispatched: 2'),
    ).toBeInTheDocument();
    expect(within(summarySection).getByText('Skipped: 1')).toBeInTheDocument();
    expect(within(summarySection).getByText('Failed: 0')).toBeInTheDocument();
    expect(
      within(summarySection).getByText('Skipped: Active Run'),
    ).toBeInTheDocument();

    const dispatchCall = calls.find(
      (c) =>
        c.method === 'POST' &&
        c.url === '/api/dispatch-plans/multi-source/dispatch',
    );
    expect(dispatchCall?.body).toEqual({
      items: [
        {
          source_site: 'jobsdb',
          plan_id: 'ms-plan-jobsdb',
          confirmation_token: 'ms-token-jobsdb',
          expected_plan_fingerprint: 'ms-fp-jobsdb',
        },
        {
          source_site: 'offertoday',
          plan_id: 'ms-plan-offertoday',
          confirmation_token: 'ms-token-offertoday',
          expected_plan_fingerprint: 'ms-fp-offertoday',
        },
        {
          source_site: 'linkedin',
          plan_id: 'ms-plan-linkedin',
          confirmation_token: 'ms-token-linkedin',
          expected_plan_fingerprint: 'ms-fp-linkedin',
        },
      ],
    });

    // Clicking Inspect Run switches to Crawl Runs tab
    const inspectButtons = within(summarySection).getAllByRole('button', {
      name: /Inspect Run/i,
    });
    await user.click(inspectButtons[0]);
    expect(onTabChange).toHaveBeenCalledWith('runs');
  });

  it('keeps an unconfirmed launch inspectable and clears its warning when a worker takes over', async () => {
    const options = { unconfirmedRun: true };
    const { fetchMock, calls } = createApiMock(options);
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();
    const { unmount } = renderCollectionWorkspace({ initialTab: 'automations' });
    await user.click(await screen.findByRole('button', { name: /Multi-Source Launch/i }));
    const dialog = within(await screen.findByRole('dialog'));
    await user.click(await dialog.findByLabelText('Select LinkedIn Jobs'));
    await user.click(dialog.getByRole('button', { name: /Preview Launch Plans/i }));
    await dialog.findByLabelText('Multi-Source Launch Preview Results');
    await user.click(dialog.getByRole('button', { name: /Dispatch Ready Plans/i }));
    const summary = within(await dialog.findByLabelText('Multi-Source Launch Dispatch Summary'));
    expect(summary.getByText('Unconfirmed: 1')).toBeInTheDocument();
    expect(summary.getByText('Dispatched: 0')).toBeInTheDocument();
    expect(summary.getByText(/Check this run before/)).toBeInTheDocument();
    expect(summary.getByRole('button', { name: /Inspect Run/i })).toBeEnabled();
    unmount();

    const { queryClient } = renderCollectionWorkspace({ initialTab: 'runs' });
    expect(await screen.findByText(/Prefect has not confirmed this run/)).toBeInTheDocument();
    expect(calls.some((call) => call.url === '/api/crawl-jobs/run-1')).toBe(false);
    options.unconfirmedRun = false;
    await queryClient.invalidateQueries();
    await waitFor(() => {
      expect(screen.queryByText(/Prefect has not confirmed this run/)).not.toBeInTheDocument();
    });
    expect(await screen.findByRole('link', { name: /Open in Prefect UI/i })).toBeInTheDocument();
  });

  it('displays Global Browser Worker Budget card, validates bounds, and updates budget via PUT', async () => {
    const { fetchMock, calls } = createApiMock({
      initialBrowserBudget: 6,
      activeBrowserWorkers: 3,
      queuedBrowserWorkers: 2,
    });
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'pacing' });

    const budgetCard = await screen.findByLabelText(
      'Global Browser Worker Budget settings',
    );
    expect(await within(budgetCard).findByText('Active: 3 / 6')).toBeInTheDocument();
    expect(within(budgetCard).getByText('Queued: 2')).toBeInTheDocument();

    const budgetInput = within(budgetCard).getByLabelText(
      'Global Browser Worker Budget',
    );
    expect(budgetInput).toHaveValue(6);

    // Rejects out-of-range value (>16) client-side without PUT
    await user.clear(budgetInput);
    await user.type(budgetInput, '20');
    await user.click(
      within(budgetCard).getByRole('button', {
        name: /Save Global Browser Worker Budget/i,
      }),
    );
    expect(
      await within(budgetCard).findByText(/between 1 and 16/i),
    ).toBeInTheDocument();
    expect(
      calls.some(
        (c) =>
          c.method === 'PUT' &&
          c.url === '/api/settings/scraper-pacing/browser-budget',
      ),
    ).toBe(false);

    // Valid budget update sends PUT and refreshes live Active/Budget readout
    await user.clear(budgetInput);
    await user.type(budgetInput, '10');
    await user.click(
      within(budgetCard).getByRole('button', {
        name: /Save Global Browser Worker Budget/i,
      }),
    );

    await waitFor(() => {
      const budgetCall = calls.find(
        (c) =>
          c.method === 'PUT' &&
          c.url === '/api/settings/scraper-pacing/browser-budget',
      );
      expect(budgetCall?.body).toEqual({ global_browser_worker_budget: 10 });
    });
    expect(
      await within(budgetCard).findByText(/Global Browser Worker Budget saved/i),
    ).toBeInTheDocument();
    expect(
      await within(budgetCard).findByText('Active: 3 / 10'),
    ).toBeInTheDocument();
  });

  it('applies Balanced Presets (global and per-source) and toggles Lightweight Page Mode for browser sources only', async () => {
    expect(isBrowserBackedSource('jobsdb')).toBe(true);
    expect(isBrowserBackedSource('linkedin')).toBe(false);

    const { fetchMock, calls } = createApiMock();
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'pacing' });

    const jobsdbCard = await screen.findByLabelText('JobsDB pacing settings');
    const linkedinCard = screen.getByLabelText('LinkedIn pacing settings');

    // Lightweight Page Mode switch is visible for JobsDB and hidden for HTTP-only LinkedIn
    const lightweightSwitch = within(jobsdbCard).getByRole('switch', {
      name: /JobsDB Lightweight Page Mode/i,
    });
    expect(lightweightSwitch).toHaveAttribute('aria-checked', 'false');
    expect(
      within(linkedinCard).queryByRole('switch', {
        name: /Lightweight Page Mode/i,
      }),
    ).not.toBeInTheDocument();
    expect(within(linkedinCard).getByText('HTTP-only (N/A)')).toBeInTheDocument();

    // Toggle Lightweight Page Mode on for JobsDB and Save
    await user.click(lightweightSwitch);
    expect(lightweightSwitch).toHaveAttribute('aria-checked', 'true');
    await user.click(
      within(jobsdbCard).getByRole('button', { name: /Save JobsDB pacing/i }),
    );
    await waitFor(() => {
      const putCall = calls.find(
        (c) =>
          c.method === 'PUT' && c.url === '/api/settings/scraper-pacing/jobsdb',
      );
      expect(putCall?.body).toMatchObject({ lightweight_page_mode: true });
    });

    // Apply Balanced Preset (All Sources)
    await user.click(
      screen.getByRole('button', {
        name: /Apply Balanced Preset \(All Sources\)/i,
      }),
    );
    await waitFor(() => {
      expect(
        calls.some(
          (c) =>
            c.method === 'POST' &&
            c.url === '/api/settings/scraper-pacing/balanced-preset',
        ),
      ).toBe(true);
    });
    expect(
      await screen.findByText('Balanced throughput preset applied.'),
    ).toBeInTheDocument();
    expect(screen.getByLabelText('JobsDB Min Interval')).toHaveValue(2);
    expect(screen.getByLabelText('JobsDB Max Interval')).toHaveValue(4);
    expect(screen.getByLabelText('JobsDB Burst Size')).toHaveValue(25);
    expect(screen.getByLabelText('JobsDB Burst Pause')).toHaveValue(20);
    expect(screen.getByLabelText('JobsDB Detail Concurrency')).toHaveValue(3);
    expect(screen.getByLabelText('LinkedIn Detail Concurrency')).toHaveValue(
      4,
    );
    expect(lightweightSwitch).toHaveAttribute('aria-checked', 'false');

    // Reset CTgoodjobs and apply per-source Balanced Preset
    await user.click(
      screen.getByRole('button', { name: /Reset CTgoodjobs pacing/i }),
    );
    await waitFor(() => {
      expect(screen.getByLabelText('CTgoodjobs Detail Concurrency')).toHaveValue(
        1,
      );
    });
    await user.click(
      screen.getByRole('button', { name: /Balanced Preset for CTgoodjobs/i }),
    );
    await waitFor(() => {
      expect(
        calls.some(
          (c) =>
            c.method === 'POST' &&
            c.url === '/api/settings/scraper-pacing/ctgoodjobs/balanced-preset',
        ),
      ).toBe(true);
    });
    expect(screen.getByLabelText('CTgoodjobs Min Interval')).toHaveValue(2);
    expect(screen.getByLabelText('CTgoodjobs Max Interval')).toHaveValue(4);
    expect(screen.getByLabelText('CTgoodjobs Burst Size')).toHaveValue(20);
    expect(screen.getByLabelText('CTgoodjobs Burst Pause')).toHaveValue(30);
    expect(screen.getByLabelText('CTgoodjobs Detail Concurrency')).toHaveValue(2);
  }, 60_000);

  it('displays frozen-plan indicators and informational hint on active runs in CrawlRunsPanel', async () => {
    const { fetchMock } = createApiMock({
      manualWorkerCount: 3,
      manualLightweightPageMode: true,
    });
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'runs' });

    // Completed run selected initially should NOT display frozen-plan active hint
    await screen.findByRole('link', { name: /Open in Prefect UI/i });
    expect(
      screen.queryByLabelText('Frozen run settings notice'),
    ).not.toBeInTheDocument();

    // Select active manual_action_required run -> displays frozen-plan badges and hint
    await user.click(
      screen.getByRole('button', { name: /JobsDB.*Manual Action Required/i }),
    );
    expect(await screen.findByText('3 Isolated Workers')).toBeInTheDocument();
    expect(
      screen.getByText('Lightweight Page Mode'),
    ).toBeInTheDocument();
    const frozenNotice = screen.getByLabelText('Frozen run settings notice');
    expect(frozenNotice).toHaveTextContent(
      'Per-source concurrency and Lightweight Page Mode are frozen on active runs; changes apply to newly launched runs. Global Browser Worker Budget updates apply live.',
    );
  });

  it('renders grouped 30-source UI across Automations, Multi-Source Launch (group quick-select & HTTP-only chip), Crawl Runs optgroups, and Pacing filters', async () => {
    const { fetchMock: baseMock } = createApiMock();
    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method ?? 'GET').toUpperCase();
        if (
          url === '/api/dispatch-plans/multi-source/backlog-summary' &&
          method === 'GET'
        ) {
          return jsonResponse({
            global_browser_worker_budget: 6,
            active_browser_workers: 1,
            queued_browser_workers: 0,
            sources: [
              {
                source_site: 'jobsdb',
                label: 'JobsDB',
                group: 'boards',
                group_label: 'Job Boards',
                is_agency: false,
                payload_hydrates_detail: false,
                pending_detail_count: 50,
                has_active_detail_conflict: false,
                active_detail_crawl_job_id: null,
                active_run_count: 0,
                default_crawl_mode: 'headless',
                supported_crawl_modes: ['headless', 'headed'],
                default_max_pages: 3,
                listing_concurrency: 2,
                detail_concurrency: 3,
                lightweight_page_mode: false,
                is_browser_backed: true,
              },
              {
                source_site: 'hkstp',
                label: 'HKSTP Park Companies',
                group: 'ecosystems',
                group_label: 'HK Public & Tech Ecosystems',
                is_agency: false,
                payload_hydrates_detail: true,
                pending_detail_count: 25,
                has_active_detail_conflict: false,
                active_detail_crawl_job_id: null,
                active_run_count: 0,
                default_crawl_mode: 'headless',
                supported_crawl_modes: ['headless'],
                default_max_pages: 1,
                listing_concurrency: 2,
                detail_concurrency: 4,
                lightweight_page_mode: false,
                is_browser_backed: false,
              },
              {
                source_site: 'michael_page',
                label: 'Michael Page HK',
                group: 'agencies',
                group_label: 'Recruitment Agencies',
                is_agency: true,
                payload_hydrates_detail: false,
                pending_detail_count: 40,
                has_active_detail_conflict: false,
                active_detail_crawl_job_id: null,
                active_run_count: 0,
                default_crawl_mode: 'headless',
                supported_crawl_modes: ['headless'],
                default_max_pages: 5,
                listing_concurrency: 2,
                detail_concurrency: 4,
                lightweight_page_mode: false,
                is_browser_backed: false,
              },
              {
                source_site: 'robert_walters',
                label: 'Robert Walters HK',
                group: 'agencies',
                group_label: 'Recruitment Agencies',
                is_agency: true,
                payload_hydrates_detail: false,
                pending_detail_count: 15,
                has_active_detail_conflict: false,
                active_detail_crawl_job_id: null,
                active_run_count: 0,
                default_crawl_mode: 'headless',
                supported_crawl_modes: ['headless', 'headed'],
                default_max_pages: 5,
                listing_concurrency: 1,
                detail_concurrency: 2,
                lightweight_page_mode: false,
                is_browser_backed: true,
              },
            ],
          });
        }
        return baseMock(input, init);
      }),
    );

    const user = userEvent.setup();
    renderCollectionWorkspace({ initialTab: 'automations' });

    expect(await screen.findByText('Morning jobsdb sweep')).toBeInTheDocument();

    // AutomationsPanel group pills switch cleanly across all 30 sources
    const groupBar = screen.getByRole('group', { name: 'Source Groups' });
    await user.click(
      within(groupBar).getByRole('button', { name: /Recruitment Agencies/i }),
    );
    expect(
      screen.getByRole('button', { name: /Michael Page HK/i }),
    ).toBeInTheDocument();
    await user.click(
      within(groupBar).getByRole('button', {
        name: /HK Public & Tech Ecosystems/i,
      }),
    );
    expect(
      screen.getByRole('button', { name: /HKSTP Park Companies/i }),
    ).toBeInTheDocument();

    // Open Multi-Source Launch dialog and verify grouped headers, badges & quick-select controls
    await user.click(
      screen.getByRole('button', { name: /Multi-Source Launch/i }),
    );
    const dialog = await screen.findByRole('dialog');
    expect(await within(dialog).findByText('Job Boards')).toBeInTheDocument();
    expect(
      within(dialog).getByText('HK Public & Tech Ecosystems'),
    ).toBeInTheDocument();
    expect(
      within(dialog).getByText('Recruitment Agencies'),
    ).toBeInTheDocument();
    expect(within(dialog).getByText('Feed-Hydrated')).toBeInTheDocument();
    expect(within(dialog).getAllByText('Agency')).toHaveLength(2);

    // Per-group Select Group / Deselect Group toggle
    await user.click(
      within(dialog).getByRole('button', {
        name: 'Select Recruitment Agencies',
      }),
    );
    expect(within(dialog).getByLabelText('Select Michael Page HK')).toBeChecked();
    expect(
      within(dialog).getByLabelText('Select Robert Walters HK'),
    ).toBeChecked();
    expect(within(dialog).getByLabelText('Select JobsDB')).not.toBeChecked();

    await user.click(
      within(dialog).getByRole('button', {
        name: 'Deselect Recruitment Agencies',
      }),
    );
    expect(
      within(dialog).getByLabelText('Select Michael Page HK'),
    ).not.toBeChecked();

    // Select All HTTP-only selects only 0-slot HTTP sources
    await user.click(
      within(dialog).getByRole('button', { name: /Select All HTTP-only/i }),
    );
    expect(
      within(dialog).getByLabelText('Select HKSTP Park Companies'),
    ).toBeChecked();
    expect(within(dialog).getByLabelText('Select Michael Page HK')).toBeChecked();
    expect(within(dialog).getByLabelText('Select JobsDB')).not.toBeChecked();
    expect(
      within(dialog).getByLabelText('Select Robert Walters HK'),
    ).not.toBeChecked();

    // Clear resets all selections
    await user.click(within(dialog).getByRole('button', { name: /^Clear$/i }));
    expect(
      within(dialog).getByLabelText('Select HKSTP Park Companies'),
    ).not.toBeChecked();
    expect(
      within(dialog).getByLabelText('Select Michael Page HK'),
    ).not.toBeChecked();

    await user.click(within(dialog).getByRole('button', { name: /^Cancel$/i }));

    // Crawl Runs tab uses grouped <optgroup> in source filter select
    await user.click(screen.getByRole('tab', { name: /Crawl Runs/i }));
    const runSourceSelect = await screen.findByLabelText(
      'Filter runs by source',
    );
    const optgroups = Array.from(
      runSourceSelect.querySelectorAll('optgroup'),
    ).map((el) => el.label);
    expect(optgroups).toEqual([
      'Job Boards',
      'HK Public & Tech Ecosystems',
      'Recruitment Agencies',
    ]);

    // Pacing & Proxy tab supports switching to Recruitment Agencies and filtering sources
    await user.click(screen.getByRole('tab', { name: /Pacing & Proxy/i }));
    const pacingGroupBar = await screen.findByRole('group', {
      name: 'Filter pacing sources by group',
    });
    await user.click(
      within(pacingGroupBar).getByRole('button', {
        name: /Recruitment Agencies/i,
      }),
    );
    expect(
      screen.getByLabelText('Michael Page HK pacing settings'),
    ).toBeInTheDocument();
    expect(
      screen.getByLabelText('Robert Walters HK pacing settings'),
    ).toBeInTheDocument();
  });

  it('clears AutomationSheet categories when switching to All Categories and filters MultiSourceLaunchDialog backlog selection by phase', async () => {
    const { fetchMock } = createApiMock();
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'automations' });
    expect(await screen.findByText('Morning jobsdb sweep')).toBeInTheDocument();

    // Open New Schedule sheet, select a category, switch to All Categories, then back to Selected
    await user.click(screen.getByRole('button', { name: /New Schedule/i }));
    const sheet = await screen.findByRole('dialog');
    await user.click(within(sheet).getByRole('button', { name: /^Selected$/i }));
    const firstCheckbox = (
      await within(sheet).findAllByRole('checkbox')
    )[0];
    await user.click(firstCheckbox);
    expect(firstCheckbox).toBeChecked();

    await user.click(
      within(sheet).getByRole('button', { name: /All Categories/i }),
    );
    await user.click(within(sheet).getByRole('button', { name: /^Selected$/i }));
    expect(
      (await within(sheet).findAllByRole('checkbox'))[0],
    ).not.toBeChecked();

    await user.click(within(sheet).getByRole('button', { name: /^Cancel$/i }));
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });

    // Open Multi-Source Launch dialog and switch Launch Phase to Listing Only
    await user.click(
      screen.getByRole('button', { name: /Multi-Source Launch/i }),
    );
    const dialog = await screen.findByRole('dialog');
    await within(dialog).findByText('120 pending');
    const backloggedBtn = within(dialog).getByRole('button', {
      name: /Select All Backlogged Sources/i,
    });
    expect(backloggedBtn).toBeEnabled();

    await user.selectOptions(
      within(dialog).getByLabelText('Launch Phase'),
      'listing',
    );
    expect(backloggedBtn).toBeDisabled();
  });

  it('honors the source wait on both resume controls and rechecks it when a tab wakes', async () => {
    const retryAt = Date.now() + 120_000;
    const { fetchMock, calls } = createApiMock({
      helperOnline: true, retryAfter: new Date(retryAt).toISOString(),
    });
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();
    renderCollectionWorkspace({ initialTab: 'runs' });
    await user.click(
      await screen.findByRole('button', { name: /JobsDB.*Manual Action Required/i }),
    );
    await screen.findByText('Helper Connected');
    const note = await screen.findByText(/The source requested a pause until/);
    expect(note.querySelector('time')).toHaveAttribute('datetime', new Date(retryAt).toISOString());
    const primary = screen.getByRole('button', { name: /^Resume Run$/ });
    const strategy = screen.getByRole('button', { name: 'Resume with Strategy' });
    const browser = screen.getByRole('button', { name: /Open Verification Browser/ });
    for (const button of [primary, strategy, browser]) {
      expect(button).toBeDisabled();
      await user.click(button);
    }
    expect(screen.getByRole('button', { name: 'Cancel Run' })).toBeEnabled();
    expect(calls.some(({ url }) => url.endsWith('/resume') || url.endsWith('/open-browser'))).toBe(false);

    const clock = vi.spyOn(Date, 'now').mockReturnValue(retryAt + 1);
    try {
      act(() => { window.dispatchEvent(new Event('focus')); });
      await waitFor(() => expect(primary).toBeEnabled());
      expect(strategy).toBeEnabled();
      expect(browser).toBeEnabled();
      expect(note).not.toBeInTheDocument();
    } finally {
      clock.mockRestore();
    }
  });

  it('prevents duplicate Resume Run requests via synchronous in-flight lock per crawl_job_id', async () => {
    const { fetchMock, calls } = createApiMock({ helperOnline: true });
    const resumeDeferred: { resolve?: (value: Response) => void } = {};
    const wrappedFetch = vi.fn(
      (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method || 'GET').toUpperCase();
        if (
          url.includes('/api/crawl-jobs/') &&
          url.endsWith('/resume') &&
          method === 'POST'
        ) {
          calls.push({ url, method, body: init?.body ? JSON.parse(String(init.body)) : undefined });
          return new Promise<Response>((resolve) => {
            resumeDeferred.resolve = resolve;
          });
        }
        return fetchMock(input, init);
      },
    );
    vi.stubGlobal('fetch', wrappedFetch);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'runs' });
    await user.click(
      await screen.findByRole('button', {
        name: /JobsDB.*Manual Action Required/i,
      }),
    );
    const resumeBtn = await screen.findByRole('button', {
      name: /^Resume Run$/i,
    });
    await user.dblClick(resumeBtn);

    const resumeCalls = calls.filter((c) => c.url.endsWith('/resume'));
    expect(resumeCalls).toHaveLength(1);
    expect(resumeBtn).toBeDisabled();

    resumeDeferred.resolve?.(jsonResponse({ id: 'run-manual-1', status: 'queued' }));
    await waitFor(() =>
      expect(screen.getByText(/Run resume requested/i)).toBeInTheDocument(),
    );
  });

  it('guards AutomationsPanel delete dialog against stale review grants, keeps errors inside the dialog with Retry, and blocks closing mid-delete', async () => {
    const { fetchMock, calls } = createApiMock();
    let resolveFirstReview!: (res: Response) => void;
    let firstReviewDeferred = true;
    let failSecondReview = true;

    const wrappedFetch = vi.fn(
      (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method || 'GET').toUpperCase();
        if (url === '/api/automations/auto-archived-1/delete-reviews' && method === 'POST') {
          calls.push({ url, method });
          if (firstReviewDeferred) {
            firstReviewDeferred = false;
            return new Promise<Response>((resolve) => {
              resolveFirstReview = resolve;
            });
          }
          if (failSecondReview) {
            failSecondReview = false;
            return Promise.resolve(
              jsonResponse({ detail: { message: 'Delete impact check failed' } }, { status: 500 }),
            );
          }
          return Promise.resolve(
            jsonResponse({
              review_token: 'fresh-delete-token',
              impact: { crawl_job_count: 7, schedule_execution_count: 2 },
            }),
          );
        }
        return fetchMock(input, init);
      },
    );
    vi.stubGlobal('fetch', wrappedFetch);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'automations' });
    await user.click(await screen.findByRole('button', { name: /Archived Schedules/i }));
    await user.click(screen.getByRole('button', { name: /^Delete$/i }));

    // Cancel while first review is still pending, then reopen and resolve stale review
    const dialog1 = await screen.findByRole('dialog');
    await user.click(within(dialog1).getByRole('button', { name: /^Cancel$/i }));
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());

    await user.click(screen.getByRole('button', { name: /^Delete$/i }));
    const dialog2 = await screen.findByRole('dialog');
    // Second review failed -> error + Retry rendered inside dialog
    expect(await within(dialog2).findByText(/Delete impact check failed/i)).toBeInTheDocument();

    // Resolving stale first review must NOT attach stale impact to dialog2
    await act(async () => {
      resolveFirstReview(
        jsonResponse({
          review_token: 'stale-token',
          impact: { crawl_job_count: 999, schedule_execution_count: 999 },
        }),
      );
    });
    expect(within(dialog2).queryByText('999')).not.toBeInTheDocument();
    expect(within(dialog2).getByRole('button', { name: /Delete Permanently/i })).toBeDisabled();

    // Retry inside dialog recovers and confirms with fresh token
    await user.click(within(dialog2).getByRole('button', { name: /^Retry$/i }));
    expect(await within(dialog2).findByText('7')).toBeInTheDocument();
    await user.click(within(dialog2).getByRole('button', { name: /Delete Permanently/i }));
    await waitFor(() => {
      const delCall = calls.find(
        (c) => c.method === 'DELETE' && c.url === '/api/automations/auto-archived-1',
      );
      expect(delCall?.body).toEqual({ review_token: 'fresh-delete-token' });
    });
  });

  it('guards AutomationSheet against close-during-dispatch, synchronous double-submit, and supports Retry on edit detail load failure', async () => {
    const { fetchMock, calls } = createApiMock();
    let failEditDetailOnce = true;
    let resolveDispatch!: (res: Response) => void;

    const wrappedFetch = vi.fn(
      (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method || 'GET').toUpperCase();
        if (url === '/api/automations/auto-1' && method === 'GET' && failEditDetailOnce) {
          failEditDetailOnce = false;
          return Promise.resolve(
            jsonResponse({ detail: { message: 'Temporary detail error' } }, { status: 500 }),
          );
        }
        if (url === '/api/dispatch-plans/plan-oneoff-1/dispatch' && method === 'POST') {
          calls.push({ url, method, body: init?.body ? JSON.parse(String(init.body)) : undefined });
          return new Promise<Response>((resolve) => {
            resolveDispatch = resolve;
          });
        }
        return fetchMock(input, init);
      },
    );
    vi.stubGlobal('fetch', wrappedFetch);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'automations' });
    await screen.findByText(/Morning jobsdb sweep/i);

    // Edit detail error surfaces Retry inside sheet and recovers
    await user.click(screen.getByRole('button', { name: /^Edit$/i }));
    const editSheet = await screen.findByRole('dialog');
    expect(await within(editSheet).findByText(/Temporary detail error/i)).toBeInTheDocument();
    await user.click(within(editSheet).getByRole('button', { name: /^Retry$/i }));
    await waitFor(() =>
      expect(within(editSheet).getByRole('button', { name: /Review Schedule/i })).toBeEnabled(),
    );
    await user.click(within(editSheet).getByRole('button', { name: /^Cancel$/i }));
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());

    // Run Once: synchronous double-click on Dispatch Run sends only 1 POST and Escape cannot close while pending
    await user.click(screen.getByRole('button', { name: /Run Once/i }));
    const runSheet = await screen.findByRole('dialog');
    await user.click(within(runSheet).getByRole('button', { name: /Prepare Plan/i }));
    const dispatchBtn = await within(runSheet).findByRole('button', { name: /Dispatch Run/i });
    await waitFor(() => expect(dispatchBtn).toBeEnabled());

    await user.dblClick(dispatchBtn);
    expect(
      calls.filter((c) => c.url === '/api/dispatch-plans/plan-oneoff-1/dispatch'),
    ).toHaveLength(1);

    await user.keyboard('{Escape}');
    expect(screen.getByRole('dialog')).toBeInTheDocument();

    await act(async () => {
      resolveDispatch(jsonResponse({ run: { crawl_job_id: 'run-dispatched-1' } }));
    });
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
  });

  it('adds Retry on MultiSourceLaunchDialog backlog summary failure and blocks synchronous double-click on Preview and Dispatch', async () => {
    const { fetchMock, calls } = createApiMock();
    let failBacklogOnce = true;
    let resolvePreview!: (res: Response) => void;
    let resolveDispatch!: (res: Response) => void;

    const wrappedFetch = vi.fn(
      async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method || 'GET').toUpperCase();
        if (url === '/api/dispatch-plans/multi-source/backlog-summary' && method === 'GET' && failBacklogOnce) {
          failBacklogOnce = false;
          return jsonResponse({ detail: { message: 'Backlog summary unavailable' } }, { status: 503 });
        }
        if (url === '/api/dispatch-plans/multi-source/preview' && method === 'POST') {
          calls.push({ url, method });
          return new Promise<Response>((resolve) => {
            resolvePreview = resolve;
          });
        }
        if (url === '/api/dispatch-plans/multi-source/dispatch' && method === 'POST') {
          calls.push({ url, method });
          return new Promise<Response>((resolve) => {
            resolveDispatch = resolve;
          });
        }
        return fetchMock(input, init);
      },
    );
    vi.stubGlobal('fetch', wrappedFetch);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'automations' });
    await user.click(await screen.findByRole('button', { name: /Multi-Source Launch/i }));
    const dialog = await screen.findByRole('dialog');
    expect(await within(dialog).findByText(/Backlog summary unavailable/i)).toBeInTheDocument();

    await user.click(within(dialog).getByRole('button', { name: /^Retry$/i }));
    await within(dialog).findByLabelText('Select LinkedIn Jobs');
    await user.click(within(dialog).getByLabelText('Select LinkedIn Jobs'));

    const previewBtn = within(dialog).getByRole('button', { name: /Preview Launch Plans/i });
    await user.dblClick(previewBtn);
    expect(
      calls.filter((c) => c.url === '/api/dispatch-plans/multi-source/preview'),
    ).toHaveLength(1);

    const previewRes = await fetchMock('/api/dispatch-plans/multi-source/preview', {
      method: 'POST',
      body: JSON.stringify({ phase: 'detail', sources: [{ source_site: 'linkedin', crawl_mode: 'headless' }] }),
    });
    await act(async () => {
      resolvePreview(previewRes);
    });

    const dispatchBtn = await within(dialog).findByRole('button', { name: /Dispatch Ready Plans/i });
    await user.dblClick(dispatchBtn);
    expect(
      calls.filter((c) => c.url === '/api/dispatch-plans/multi-source/dispatch'),
    ).toHaveLength(1);

    const dispatchRes = await fetchMock('/api/dispatch-plans/multi-source/dispatch', {
      method: 'POST',
      body: JSON.stringify({ items: [] }),
    });
    await act(async () => {
      resolveDispatch(dispatchRes);
    });
    expect(await within(dialog).findByLabelText('Multi-Source Launch Dispatch Summary')).toBeInTheDocument();
  });

  it('suppresses empty CrawlRunsPanel placeholder on error, prevents Cancel double-submit, and times out stalled Host Helper requests', async () => {
    const { fetchMock, calls } = createApiMock({ helperOnline: true });
    let failTasksOnce = true;
    let resolveCancel!: (res: Response) => void;

    const wrappedFetch = vi.fn(
      (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method || 'GET').toUpperCase();
        if (url.startsWith('/api/crawl-jobs/tasks?') && failTasksOnce) {
          failTasksOnce = false;
          return Promise.resolve(
            jsonResponse({ detail: { message: 'Tasks endpoint failed' } }, { status: 500 }),
          );
        }
        if (url === '/api/crawl-jobs/run-manual-1/cancel' && method === 'POST') {
          calls.push({ url, method });
          return new Promise<Response>((resolve) => {
            resolveCancel = resolve;
          });
        }
        if (url === `${MANUAL_ACTION_HELPER_URL}/manual-actions/open-browser` && method === 'POST') {
          return Promise.reject(new DOMException('Aborted', 'AbortError'));
        }
        return fetchMock(input, init);
      },
    );
    vi.stubGlobal('fetch', wrappedFetch);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'runs' });
    expect(await screen.findByText(/Tasks endpoint failed/i)).toBeInTheDocument();
    expect(screen.queryByText('No crawl runs match the current filters.')).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /^Retry$/i }));
    await user.click(
      await screen.findByRole('button', { name: /JobsDB.*Manual Action Required/i }),
    );
    expect(await screen.findByText('Helper Connected')).toBeInTheDocument();

    // Timeout / AbortError on Host Helper surfaces clean timeout message
    await user.click(screen.getByRole('button', { name: /Open Verification Browser/i }));
    expect(
      await screen.findByText(/Host helper request timed out after 30s/i),
    ).toBeInTheDocument();

    // Double-click Cancel Run sends only 1 POST
    const cancelBtn = screen.getByRole('button', { name: /Cancel Run/i });
    await user.dblClick(cancelBtn);
    expect(
      calls.filter((c) => c.url === '/api/crawl-jobs/run-manual-1/cancel'),
    ).toHaveLength(1);
    await act(async () => {
      resolveCancel(jsonResponse({ id: 'run-manual-1', status: 'cancelling' }));
    });
    expect(await screen.findByText(/Cancellation requested/i)).toBeInTheDocument();
  });

  it('disables or clears AutomationsPanel error on Retry while board refetch settles', async () => {
    const { fetchMock } = createApiMock();
    let boardCalls = 0;
    let resolveBoardRetry!: (res: Response) => void;

    vi.stubGlobal(
      'fetch',
      vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        if (url.startsWith('/api/task-control-board')) {
          boardCalls += 1;
          if (boardCalls === 1) {
            return Promise.resolve(
              jsonResponse(
                { detail: { message: 'Control board unavailable' } },
                { status: 503 },
              ),
            );
          }
          if (boardCalls === 2) {
            return new Promise<Response>((resolve) => {
              resolveBoardRetry = resolve;
            });
          }
        }
        return fetchMock(input, init);
      }),
    );

    const user = userEvent.setup();
    renderCollectionWorkspace({ initialTab: 'automations' });

    const errorBanner = await screen.findByText(/Control board unavailable/i);
    const alert = errorBanner.closest('[role="alert"]') as HTMLElement;
    const retryBtn = within(alert).getByRole('button', { name: 'Retry' });

    await user.click(retryBtn);
    await waitFor(() => expect(boardCalls).toBe(2));

    const okResp = await fetchMock('/api/task-control-board?source_site=jobsdb');
    await act(async () => {
      resolveBoardRetry(okResp);
    });

    await screen.findByText(/Morning jobsdb sweep/i);
    expect(
      screen.queryByText(/Control board unavailable/i),
    ).not.toBeInTheDocument();
  });

  it('shows Host Helper online feedback with bridge host on Recheck Helper without duplicating Helper Connected', async () => {
    const { fetchMock } = createApiMock({ helperOnline: true });
    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method ?? 'GET').toUpperCase();
        if (url === `${MANUAL_ACTION_HELPER_URL}/health` && method === 'GET') {
          return jsonResponse({
            status: 'ok',
            total_sessions: 1,
            live_sessions: 1,
            stale_sessions: 0,
            checked_at: '2026-11-29T07:30:12Z',
            cdp_bridge_enabled: true,
            cdp_bridge_host: '172.17.0.1',
            cdp_bridge_active_ports: [47800],
            cdp_bridge_errors: {},
          });
        }
        return fetchMock(input, init);
      }),
    );
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'runs' });
    await user.click(
      await screen.findByRole('button', { name: /JobsDB.*Manual Action Required/i }),
    );
    expect(await screen.findByText('Helper Connected')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Recheck Helper/i }));
    const status = await screen.findByText(
      /Host Helper online — 1 live browser session ready \(checked .+?\).*Docker CDP bridge: 172\.17\.0\.1/i,
    );
    expect(status.closest('[role="status"]')).toBeInTheDocument();
    expect(screen.getAllByText(/Helper Connected/i)).toHaveLength(1);
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('shows warning feedback on Recheck Helper when cdp_bridge_errors are reported', async () => {
    const { fetchMock } = createApiMock({ helperOnline: true });
    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method ?? 'GET').toUpperCase();
        if (url === `${MANUAL_ACTION_HELPER_URL}/health` && method === 'GET') {
          return jsonResponse({
            status: 'ok',
            total_sessions: 1,
            live_sessions: 1,
            stale_sessions: 0,
            checked_at: '2026-11-29T07:30:12Z',
            cdp_bridge_enabled: true,
            cdp_bridge_host: '172.17.0.1',
            cdp_bridge_active_ports: [],
            cdp_bridge_errors: { '47800': 'Address already in use' },
          });
        }
        return fetchMock(input, init);
      }),
    );
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'runs' });
    await user.click(
      await screen.findByRole('button', { name: /JobsDB.*Manual Action Required/i }),
    );
    await screen.findByText('Helper Connected');

    await user.click(screen.getByRole('button', { name: /Recheck Helper/i }));
    const warning = await screen.findByText(
      /Host Helper online, but Docker CDP bridge failed on port 47800 \(Address already in use\)/i,
    );
    expect(warning.closest('[role="status"]')).toBeInTheDocument();
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('shows offline warning status without role=alert when Recheck Helper finds helper offline', async () => {
    const { fetchMock } = createApiMock({ helperOnline: false });
    vi.stubGlobal('fetch', fetchMock);
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'runs' });
    await user.click(
      await screen.findByRole('button', { name: /JobsDB.*Manual Action Required/i }),
    );
    expect(await screen.findByText('Helper Offline')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Recheck Helper/i }));
    const warning = await screen.findByText(
      'Host Helper is offline — start the local helper command above, then retry.',
    );
    expect(warning.closest('[role="status"]')).toBeInTheDocument();
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('ignores delayed Recheck Helper response after switching to a different crawl run', async () => {
    const { fetchMock } = createApiMock({ helperOnline: true });
    let healthCount = 0;
    let resolveDelayedHealth!: (res: Response) => void;
    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method ?? 'GET').toUpperCase();
        if (url.startsWith('/api/crawl-jobs/tasks?') && method === 'GET') {
          const resp = await fetchMock(input, init);
          const payload = (await resp.json()) as {
            items: Array<Record<string, unknown>>;
            total: number;
          };
          const manualItem = payload.items.find(
            (item) => item.crawl_job_id === 'run-manual-1',
          );
          const secondManualItem = manualItem
            ? {
                ...manualItem,
                crawl_job_id: 'run-manual-2',
                source_site: 'ctgoodjobs',
              }
            : null;
          return jsonResponse({
            ...payload,
            items: secondManualItem
              ? [...payload.items, secondManualItem]
              : payload.items,
            total: secondManualItem ? payload.total + 1 : payload.total,
          });
        }
        if (url === '/api/crawl-jobs/tasks/run-manual-2' && method === 'GET') {
          const resp = await fetchMock('/api/crawl-jobs/tasks/run-manual-1', init);
          const payload = (await resp.json()) as Record<string, unknown>;
          return jsonResponse({
            ...payload,
            run: {
              ...(payload.run as Record<string, unknown>),
              crawl_job_id: 'run-manual-2',
              source_site: 'ctgoodjobs',
            },
          });
        }
        if (url === '/api/crawl-jobs/run-manual-2/events' && method === 'GET') {
          return jsonResponse({ events: [], total: 0 });
        }
        if (url === `${MANUAL_ACTION_HELPER_URL}/health` && method === 'GET') {
          healthCount += 1;
          if (healthCount === 2) {
            return new Promise<Response>((resolve) => {
              resolveDelayedHealth = resolve;
            });
          }
          return jsonResponse({
            status: 'ok',
            total_sessions: 0,
            live_sessions: 0,
            stale_sessions: 0,
          });
        }
        return fetchMock(input, init);
      }),
    );
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'runs' });
    const firstManualRunButton = await screen.findByRole('button', {
      name: /JobsDB.*Manual Action Required/i,
    });
    const secondManualRunButton = await screen.findByRole('button', {
      name: /CTgoodjobs.*Manual Action Required/i,
    });

    await user.click(firstManualRunButton);
    await screen.findByText('Helper Connected');

    await user.click(screen.getByRole('button', { name: /Recheck Helper/i }));
    await waitFor(() => expect(healthCount).toBe(2));

    // Switch to a second manual_action_required run where helperFeedback IS rendered.
    await user.click(secondManualRunButton);
    await screen.findByRole('heading', { name: /CTgoodjobs/i });

    await act(async () => {
      resolveDelayedHealth(
        jsonResponse({
          status: 'ok',
          total_sessions: 1,
          live_sessions: 1,
          stale_sessions: 0,
          cdp_bridge_enabled: true,
          cdp_bridge_host: '172.17.0.1',
          cdp_bridge_errors: {},
        }),
      );
    });

    // Delayed response from run-manual-1 must not bleed into run-manual-2.
    expect(screen.queryByText(/Host Helper online/i)).not.toBeInTheDocument();
  });

  it('warns and does not auto-select reuse_open_browser when open-browser returns ready_workers=0 with bridge_error', async () => {
    const { fetchMock } = createApiMock({ helperOnline: true });
    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method ?? 'GET').toUpperCase();
        if (
          url === `${MANUAL_ACTION_HELPER_URL}/manual-actions/open-browser` &&
          method === 'POST'
        ) {
          return jsonResponse({
            browser_channel: 'chrome',
            browser_profile_path: '/tmp/profile-jobsdb',
            blocked_url: 'https://hk.jobsdb.com/jobs',
            debug_port: 47800,
            status: 'stale',
            requested_workers: 1,
            ready_workers: 0,
            bridge_error: 'bind failed on 172.17.0.1:47800',
            sessions: [
              {
                worker_index: 1,
                browser_profile_path: '/tmp/profile-jobsdb',
                debug_port: 47800,
                status: 'stale',
                bridge_ready: false,
                bridge_error: 'bind failed on 172.17.0.1:47800',
              },
            ],
          });
        }
        if (
          url === `${MANUAL_ACTION_HELPER_URL}/manual-actions/reuse-status` &&
          method === 'POST'
        ) {
          return jsonResponse({
            available: false,
            reason: 'cdp_bridge_unavailable',
            requested_workers: 1,
            ready_workers: 0,
            bridge_error: 'bind failed on 172.17.0.1:47800',
          });
        }
        return fetchMock(input, init);
      }),
    );
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'runs' });
    await user.click(
      await screen.findByRole('button', { name: /JobsDB.*Manual Action Required/i }),
    );
    await screen.findByText('Helper Connected');

    const strategySelect = screen.getByLabelText('Resume Strategy');
    expect(strategySelect).toHaveValue('fresh_profile');

    await user.click(
      screen.getByRole('button', { name: /Open Verification Browser/i }),
    );
    const openWarning = await screen.findByText(
      /not ready for container reuse.*bind failed on 172\.17\.0\.1:47800/i,
    );
    expect(openWarning.closest('[role="status"]')).toBeInTheDocument();
    expect(strategySelect).toHaveValue('fresh_profile');

    await user.click(
      screen.getByRole('button', { name: /Verify Browser Ready/i }),
    );
    const reuseWarning = await screen.findByText(
      /Open browser session is not ready.*bind failed on 172\.17\.0\.1:47800/i,
    );
    expect(reuseWarning.closest('[role="status"]')).toBeInTheDocument();
  });

  it('preserves reuse_open_browser across transient manual_action_guidance=null reload and disables select while unresolved', async () => {
    const { fetchMock } = createApiMock({ helperOnline: true });
    let guidanceMode: 'present' | 'null' = 'present';
    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method ?? 'GET').toUpperCase();
        if (url === '/api/crawl-jobs/tasks/run-manual-1' && method === 'GET') {
          const resp = await fetchMock(input, init);
          if (guidanceMode === 'null') {
            const payload = (await resp.json()) as Record<string, unknown>;
            return jsonResponse({
              ...payload,
              manual_action_guidance: null,
            });
          }
          return resp;
        }
        return fetchMock(input, init);
      }),
    );
    const user = userEvent.setup();

    renderCollectionWorkspace({ initialTab: 'runs' });
    await user.click(
      await screen.findByRole('button', { name: /JobsDB.*Manual Action Required/i }),
    );
    await screen.findByText('Helper Connected');

    const strategySelect = screen.getByLabelText('Resume Strategy');
    await user.selectOptions(strategySelect, 'reuse_open_browser');
    expect(strategySelect).toHaveValue('reuse_open_browser');

    // Transient reload returns manual_action_guidance: null
    guidanceMode = 'null';
    await user.click(screen.getByRole('button', { name: /Refresh crawl runs/i }));
    await waitFor(() => {
      expect(strategySelect).toBeDisabled();
    });
    expect(
      screen.getByRole('button', { name: /Resume with Strategy/i }),
    ).toBeDisabled();
    expect(strategySelect).toHaveValue('reuse_open_browser');

    // Subsequent reload restores manual_action_guidance -> reuse_open_browser stays selected
    guidanceMode = 'present';
    await user.click(screen.getByRole('button', { name: /Refresh crawl runs/i }));
    await waitFor(() => {
      expect(strategySelect).toBeEnabled();
    });
    expect(strategySelect).toHaveValue('reuse_open_browser');
  });
});
