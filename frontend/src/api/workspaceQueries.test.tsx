import * as React from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { renderHook, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, expectTypeOf, it, vi } from 'vitest';
import { ApiRequestError } from './client';
import {
  apiFetchTyped,
  apiFetchTypedResponse,
  type components,
  type OpenApiResponse,
} from './openapiClient';
import {
  fetchAiOverview,
  fetchCurrentEnrichmentRun,
  fetchLeadPage,
  useProxyPolicyQuery,
} from './workspaceQueries';
import type {
  AiOverviewResponse,
  LeadDiscoveryProvidersResponse,
  LeadTriageTriggerResponse,
} from '@/workspaces/aiLeads/types';
import type {
  ManualActionCrawlTasksResponse,
  StatsOverviewResponse,
} from '@/workspaces/overview/types';
import {
  extractSettingsError,
  type AiSettingsResponse,
  type AiSettingsTestResponse,
  type ProxyPolicyResponse,
  type RuntimeCapabilitiesResponse,
} from '@/workspaces/settings/types';

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

describe('useProxyPolicyQuery & extractSettingsError', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('falls back to /api/capabilities on 404/501 but surfaces 503 errors directly', async () => {
    const fetchSpy = vi
      .spyOn(globalThis, 'fetch')
      .mockImplementation(async (input) => {
        const url = typeof input === 'string' ? input : input.toString();
        if (url === '/api/settings/proxy-policy') {
          return jsonResponse({ detail: 'Proxy store down' }, 503);
        }
        return jsonResponse({
          proxy_policy: {
            residential_gateway_configured: true,
            sources: { jobsdb: { mode: 'sticky_session' } },
          },
        });
      });

    const client = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const wrapper = ({ children }: { children: React.ReactNode }) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    );

    const { result } = renderHook(() => useProxyPolicyQuery(), { wrapper });
    await waitFor(() => expect(result.current.isError).toBe(true));
    expect((result.current.error as Error).message).toContain('Proxy store down');
    expect(
      fetchSpy.mock.calls.some(([u]) => String(u).includes('/api/capabilities')),
    ).toBe(false);
  });

  it('formats Pydantic validation arrays and detail objects in extractSettingsError', () => {
    expect(
      extractSettingsError({
        detail: [
          { loc: ['body', 'concurrency'], msg: 'must be less than or equal to 32' },
        ],
      }),
    ).toBe('concurrency: must be less than or equal to 32');

    expect(
      extractSettingsError({
        detail: { message: 'Invalid provider base URL' },
        message: 'fallback',
      }),
    ).toBe('Invalid provider base URL');
  });
});

describe('apiFetchTyped & OpenAPI workspace type contracts', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('binds Overview, Settings, and AI Leads types directly to generated OpenAPI schemas', () => {
    expectTypeOf<StatsOverviewResponse>().toEqualTypeOf<
      components['schemas']['DashboardOverviewStatsSchema']
    >();
    expectTypeOf<ManualActionCrawlTasksResponse>().toEqualTypeOf<
      components['schemas']['CrawlTaskListResponse']
    >();
    expectTypeOf<AiSettingsResponse>().toEqualTypeOf<
      components['schemas']['AISettingsResponse']
    >();
    expectTypeOf<AiSettingsTestResponse>().toEqualTypeOf<
      | components['schemas']['AISettingsJobsTestResponse']
      | components['schemas']['AISettingsCompaniesTestResponse']
    >();
    expectTypeOf<ProxyPolicyResponse>().toEqualTypeOf<
      | components['schemas']['ProxyPolicySettingsResponse']
      | components['schemas']['ProxyPolicyCapabilitySchema']
    >();
    expectTypeOf<RuntimeCapabilitiesResponse>().toEqualTypeOf<
      components['schemas']['RuntimeCapabilitiesResponse']
    >();
    expectTypeOf<AiOverviewResponse>().toEqualTypeOf<
      components['schemas']['AIOverviewResponse']
    >();
    expectTypeOf<LeadDiscoveryProvidersResponse>().toEqualTypeOf<
      components['schemas']['LeadsDiscoveryStatusResponseSchema']
    >();
    expectTypeOf<LeadTriageTriggerResponse>().toEqualTypeOf<
      OpenApiResponse<'/api/leads/triage', 'post'>
    >();
  });

  it('interpolates pathParams, serializes query params, attaches X-Request-ID, and preserves ApiRequestError', async () => {
    const fetchSpy = vi
      .spyOn(globalThis, 'fetch')
      .mockResolvedValueOnce(
        jsonResponse({ items: [], page: 1, page_size: 20, total: 0, total_pages: 1 }),
      )
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ detail: 'Run not found' }), {
          status: 404,
          headers: {
            'Content-Type': 'application/json',
            'X-Request-ID': 'req-typed-404',
          },
        }),
      );

    const itemsPayload = await apiFetchTyped('/api/ai/runs/{run_id}/items', {
      pathParams: { run_id: 'run/1 2' },
      query: { status: 'failed', page: 1, page_size: undefined },
      requestId: 'req-typed-ok',
    });

    expect(itemsPayload.items).toEqual([]);
    const [firstUrl, firstInit] = fetchSpy.mock.calls[0];
    expect(firstUrl).toBe('/api/ai/runs/run%2F1%202/items?status=failed&page=1');
    expect((firstInit?.headers as Headers).get('X-Request-ID')).toBe('req-typed-ok');

    await expect(
      apiFetchTyped('/api/ai/runs/{run_id}/stop', {
        method: 'post',
        pathParams: { run_id: 'missing' },
      }),
    ).rejects.toSatisfy(
      (err: unknown) =>
        err instanceof ApiRequestError &&
        err.status === 404 &&
        err.requestId === 'req-typed-404' &&
        err.message === 'Run not found',
    );
  });

  it('fetches typed AI overview, lead pages, and normalized company enrichment runs', async () => {
    const controller = new AbortController();
    const fetchSpy = vi
      .spyOn(globalThis, 'fetch')
      .mockResolvedValueOnce(
        jsonResponse({
          total_jobs: 100,
          enriched_jobs: 80,
          eligible_enriched_jobs: 80,
          ai_eligible_jobs: 100,
          ineligible_jobs: 0,
          pending_jobs: 20,
          manual_pending_jobs: 0,
          needs_job_description: 0,
          running_runs: 1,
          active_runs: 1,
          failed_jobs: 0,
          failed_items: 0,
        }),
      )
      .mockResolvedValueOnce(
        jsonResponse({
          items: [],
          total: 0,
          page: 2,
          page_size: 10,
          counts_by_status: { pending_review: 0, promoted: 0, dismissed: 0 },
          auto_promote_high_confidence_leads: true,
        }),
      )
      .mockResolvedValueOnce(
        jsonResponse({
          id: 'comp-run-99',
          status: 'running',
          mode: 'generate_missing',
          execution_mode: 'interactive',
          requested_limit: 25,
          total_items: 5,
          pending_items: 3,
          completed_items: 2,
          failed_items: 0,
          web_search_enabled: false,
        }),
      );

    const overview = await fetchAiOverview(controller.signal);
    expect(overview.pending_jobs).toBe(20);
    expect(fetchSpy.mock.calls[0][0]).toBe(
      '/api/ai/overview?include_excluded_job_ids=false',
    );

    const leadsPage = await fetchLeadPage('pending_review', 2, 10, controller.signal);
    expect(leadsPage.auto_promote_high_confidence_leads).toBe(true);
    expect(fetchSpy.mock.calls[1][0]).toBe(
      '/api/leads?status=pending_review&page_size=10&page=2',
    );

    const run = await fetchCurrentEnrichmentRun(controller.signal);
    expect(run).toMatchObject({
      id: 'comp-run-99',
      execution_mode: 'interactive',
      started_at: null,
      completed_at: null,
      current_company_id: null,
      current_company_name: null,
      error_message: null,
      created_at: null,
    });
  });

  it('returns OpenAPI-typed payload alongside server X-Request-ID via apiFetchTypedResponse', async () => {
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockResolvedValueOnce(
      new Response(JSON.stringify({ industries: [] }), {
        status: 200,
        headers: {
          'Content-Type': 'application/json',
          'X-Request-ID': 'req-typed-resp-1',
        },
      }),
    );

    const result = await apiFetchTypedResponse('/api/companies/industries');
    expect(result.requestId).toBe('req-typed-resp-1');
    expect(result.data).toEqual({ industries: [] });
    expect(fetchSpy).toHaveBeenCalledWith(
      '/api/companies/industries',
      expect.objectContaining({ method: 'GET' }),
    );
  });
});
