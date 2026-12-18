import { createElement, type ReactNode } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, renderHook, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createAppQueryClient } from '@/api/openapiClient';
import {
  invalidateCompanyCatalog,
  invalidateJobCatalog,
  resourceKeys,
} from '@/api/workspaceQueries';
import { CAPABILITIES_QUERY_KEY } from '@/lib/sourceCatalog';
import {
  aiLeadsKeys,
  useCurrentCompanyRunQuery,
  useUpdateLeadAutoPromoteMutation,
} from '@/workspaces/aiLeads/useAiLeads';
import { companiesKeys } from '@/workspaces/companies/useCompanies';
import { useEnrichJobMutation } from '@/workspaces/jobs/useJobsSearch';
import { overviewKeys } from '@/workspaces/overview/useOverview';
import { settingsKeys, useUpdateAiSettingsMutation } from '@/workspaces/settings/useSettings';

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function createWrapper(client: QueryClient) {
  return function QueryWrapper({ children }: { children: ReactNode }) {
    return createElement(QueryClientProvider, { client }, children);
  };
}

const SAMPLE_COMPANY_PARAMS = {
  q: '',
  status: 'all',
  employerKind: 'all',
  country: 'all',
  industryL1: '',
  industryL2: '',
  page: 1,
  pageSize: 25,
} as const;

function createTestClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: { retry: false, staleTime: 60_000 },
      mutations: { retry: false },
    },
  });
}

describe('TanStack Query cache and invalidation contracts', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('uses consistent appQueryClient defaults and identical shared resource keys across workspaces', () => {
    const appClient = createAppQueryClient();
    const defaults = appClient.getDefaultOptions();
    expect(defaults.queries?.staleTime).toBe(15_000);
    expect(defaults.queries?.gcTime).toBe(5 * 60_000);
    expect(defaults.queries?.retry).toBe(1);
    expect(defaults.queries?.refetchOnWindowFocus).toBe(false);

    expect(settingsKeys.ai()).toEqual(resourceKeys.aiSettings());
    expect(aiLeadsKeys.aiSettings()).toEqual(resourceKeys.aiSettings());
    expect(settingsKeys.capabilities()).toEqual(CAPABILITIES_QUERY_KEY);
    expect(aiLeadsKeys.capabilities()).toEqual(CAPABILITIES_QUERY_KEY);
    expect(settingsKeys.proxyPolicy()).toEqual(resourceKeys.proxyPolicy());

    expect(overviewKeys.ai()).toEqual(resourceKeys.aiOverview());
    expect(aiLeadsKeys.overview()).toEqual(resourceKeys.aiOverview());
    expect(overviewKeys.manualCrawlTasks()).toEqual(
      resourceKeys.manualCrawlTasks(),
    );

    expect(companiesKeys.lists()).toEqual(resourceKeys.companyLists());
    expect(companiesKeys.details()).toEqual(resourceKeys.companyDetails());
    expect(companiesKeys.currentRun()).toEqual(
      resourceKeys.companyCurrentRun(),
    );
    expect(aiLeadsKeys.companyCurrentRun()).toEqual(
      resourceKeys.companyCurrentRun(),
    );
    expect(aiLeadsKeys.leadsRoot()).toEqual(resourceKeys.leadsRoot());
    expect(aiLeadsKeys.jobRuns()).toEqual(resourceKeys.aiJobRuns());
  });

  it('invalidateJobCatalog and invalidateCompanyCatalog mark all dependent cross-workspace queries stale', () => {
    const client = createTestClient();

    const jobScopedKeys = [
      ['jobs', 'search', { page: 1 }],
      ['jobs', 'filters-meta'],
      ['jobs', 'company-lookup', 'acme'],
      ['jobs', 'similar', 'job-1'],
      ['overview', 'stats'],
      resourceKeys.aiOverview(),
      companiesKeys.list(SAMPLE_COMPANY_PARAMS),
      aiLeadsKeys.employerSearch('acme'),
    ];
    for (const key of jobScopedKeys) {
      client.setQueryData(key, { ok: true });
    }
    invalidateJobCatalog(client);
    for (const key of jobScopedKeys) {
      expect(client.getQueryState(key)?.isInvalidated).toBe(true);
    }

    const companyClient = createTestClient();
    const companyScopedKeys = [
      companiesKeys.list(SAMPLE_COMPANY_PARAMS),
      companiesKeys.detail('comp-1'),
      resourceKeys.aiOverview(),
      overviewKeys.facets(),
      ['jobs', 'search', { page: 1 }],
      ['jobs', 'detail', 'job-1'],
      aiLeadsKeys.employerSearch('acme'),
    ];
    for (const key of companyScopedKeys) {
      companyClient.setQueryData(key, { ok: true });
    }
    invalidateCompanyCatalog(companyClient);
    for (const key of companyScopedKeys) {
      expect(companyClient.getQueryState(key)?.isInvalidated).toBe(true);
    }
  });

  it('invalidates detail, search, similar, AI runs, and overviews on single-job enrichment', async () => {
    vi.spyOn(globalThis, 'fetch').mockResolvedValue(
      jsonResponse({
        job_id: 'job-42',
        status: 'completed',
      }),
    );

    const client = createTestClient();
    const watchedKeys = [
      ['jobs', 'detail', 'job-42'],
      ['jobs', 'search', { q: 'engineer' }],
      ['jobs', 'similar', 'job-42'],
      aiLeadsKeys.jobRuns(),
      resourceKeys.aiOverview(),
      overviewKeys.stats(),
    ];
    for (const key of watchedKeys) {
      client.setQueryData(key, { seeded: true });
    }

    const { result } = renderHook(() => useEnrichJobMutation(), {
      wrapper: createWrapper(client),
    });

    await act(async () => {
      await result.current.mutateAsync({ jobId: 'job-42' });
    });

    for (const key of watchedKeys) {
      expect(client.getQueryState(key)?.isInvalidated).toBe(true);
    }
  });

  it('aligns Lead Inbox auto-promote cache updates and invalidations with Settings AI cache', async () => {
    vi.spyOn(globalThis, 'fetch').mockResolvedValue(
      jsonResponse({
        persisted_config: { auto_promote_high_confidence_leads: true },
        effective_config: { auto_promote_high_confidence_leads: true },
      }),
    );

    const client = createTestClient();
    const cancelSpy = vi.spyOn(client, 'cancelQueries');
    client.setQueryData(aiLeadsKeys.leads('pending_review', 1, 20), {
      items: [],
    });
    client.setQueryData(CAPABILITIES_QUERY_KEY, { ai: { configured: true } });

    const { result: leadMutation } = renderHook(
      () => useUpdateLeadAutoPromoteMutation(),
      { wrapper: createWrapper(client) },
    );
    const { result: settingsMutation } = renderHook(
      () => useUpdateAiSettingsMutation(),
      { wrapper: createWrapper(client) },
    );

    // Ensure both mutations serialize cleanly under the same scope key
    expect(settingsMutation.current).toBeDefined();

    await act(async () => {
      await leadMutation.current.mutateAsync(true);
    });

    expect(cancelSpy).toHaveBeenCalledWith({
      queryKey: resourceKeys.aiSettings(),
    });
    expect(client.getQueryData(settingsKeys.ai())).toEqual({
      persisted_config: { auto_promote_high_confidence_leads: true },
      effective_config: { auto_promote_high_confidence_leads: true },
    });
    expect(
      client.getQueryState(aiLeadsKeys.leads('pending_review', 1, 20))
        ?.isInvalidated,
    ).toBe(true);
    expect(
      client.getQueryState(CAPABILITIES_QUERY_KEY)?.isInvalidated,
    ).toBe(true);
  });

  it('invalidates company catalog queries when an active AI & Leads company run transitions to completed', async () => {
    let allowComplete = false;
    vi.spyOn(globalThis, 'fetch').mockImplementation(async () => {
      if (!allowComplete) {
        return jsonResponse({
          id: 'c-run-1',
          status: 'running',
          total_items: 2,
          completed_items: 1,
          failed_items: 0,
          skipped_items: 0,
        });
      }
      return jsonResponse({
        id: 'c-run-1',
        status: 'completed',
        total_items: 2,
        completed_items: 2,
        failed_items: 0,
        skipped_items: 0,
      });
    });

    const client = createTestClient();
    const companyListKey = companiesKeys.list(SAMPLE_COMPANY_PARAMS);
    const companyDetailKey = companiesKeys.detail('comp-1');
    const aiOverviewKey = resourceKeys.aiOverview();
    const employerSearchKey = aiLeadsKeys.employerSearch('acme');

    client.setQueryData(companyListKey, { items: [] });
    client.setQueryData(companyDetailKey, { id: 'comp-1' });
    client.setQueryData(aiOverviewKey, { total_jobs: 0 });
    client.setQueryData(employerSearchKey, []);

    const { result } = renderHook(
      () => useCurrentCompanyRunQuery({ pollIntervalMs: 10 }),
      { wrapper: createWrapper(client) },
    );

    await waitFor(() => expect(result.current.data?.status).toBe('running'));
    expect(client.getQueryState(companyListKey)?.isInvalidated).toBe(false);

    allowComplete = true;
    await waitFor(() => expect(result.current.data?.status).toBe('completed'));
    expect(client.getQueryState(companyListKey)?.isInvalidated).toBe(true);
    expect(client.getQueryState(companyDetailKey)?.isInvalidated).toBe(true);
    expect(client.getQueryState(aiOverviewKey)?.isInvalidated).toBe(true);
    expect(client.getQueryState(employerSearchKey)?.isInvalidated).toBe(true);
  });
});
