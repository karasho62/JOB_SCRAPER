import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import {
  Outlet,
  RouterProvider,
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
} from '@tanstack/react-router';
import { act, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import type { CompaniesRouteSearch, JobsRouteSearch } from '@/router';
import { CompaniesWorkspace } from './companies/CompaniesWorkspace';
import { decodeCompaniesListResponse } from './companies/useCompanies';
import JobsWorkspace from './jobs/JobsWorkspace';
import { ManualJobExitContext } from './jobs/manualJobExitGuard';
import { decodeJobSearchResponse } from './jobs/useJobsSearch';

class ResizeObserverShim {
  observe() {}
  unobserve() {}
  disconnect() {}
}

beforeAll(() => {
  if (typeof globalThis.ResizeObserver === 'undefined') {
    globalThis.ResizeObserver =
      ResizeObserverShim as unknown as typeof ResizeObserver;
  }
  if (!Element.prototype.scrollIntoView) {
    Element.prototype.scrollIntoView = () => {};
  }
});

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(body === null ? 'null' : JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function makeJobRow(id: string, title: string) {
  return {
    id,
    job_id: `jobsdb:${id}`,
    title,
    company_id: 'comp-1',
    company_name: 'Acme Cloud',
    location: 'Hong Kong',
    country_code: 'HK',
    source_site: 'jobsdb',
    employer_kind: 'direct',
    salary_range: 'Competitive',
    posted_date: '2026-06-15T00:00:00Z',
    skills: [],
  };
}

function makeCompanyRow(id: string, name: string) {
  return {
    id,
    company_id: id,
    name,
    canonical_employer_id: `ce-${id}`,
    canonical_employer_name: name,
    employer_kind: 'direct',
    source_site: 'jobsdb',
    grouped_sources: ['jobsdb', 'jobstreet_sg'],
    countries: ['HK', 'SG'],
    location: 'Hong Kong',
    primary_industry_code: 'fin_banking',
    primary_industry_label: 'Banking',
    job_count: 2,
    linked_companies: [],
    created_at: '2026-06-01T00:00:00Z',
    updated_at: '2026-06-01T00:00:00Z',
  };
}

function renderWorkspaceRouter(initialPath: string) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false, gcTime: 0 },
      mutations: { retry: false },
    },
  });
  const noopExitGuard = () => () => {};

  const rootRoute = createRootRoute({ component: () => <Outlet /> });
  const jobsRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/jobs',
    validateSearch: (raw: Record<string, unknown>): JobsRouteSearch =>
      raw as JobsRouteSearch,
    component: () => (
      <ManualJobExitContext.Provider value={noopExitGuard}>
        <JobsWorkspace />
      </ManualJobExitContext.Provider>
    ),
  });
  const companiesRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/companies',
    validateSearch: (raw: Record<string, unknown>): CompaniesRouteSearch =>
      raw as CompaniesRouteSearch,
    component: () => <CompaniesWorkspace />,
  });

  const routeTree = rootRoute.addChildren([jobsRoute, companiesRoute]);
  const history = createMemoryHistory({ initialEntries: [initialPath] });
  const router = createRouter({ routeTree, history });

  const utils = render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );

  return { ...utils, router };
}

describe('Jobs & Companies filter, URL sync, pagination, and payload boundaries', () => {
  beforeEach(() => {
    vi.spyOn(window, 'scrollTo').mockImplementation(() => {});
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('rejects duplicate job IDs, non-finite numbers, and array top-level payloads in search and company decoders', () => {
    expect(() =>
      decodeJobSearchResponse(
        {
          jobs: [makeJobRow('dup-1', 'Role A'), makeJobRow('dup-1', 'Role B')],
          total: 2,
          page: 1,
          page_size: 25,
          total_pages: 1,
        },
        { page: 1, pageSize: 25 },
        'req-dup',
      ),
    ).toThrow(/duplicate job ID/);

    expect(() =>
      decodeJobSearchResponse(
        {
          jobs: [],
          total: Number.NaN,
          page: 1,
          page_size: 25,
          total_pages: 0,
        },
        { page: 1, pageSize: 25 },
      ),
    ).toThrow(/total must be a non-negative integer/);

    expect(() =>
      decodeCompaniesListResponse([], { page: 1, pageSize: 25 }),
    ).toThrow(/Invalid companies list response payload/);

    expect(() =>
      decodeCompaniesListResponse(
        {
          items: [],
          total: 10,
          page: Number.POSITIVE_INFINITY,
          page_size: 25,
          total_pages: 1,
        },
        { page: 1, pageSize: 25 },
      ),
    ).toThrow(/page must be a positive integer/);

    const emptyJobs = decodeJobSearchResponse(
      { jobs: [], total: 0 },
      { page: 1, pageSize: 25 },
    );
    expect(emptyJobs.total_pages).toBe(0);
    expect(emptyJobs.page).toBe(1);
  });

  it('resets Jobs pagination on filter commit, syncs external URL changes, clamps shrunk pages, and recovers from malformed search responses', async () => {
    const user = userEvent.setup();
    const searchPages: number[] = [];
    const searchQueries: Array<string | undefined> = [];
    let emitShrunkEmptyPage2 = false;
    let emitMalformedNext = false;

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = new URL(
          typeof input === 'string'
            ? input
            : input instanceof URL
              ? input.href
              : input.url,
          'http://localhost',
        );
        if (url.pathname === '/api/jobs/filters') {
          return jsonResponse({
            locations: [],
            regions: ['HK', 'SG'],
            industries: [],
            source_classifications: [],
            employment_types: [],
          });
        }
        if (url.pathname === '/api/companies/industries') {
          return jsonResponse({ industries: [] });
        }
        if (url.pathname === '/api/job-intelligence/skills/tree') {
          return jsonResponse({ nodes: [] });
        }
        if (url.pathname === '/api/jobs/search') {
          const payload = init?.body
            ? (JSON.parse(String(init.body)) as {
                page?: number;
                scope?: { layers?: Array<{ text_expression?: string }> };
              })
            : {};
          const reqPage = payload.page ?? 1;
          searchPages.push(reqPage);
          searchQueries.push(payload.scope?.layers?.[0]?.text_expression);

          if (emitMalformedNext) {
            return jsonResponse({
              jobs: 'not-an-array',
              total: 1,
              page: reqPage,
              page_size: 25,
              total_pages: 1,
            });
          }

          if (emitShrunkEmptyPage2) {
            return jsonResponse({
              jobs: [],
              total: 0,
              page: reqPage,
              page_size: 25,
              total_pages: 0,
              facets: {},
            });
          }

          return jsonResponse({
            jobs: [makeJobRow(`job-p${reqPage}`, `Platform Engineer p${reqPage}`)],
            total: 40,
            page: reqPage,
            page_size: 25,
            total_pages: 2,
            facets: {},
          });
        }
        if (url.pathname.startsWith('/api/jobs/job-p') && url.pathname.endsWith('/similar')) {
          return jsonResponse({ recommendations: [] });
        }
        if (url.pathname.startsWith('/api/jobs/job-p')) {
          const id = url.pathname.split('/').pop() ?? 'job-p1';
          return jsonResponse(makeJobRow(id, `Platform Engineer ${id}`));
        }
        return jsonResponse({});
      }),
    );

    const { router } = renderWorkspaceRouter('/jobs?q=python');
    expect(await screen.findByText('Platform Engineer p1')).toBeInTheDocument();

    // Advance to page 2 -> Enter new search -> page resets to 1 & URL updates
    await user.click(screen.getByRole('button', { name: 'Next' }));
    await screen.findByText('Platform Engineer p2');
    expect(searchPages[searchPages.length - 1]).toBe(2);

    const searchInput = screen.getByLabelText('Search jobs');
    await user.clear(searchInput);
    await user.type(searchInput, 'golang{Enter}');
    await waitFor(() => expect(searchPages[searchPages.length - 1]).toBe(1));
    expect(searchQueries[searchQueries.length - 1]).toBe('golang');
    expect(router.state.location.searchStr).toContain('q=golang');

    // External URL clear resets draft + applied search and returns to page 1
    await user.click(screen.getByRole('button', { name: 'Next' }));
    await screen.findByText('Platform Engineer p2');
    await act(async () => {
      await router.navigate({ to: '/jobs', search: {} });
    });
    await waitFor(() => expect(searchInput).toHaveValue(''));
    expect(searchPages[searchPages.length - 1]).toBe(1);

    // Out-of-range page 2 returning total=0 auto-clamps back to page 1 and shows empty state
    emitShrunkEmptyPage2 = true;
    await user.click(screen.getByRole('button', { name: 'Next' }));
    expect(
      await screen.findByText('No jobs match the current filters.'),
    ).toBeInTheDocument();
    await waitFor(() => expect(searchPages[searchPages.length - 1]).toBe(1));

    // Malformed search payload surfaces inline Retry and recovers cleanly once fixed
    emitShrunkEmptyPage2 = false;
    emitMalformedNext = true;
    await user.type(searchInput, 'rust{Enter}');
    expect(
      await screen.findByText(/Invalid job search response: jobs must be an array\./),
    ).toBeInTheDocument();

    emitMalformedNext = false;
    await user.click(screen.getByRole('button', { name: 'Retry' }));
    await screen.findByText('Platform Engineer p1');
  });

  it('resets Companies pagination on tab/select/search changes, hydrates async ?industry= L2 filter, and recovers from malformed directory payloads', async () => {
    const user = userEvent.setup();
    const companyCalls: Array<{
      page: string | null;
      status: string | null;
      country: string | null;
      kind: string | null;
      industry: string | null;
      q: string | null;
    }> = [];
    let emitMalformedCompanies = false;

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL) => {
        const url = new URL(
          typeof input === 'string'
            ? input
            : input instanceof URL
              ? input.href
              : input.url,
          'http://localhost',
        );
        if (url.pathname === '/api/companies/industries') {
          return jsonResponse({
            industries: [
              {
                code: 'fin',
                name_en: 'Financial Services',
                name_zh_hk: '金融服務',
                children: [
                  {
                    code: 'fin_banking',
                    name_en: 'Banking',
                    name_zh_hk: '銀行業',
                  },
                ],
              },
            ],
          });
        }
        if (url.pathname === '/api/companies/enrichment-runs/current') {
          return jsonResponse(null);
        }
        if (url.pathname === '/api/companies') {
          companyCalls.push({
            page: url.searchParams.get('page'),
            status: url.searchParams.get('status'),
            country: url.searchParams.get('country_code'),
            kind: url.searchParams.get('employer_kind'),
            industry: url.searchParams.get('industry_code'),
            q: url.searchParams.get('q'),
          });

          if (emitMalformedCompanies) {
            return jsonResponse({
              items: 'corrupted',
              total: 1,
              page: 1,
              page_size: 25,
              total_pages: 1,
            });
          }

          const p = Number(url.searchParams.get('page') ?? '1');
          return jsonResponse({
            items: [makeCompanyRow(`c-${p}`, `FinBank Page ${p}`)],
            total: 40,
            page: p,
            page_size: 25,
            total_pages: 2,
          });
        }
        return jsonResponse({});
      }),
    );

    const { router } = renderWorkspaceRouter('/companies?industry=fin_banking');
    expect(await screen.findByText('FinBank Page 1')).toBeInTheDocument();

    // Async ?industry=fin_banking hydration resolves L2 selection and filters API calls
    await waitFor(() =>
      expect(companyCalls.some((c) => c.industry === 'fin_banking')).toBe(true),
    );

    // Move to page 2, then verify status tab resets page -> 1
    await user.click(screen.getByRole('button', { name: 'Next' }));
    await screen.findByText('FinBank Page 2');
    expect(companyCalls[companyCalls.length - 1]?.page).toBe('2');

    await user.click(screen.getByRole('tab', { name: 'Enriched' }));
    await waitFor(() => {
      const last = companyCalls[companyCalls.length - 1];
      expect(last?.page).toBe('1');
      expect(last?.status).toBe('ready');
    });

    // External URL clearing ?industry resets industry + page back to clean state
    await user.click(screen.getByRole('button', { name: 'Next' }));
    await screen.findByText('FinBank Page 2');
    await act(async () => {
      await router.navigate({ to: '/companies', search: {} });
    });
    await waitFor(() => {
      const last = companyCalls[companyCalls.length - 1];
      expect(last?.page).toBe('1');
      expect(last?.industry).toBeNull();
    });

    // Country change + Clear filters reset page cleanly
    await user.click(screen.getByRole('button', { name: 'Next' }));
    await screen.findByText('FinBank Page 2');
    await user.selectOptions(screen.getByLabelText('Filter by country'), 'SG');
    await waitFor(() => {
      const last = companyCalls[companyCalls.length - 1];
      expect(last?.page).toBe('1');
      expect(last?.country).toBe('SG');
    });

    // Malformed payload surfaces Retry alert and recovers on click
    emitMalformedCompanies = true;
    await user.click(screen.getByRole('button', { name: 'Clear filters' }));
    expect(
      await screen.findByText(/Invalid companies list response: items must be an array\./),
    ).toBeInTheDocument();

    emitMalformedCompanies = false;
    await user.click(screen.getByRole('button', { name: 'Retry' }));
    await screen.findByText('FinBank Page 1');
  });
});
