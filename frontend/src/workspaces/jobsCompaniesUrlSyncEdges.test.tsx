import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { createMemoryHistory } from '@tanstack/react-router';
import { QueryClient } from '@tanstack/react-query';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import App from '@/App';
import { createAppRouter } from '@/router';
import {
  DEFAULT_JOBS_FILTERS,
  filtersFromRouteSearch,
  routeSearchFromFilters,
} from './jobs/jobsModel';
import type { JobListItem } from './jobs/types';
import type { RawCompanyRecord } from './companies/types';

class MockResizeObserver {
  observe() {}
  unobserve() {}
  disconnect() {}
}

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(body === null ? 'null' : JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function makeTestQueryClient() {
  return new QueryClient({
    defaultOptions: {
      queries: { retry: false, gcTime: 0 },
      mutations: { retry: false },
    },
  });
}

const INDUSTRY_CATALOG = {
  industries: [
    {
      code: 'fin',
      label: 'Financial Services',
      children: [
        { code: 'fin_banking', label: 'Banking' },
        { code: 'fin_fintech', label: 'FinTech' },
      ],
    },
    {
      code: 'tech',
      label: 'Technology',
      children: [{ code: 'tech_software', label: 'Software & Cloud' }],
    },
  ],
};

const SKILL_TREE = {
  domains: [
    {
      key: 'engineering',
      label: 'Engineering',
      skills: [
        { id: 'sk-ts', name: 'TypeScript', category: 'language', job_count: 14 },
        { id: 'sk-py', name: 'Python', category: 'language', job_count: 22 },
      ],
    },
  ],
};

const FILTERS_META = {
  sources: [
    { value: 'jobsdb', label: 'JobsDB', count: 12 },
    { value: 'linkedin', label: 'LinkedIn', count: 8 },
  ],
  countries: [
    { value: 'HK', label: 'HK', count: 15 },
    { value: 'SG', label: 'SG', count: 5 },
  ],
  categories: [{ value: 'cat-eng', label: 'Engineering', count: 10 }],
  currencies: [{ value: 'HKD', label: 'HKD', count: 12 }],
};

function makeJob(id: string, title = 'Staff Engineer'): JobListItem {
  return {
    id,
    job_id: id,
    title,
    company_name: 'Acme Holdings',
    company_id: 'comp-99',
    location: 'Hong Kong',
    country_code: 'HK',
    source_site: 'jobsdb',
    original_job_url: `https://example.com/jobs/${id}`,
    posted_date: '2026-12-01',
    employer_kind: 'direct',
    currency_inferred: false,
    salary_min: 60000,
    salary_max: 90000,
    salary_currency: 'HKD',
    salary_period: 'month',
    effective_salary_currency: 'HKD',
    normalized_monthly_salary_min: 60000,
    normalized_monthly_salary_max: 90000,
    description: 'Build reliable distributed web systems.',
    skills: ['TypeScript'],
  };
}

function makeCompany(overrides: Partial<RawCompanyRecord> = {}): RawCompanyRecord {
  return {
    id: 'comp-1',
    name: 'Stripe Asia',
    canonical_employer_name: 'Stripe Asia',
    country_codes: ['SG'],
    employer_kind: 'direct',
    industry_l1_code: 'fin',
    industry_l2_code: 'fin_banking',
    primary_industry_code: 'fin_banking',
    primary_industry_label: 'Banking',
    description: 'Payments infrastructure platform.',
    description_status: 'ready',
    website: 'https://stripe.com',
    job_count: 12,
    active_job_count: 12,
    source_sites: ['mycareersfuture'],
    ...overrides,
  } as RawCompanyRecord;
}

describe('Jobs & Companies URL sync, chip removal, and empty-state reset edges (Wave 21E)', () => {
  beforeEach(() => {
    window.localStorage.clear();
    vi.stubGlobal('ResizeObserver', MockResizeObserver);
    vi.spyOn(window, 'scrollTo').mockImplementation(() => {});
    Object.defineProperty(window, 'matchMedia', {
      writable: true,
      configurable: true,
      value: vi.fn((query: string) => ({
        matches: false,
        media: query,
        onchange: null,
        addListener: vi.fn(),
        removeListener: vi.fn(),
        addEventListener: vi.fn(),
        removeEventListener: vi.fn(),
        dispatchEvent: vi.fn(),
      })),
    });
  });

  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  describe('jobsModel URL query round-trip normalization', () => {
    it('round-trips every URL-backed facet and omits default values when serializing', () => {
      const defaultsSearch = routeSearchFromFilters(DEFAULT_JOBS_FILTERS);
      expect(defaultsSearch).toEqual({});

      const fullFilters = filtersFromRouteSearch({
        q: 'staff engineer',
        retrieval_mode: 'semantic',
        sort_by: 'salary_desc',
        country: 'HK',
        direct_only: true,
        fold_duplicates: false,
        industry: 'fin',
        sub_industry: 'fin_banking',
        source_site: 'jobsdb,linkedin',
        skill_ids: 'sk-ts,sk-py',
        company_id: 'comp-99',
        company_name: 'Acme Holdings',
        category: 'cat-eng',
        currency: 'HKD',
        min_salary: 50000,
        max_salary: 120000,
      });

      expect(fullFilters).toMatchObject({
        q: 'staff engineer',
        retrievalMode: 'semantic',
        sortBy: 'salary_desc',
        country: 'HK',
        directOnly: true,
        foldDuplicates: false,
        industryL1: 'fin',
        industryL2: 'fin_banking',
        sources: ['jobsdb', 'linkedin'],
        skillIds: ['sk-ts', 'sk-py'],
        companyId: 'comp-99',
        companyName: 'Acme Holdings',
        categoryIds: ['cat-eng'],
        currency: 'HKD',
        salaryMin: '50000',
        salaryMax: '120000',
      });

      const serialized = routeSearchFromFilters(fullFilters, {
        job_id: 'job-42',
      });
      expect(serialized).toEqual({
        q: 'staff engineer',
        retrieval_mode: 'semantic',
        sort_by: 'salary_desc',
        country: 'HK',
        direct_only: true,
        fold_duplicates: false,
        industry: 'fin',
        sub_industry: 'fin_banking',
        source_site: 'jobsdb,linkedin',
        skill_ids: 'sk-ts,sk-py',
        company_id: 'comp-99',
        company_name: 'Acme Holdings',
        category: 'cat-eng',
        currency: 'HKD',
        min_salary: 50000,
        max_salary: 120000,
        job_id: 'job-42',
      });
    });

    it('normalizes invalid enums, drops negative salary bounds, and preserves standalone sub_industry and company_id', () => {
      const normalized = filtersFromRouteSearch({
        retrieval_mode: 'VECTOR' as never,
        sort_by: 'UNKNOWN' as never,
        country: 'JP',
        direct_only: false,
        fold_duplicates: true,
        sub_industry: 'fin_banking',
        min_salary: -500,
        max_salary: -10,
        company_id: 'comp-only',
      });

      expect(normalized.retrievalMode).toBe('hybrid');
      expect(normalized.sortBy).toBe('relevance');
      expect(normalized.country).toBe('ALL');
      expect(normalized.directOnly).toBe(false);
      expect(normalized.foldDuplicates).toBe(true);
      expect(normalized.industryL1).toBe('');
      expect(normalized.industryL2).toBe('fin_banking');
      expect(normalized.salaryMin).toBe('');
      expect(normalized.salaryMax).toBe('');
      expect(normalized.companyId).toBe('comp-only');
      expect(normalized.companyName).toBe('');

      const backToRoute = routeSearchFromFilters(normalized);
      expect(backToRoute).toEqual({
        sub_industry: 'fin_banking',
        company_id: 'comp-only',
      });
    });
  });

  it('JobsWorkspace removes individual chips while preserving unapplied draft query and resets zero results while keeping retrieval_mode', async () => {
    const user = userEvent.setup();
    const searchBodies: Array<Record<string, unknown>> = [];
    let returnEmpty = false;

    const fetchMock = vi.fn(
      async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
        const url = new URL(
          typeof input === 'string'
            ? input
            : input instanceof URL
              ? input.toString()
              : input.url,
          'http://localhost',
        );
        const path = url.pathname;
        if (path === '/api/jobs/search') {
          const body = init?.body
            ? (JSON.parse(String(init.body)) as Record<string, unknown>)
            : {};
          searchBodies.push(body);
          const jobs = returnEmpty ? [] : [makeJob('job-1')];
          return jsonResponse({
            jobs,
            total: jobs.length,
            page: 1,
            page_size: 25,
            total_pages: jobs.length > 0 ? 1 : 0,
            facets: {},
            request_id: `req-${searchBodies.length}`,
          });
        }
        if (path === '/api/jobs/filters') {
          return jsonResponse(FILTERS_META);
        }
        if (path === '/api/job-intelligence/skills/tree') {
          return jsonResponse(SKILL_TREE);
        }
        if (path === '/api/companies/industries') {
          return jsonResponse(INDUSTRY_CATALOG);
        }
        if (path === '/api/jobs/job-1') {
          return jsonResponse({
            ...makeJob('job-1'),
            description: 'Full description for job 1.',
          });
        }
        if (path === '/api/jobs/job-1/similar') {
          return jsonResponse({ jobs: [] });
        }
        if (path === '/api/companies') {
          return jsonResponse({
            items: [],
            companies: [],
            total: 0,
            page: 1,
            page_size: 25,
            total_pages: 0,
          });
        }
        if (path === '/api/companies/enrichment-runs/current') {
          return jsonResponse(null);
        }
        return jsonResponse({});
      },
    );
    vi.stubGlobal('fetch', fetchMock);

    const history = createMemoryHistory({
      initialEntries: [
        '/jobs?q=architect&retrieval_mode=semantic&sort_by=salary_desc&country=HK&direct_only=true&fold_duplicates=false&source_site=jobsdb&skill_ids=sk-ts&company_id=comp-99&category=cat-eng&currency=HKD&min_salary=50000&max_salary=100000&job_id=job-1',
      ],
    });
    const router = createAppRouter(history);

    render(<App router={router} queryClient={makeTestQueryClient()} />);

    const searchInput = await screen.findByRole('textbox', {
      name: 'Search jobs',
    });
    await waitFor(() => expect(searchBodies.length).toBeGreaterThanOrEqual(1));

    // Initial API payload reflects every URL param inside scope.layers[0].
    expect(searchBodies[0]).toMatchObject({
      retrieval_mode: 'semantic',
      sort_by: 'salary_desc',
      fold_duplicates: false,
      scope: {
        layers: [
          {
            client_id: 'primary',
            text_expression: 'architect',
            structured_filters: {
              country_code: 'HK',
              direct_employers_only: true,
              employer_kind: 'direct',
              source_site: 'jobsdb',
              skill_ids: ['sk-ts'],
              company_id: 'comp-99',
              source_classification_ids: ['cat-eng'],
              effective_salary_currency: 'HKD',
              salary_min: 50000,
              salary_max: 100000,
            },
          },
        ],
      },
    });

    // Type an unapplied draft edit without submitting.
    await user.type(searchInput, ' lead');
    expect(searchInput).toHaveValue('architect lead');

    // Removing Country chip drops country + stale job_id from URL and API while keeping unapplied draft q.
    const removeCountryBtn = await screen.findByRole('button', {
      name: 'Remove Country: HK',
    });
    const beforeRemoveCount = searchBodies.length;
    await user.click(removeCountryBtn);

    await waitFor(() => {
      expect(searchBodies.length).toBeGreaterThan(beforeRemoveCount);
      expect(router.state.location.search).not.toHaveProperty('country');
      expect(router.state.location.search).not.toHaveProperty('job_id');
    });
    const afterCountryRemoval = searchBodies[searchBodies.length - 1] as {
      retrieval_mode: string;
      scope: {
        layers: Array<{
          text_expression: string;
          structured_filters: Record<string, unknown>;
        }>;
      };
    };
    expect(afterCountryRemoval.retrieval_mode).toBe('semantic');
    expect(afterCountryRemoval.scope.layers[0]?.text_expression).toBe(
      'architect',
    );
    expect(
      afterCountryRemoval.scope.layers[0]?.structured_filters,
    ).not.toHaveProperty('country_code');
    expect(searchInput).toHaveValue('architect lead');

    // Remove remaining individual facet chips cleanly.
    const chipRemovalChecks: Array<{ label: RegExp; omittedKey: string }> = [
      { label: /^Remove Direct/i, omittedKey: 'direct_only' },
      { label: /^Remove Duplicates/i, omittedKey: 'fold_duplicates' },
      { label: /^Remove Source:/i, omittedKey: 'source_site' },
      { label: /^Remove Skill:/i, omittedKey: 'skill_ids' },
      { label: /^Remove Company:/i, omittedKey: 'company_id' },
      { label: /^Remove Category:/i, omittedKey: 'category' },
      { label: /^Remove Salary:/i, omittedKey: 'min_salary' },
    ];

    for (const check of chipRemovalChecks) {
      const btn = await screen.findByRole('button', { name: check.label });
      await user.click(btn);
      await waitFor(() => {
        expect(router.state.location.search).not.toHaveProperty(
          check.omittedKey,
        );
      });
    }
    expect(router.state.location.search).not.toHaveProperty('max_salary');
    expect(router.state.location.search).not.toHaveProperty('currency');

    // Trigger zero-result state via Clear search query + new query returning empty, then Reset filters.
    returnEmpty = true;
    await user.click(
      screen.getByRole('button', { name: 'Clear search query' }),
    );
    await waitFor(() => {
      expect(searchInput).toHaveValue('');
      expect(router.state.location.search).not.toHaveProperty('q');
    });

    const resetButton = await screen.findByRole('button', {
      name: 'Reset filters',
    });
    await user.click(resetButton);

    await waitFor(() => {
      expect(router.state.location.search).toEqual({
        retrieval_mode: 'semantic',
      });
    });

    // Clear search query when applied q is empty only clears the draft value.
    const countBeforeDraftClear = searchBodies.length;
    await user.type(searchInput, 'pending');
    expect(searchInput).toHaveValue('pending');
    await user.click(
      screen.getByRole('button', { name: 'Clear search query' }),
    );
    expect(searchInput).toHaveValue('');
    expect(searchBodies.length).toBe(countBeforeDraftClear);
  });

  it('JobsWorkspace restores URL filters via browser history.back()', async () => {
    const user = userEvent.setup();
    const searchBodies: Array<Record<string, unknown>> = [];

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = new URL(
          typeof input === 'string'
            ? input
            : input instanceof URL
              ? input.toString()
              : input.url,
          'http://localhost',
        );
        if (url.pathname === '/api/jobs/search') {
          const body = init?.body
            ? (JSON.parse(String(init.body)) as Record<string, unknown>)
            : {};
          searchBodies.push(body);
          return jsonResponse({
            jobs: [makeJob('job-1')],
            total: 1,
            page: 1,
            page_size: 25,
            total_pages: 1,
            facets: {},
            request_id: `req-${searchBodies.length}`,
          });
        }
        if (url.pathname === '/api/jobs/filters') {
          return jsonResponse(FILTERS_META);
        }
        if (url.pathname === '/api/job-intelligence/skills/tree') {
          return jsonResponse(SKILL_TREE);
        }
        if (url.pathname === '/api/companies/industries') {
          return jsonResponse(INDUSTRY_CATALOG);
        }
        if (url.pathname === '/api/jobs/job-1') {
          return jsonResponse({
            ...makeJob('job-1'),
            description: 'Description',
          });
        }
        if (url.pathname === '/api/jobs/job-1/similar') {
          return jsonResponse({ jobs: [] });
        }
        return jsonResponse({});
      }),
    );

    const history = createMemoryHistory({
      initialEntries: ['/jobs?country=HK&q=backend'],
    });
    const router = createAppRouter(history);

    render(<App router={router} queryClient={makeTestQueryClient()} />);

    const searchInput = await screen.findByRole('textbox', {
      name: 'Search jobs',
    });
    expect(searchInput).toHaveValue('backend');

    // Push a second history entry representing a different filter state.
    await act(async () => {
      await router.navigate({
        to: '/jobs',
        search: { country: 'SG', q: 'frontend' },
        replace: false,
      });
    });

    await waitFor(() => {
      expect(searchInput).toHaveValue('frontend');
      expect(
        screen.getByRole('button', { name: 'Remove Country: SG' }),
      ).toBeInTheDocument();
    });

    // Navigating back restores previous URL filters cleanly.
    await act(async () => {
      history.back();
    });

    await waitFor(() => {
      expect(router.state.location.search).toMatchObject({
        country: 'HK',
        q: 'backend',
      });
      expect(searchInput).toHaveValue('backend');
      expect(
        screen.getByRole('button', { name: 'Remove Country: HK' }),
      ).toBeInTheDocument();
    });

    // Removing the chip keeps input and URL in sync cleanly.
    await user.click(screen.getByRole('button', { name: 'Remove Country: HK' }));
    await waitFor(() => {
      expect(router.state.location.search).not.toHaveProperty('country');
      expect(router.state.location.search).toMatchObject({ q: 'backend' });
    });
  });

  it('CompaniesWorkspace normalizes invalid URL params and preserves active filters on sheet dismiss, L2->L1 reset, Clear filters, and history.back()', async () => {
    const user = userEvent.setup();
    const companyRequests: URL[] = [];
    let returnEmpty = false;

    const stripe = makeCompany();

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL) => {
        const url = new URL(
          typeof input === 'string'
            ? input
            : input instanceof URL
              ? input.toString()
              : input.url,
          'http://localhost',
        );
        if (url.pathname === '/api/companies/industries') {
          return jsonResponse(INDUSTRY_CATALOG);
        }
        if (url.pathname === '/api/companies/enrichment-runs/current') {
          return jsonResponse(null);
        }
        if (url.pathname === '/api/companies/comp-1') {
          return jsonResponse(stripe);
        }
        if (url.pathname === '/api/companies') {
          companyRequests.push(url);
          const rows = returnEmpty ? [] : [stripe];
          return jsonResponse({
            items: rows,
            companies: rows,
            total: rows.length,
            page: 1,
            page_size: 25,
            total_pages: rows.length > 0 ? 1 : 0,
          });
        }
        return jsonResponse({});
      }),
    );

    // 1. Invalid URL params normalize safely without leaking bogus values to API.
    const invalidHistory = createMemoryHistory({
      initialEntries: [
        '/companies?country=JP&employer_kind=bogus&industry=unknown_code',
      ],
    });
    const invalidRouter = createAppRouter(invalidHistory);
    const invalidView = render(
      <App router={invalidRouter} queryClient={makeTestQueryClient()} />,
    );

    await waitFor(() => expect(companyRequests.length).toBeGreaterThanOrEqual(1));
    const initialUrl = companyRequests[0];
    expect(initialUrl.searchParams.get('country_code')).toBeNull();
    expect(initialUrl.searchParams.get('employer_kind')).toBeNull();
    expect(initialUrl.searchParams.get('industry_code')).toBeNull();

    expect(
      screen.getByRole('combobox', { name: 'Filter by country' }),
    ).toHaveValue('all');
    expect(
      screen.getByRole('combobox', { name: 'Filter by employer kind' }),
    ).toHaveValue('all');
    invalidView.unmount();

    // 2. Deep-link sheet dismiss preserves filters; L2->L1 reset updates URL to ?industry=fin.
    companyRequests.length = 0;
    const history = createMemoryHistory({
      initialEntries: [
        '/companies?q=Stripe&country=SG&employer_kind=direct&industry=fin_banking&company_id=comp-1',
      ],
    });
    const router = createAppRouter(history);
    render(<App router={router} queryClient={makeTestQueryClient()} />);

    const dialog = await screen.findByRole('dialog');
    expect(
      within(dialog).getByRole('heading', { name: 'Stripe Asia' }),
    ).toBeInTheDocument();

    // Dismissing the EmployerDetailSheet clears only company_id from URL.
    await user.keyboard('{Escape}');
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
      expect(router.state.location.search).toEqual({
        q: 'Stripe',
        country: 'SG',
        employer_kind: 'direct',
        industry: 'fin_banking',
      });
    });

    // Clearing Sub-Industry back to all L1 updates URL to ?industry=fin and drops sub_industry from API.
    const subIndustrySelect = await screen.findByRole('combobox', {
      name: /sub-industry/i,
    });
    await waitFor(() => expect(subIndustrySelect).toHaveValue('fin_banking'));
    const countBeforeL2Clear = companyRequests.length;
    fireEvent.change(subIndustrySelect, { target: { value: '' } });

    await waitFor(() => {
      expect(router.state.location.search).toEqual({
        q: 'Stripe',
        country: 'SG',
        employer_kind: 'direct',
        industry: 'fin',
      });
      expect(companyRequests.length).toBeGreaterThan(countBeforeL2Clear);
    });
    const afterL2ClearUrl = companyRequests[companyRequests.length - 1];
    expect(afterL2ClearUrl.searchParams.get('industry_code')).toBe('fin');
    expect(afterL2ClearUrl.searchParams.get('country_code')).toBe('SG');
    expect(afterL2ClearUrl.searchParams.get('employer_kind')).toBe('direct');

    // 3. Zero-result state with status tab + filters: Clear filters resets tab, inputs, and URL.
    returnEmpty = true;
    const needsDescTab = screen.getByRole('tab', {
      name: 'Needs Description',
    });
    await user.click(needsDescTab);

    const emptyHeading = await screen.findByText('No employers found');
    const emptyCard = emptyHeading.parentElement?.parentElement;
    expect(emptyCard).not.toBeNull();
    const clearBtn = within(emptyCard as HTMLElement).getByRole('button', {
      name: 'Clear filters',
    });
    await user.click(clearBtn);

    await waitFor(() => {
      expect(screen.getByRole('tab', { name: 'All' })).toHaveAttribute(
        'aria-selected',
        'true',
      );
      expect(
        screen.getByRole('textbox', { name: 'Search employers' }),
      ).toHaveValue('');
      expect(router.state.location.search).toEqual({});
    });

    // 4. Browser history.back() restores prior URL filters on /companies.
    await act(async () => {
      await router.navigate({
        to: '/companies',
        search: { country: 'HK', employer_kind: 'agency' },
        replace: false,
      });
    });
    await waitFor(() => {
      expect(
        screen.getByRole('combobox', { name: 'Filter by country' }),
      ).toHaveValue('HK');
      expect(
        screen.getByRole('combobox', { name: 'Filter by employer kind' }),
      ).toHaveValue('agency');
    });

    await act(async () => {
      history.back();
    });
    await waitFor(() => {
      expect(router.state.location.search).toEqual({});
      expect(
        screen.getByRole('combobox', { name: 'Filter by country' }),
      ).toHaveValue('all');
      expect(
        screen.getByRole('combobox', { name: 'Filter by employer kind' }),
      ).toHaveValue('all');
    });
  });
});
