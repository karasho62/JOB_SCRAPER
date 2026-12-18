import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import {
  RouterProvider,
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  Outlet,
} from '@tanstack/react-router';
import { act, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { ManualJobExitContext } from './manualJobExitGuard';
import type { JobsRouteSearch } from '@/router';
import {
  DEFAULT_JOBS_FILTERS,
  SORT_BY_OPTIONS,
  areFiltersEqual,
  buildJobSearchRequest,
  countUnappliedFilterChanges,
  filtersFromRouteSearch,
  getJobSkillChips,
  resolveJobSourceKey,
  routeSearchFromFilters,
} from './jobsModel';
import JobsWorkspace from './JobsWorkspace';
import type { JobDetailRecord, JobListItem } from './types';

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

interface RecordedSearchCall {
  url: string;
  method: string;
  body: Record<string, unknown>;
  headers: Record<string, string>;
}

const JOB_1_SUMMARY: JobListItem = {
  id: '11111111-1111-4111-8111-111111111111',
  job_id: 'jobsdb:8001',
  title: 'Staff Python Platform Engineer',
  company_id: 'aaaa1111-1111-4111-8111-111111111111',
  company_name: 'FinCore Labs',
  location: 'Singapore',
  country_code: 'SG',
  source_site: 'jobsdb',
  employer_kind: 'direct',
  company_industry_code: 'fintech_payments',
  effective_salary_currency: 'SGD',
  currency_inferred: true,
  normalized_monthly_salary_min: 11000,
  normalized_monthly_salary_max: 14000,
  salary_min: 11000,
  salary_max: 14000,
  salary_currency: null,
  salary_range: '$11,000 - $14,000 per month',
  posted_date: '2026-06-15T00:00:00Z',
  ai_summary: 'Leads Python distributed trading data pipelines across SG and HK.',
  skills: ['Python', 'PostgreSQL'],
  alternate_sources: [
    {
      id: 'dup-1',
      job_id: 'jobstreet_sg:9901',
      source_site: 'jobstreet_sg',
      country_code: 'SG',
      title: 'Staff Python Platform Engineer',
      original_job_url: 'https://sg.jobstreet.com/job/9901',
      similarity: 0.94,
    },
  ],
};

const JOB_2_SOCIAL_SUMMARY: JobListItem = {
  id: '22222222-2222-4222-8222-222222222222',
  job_id: 'social_post:li-42',
  title: 'Founding AI Engineer (Hiring Direct)',
  company_id: 'bbbb2222-2222-4222-8222-222222222222',
  company_name: 'Harbour AI',
  location: 'Central, Hong Kong',
  country_code: 'HK',
  source_site: 'linkedin',
  job_origin: 'social_post',
  employer_kind: 'direct',
  effective_salary_currency: 'HKD',
  currency_inferred: false,
  normalized_monthly_salary_min: 70000,
  normalized_monthly_salary_max: 90000,
  posted_date: '2026-06-18T00:00:00Z',
  ai_summary: 'Build production RAG pipelines with the CTO.',
  skills: ['TypeScript', 'Python'],
  hiring_contact_evidence: {
    author_name: 'Alex Chan',
    author_headline: 'CTO & Co-Founder at Harbour AI',
    author_profile_url: 'https://www.linkedin.com/in/alex-chan-cto',
    post_url: 'https://www.linkedin.com/feed/update/urn:li:activity:999',
    application_cta: 'DM Alex on LinkedIn with your GitHub or email jobs@harbour.ai.',
  },
};

const JOB_3_MANUAL_SUMMARY: JobListItem = {
  id: '33333333-3333-4333-8333-333333333333',
  job_id: 'manual:m-101',
  title: 'Principal Data Architect',
  company_id: 'cccc3333-3333-4333-8333-333333333333',
  company_name: 'Apex Clearing',
  location: 'Hong Kong',
  country_code: 'HK',
  origin: 'manual',
  source_site: 'manual',
  manual_editable: true,
  effective_salary_currency: 'HKD',
  currency_inferred: false,
  salary_currency: 'HKD',
  salary_min: 85000,
  salary_max: 105000,
  posted_date: '2026-06-19T00:00:00Z',
  ai_summary: 'Manual executive brief for core ledger modernization.',
};

const JOB_DETAILS: Record<string, JobDetailRecord> = {
  [JOB_1_SUMMARY.id]: {
    ...JOB_1_SUMMARY,
    company_id: 'aaaa1111-1111-4111-8111-111111111111',
    created_at: '2026-06-15T00:00:00Z',
    updated_at: '2026-06-16T00:00:00Z',
    enrichment_eligibility: 'pending',
    job_intelligence_freshness: 'current',
    manual_editable: false,
    origin: 'source',
    original_job_url: 'https://hk.jobsdb.com/job/8001',
    description:
      '<p>Build resilient <strong>Python</strong> services.</p><script>window.__xss = true;</script>',
    skill_state: {
      job_id: JOB_1_SUMMARY.id,
      skills: [
        {
          code: 'python',
          name: 'Python',
          confidence: 0.95,
          mention_count: 3,
          provenance: {},
          source: 'ai',
        },
        {
          code: 'postgresql',
          name: 'PostgreSQL',
          confidence: 0.9,
          mention_count: 2,
          provenance: {},
          source: 'ai',
        },
      ],
    },
    experience_min_years: 5,
    experience_max_years: 8,
    experience_evidence: ['5+ years production Python'],
  },
  [JOB_2_SOCIAL_SUMMARY.id]: {
    ...JOB_2_SOCIAL_SUMMARY,
    company_id: 'bbbb2222-2222-4222-8222-222222222222',
    created_at: '2026-06-18T00:00:00Z',
    updated_at: '2026-06-18T00:00:00Z',
    enrichment_eligibility: 'pending',
    job_intelligence_freshness: 'not_enriched',
    manual_editable: false,
    origin: 'social_post',
    description: '<p>Join our small engineering team building vertical AI agents.</p>',
  },
  [JOB_3_MANUAL_SUMMARY.id]: {
    ...JOB_3_MANUAL_SUMMARY,
    company_id: 'cccc3333-3333-4333-8333-333333333333',
    created_at: '2026-06-19T00:00:00Z',
    updated_at: '2026-06-19T00:00:00Z',
    enrichment_eligibility: 'pending',
    job_intelligence_freshness: 'not_enriched',
    manual_editable: true,
    origin: 'manual',
    description: 'Manual executive specification.',
  },
};

function makeJsonResponse(
  body: unknown,
  options?: { status?: number; requestId?: string },
) {
  const status = options?.status ?? 200;
  const headers = new Headers({
    'Content-Type': 'application/json',
    'X-Request-ID': options?.requestId ?? 'req-test-diag-900',
  });
  return new Response(JSON.stringify(body), { status, headers });
}

interface MockApiController {
  searchCalls: RecordedSearchCall[];
  detailCalls: string[];
  similarCalls: string[];
  industriesCalls: number;
  enrichCalls: RecordedSearchCall[];
  manualCalls: RecordedSearchCall[];
  exportCalls: RecordedSearchCall[];
  failNextSearch: boolean;
}

function installMockApi(overrides?: { failFirstSearch?: boolean }): MockApiController {
  const jobDetails: Record<string, JobDetailRecord> = { ...JOB_DETAILS };
  const controller: MockApiController = {
    searchCalls: [],
    detailCalls: [],
    similarCalls: [],
    industriesCalls: 0,
    enrichCalls: [],
    manualCalls: [],
    exportCalls: [],
    failNextSearch: Boolean(overrides?.failFirstSearch),
  };

  vi.stubGlobal(
    'fetch',
    vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === 'string' ? input : input.toString();
      const method = (init?.method ?? 'GET').toUpperCase();
      const rawHeaders = new Headers(init?.headers ?? {});
      const headersRecord: Record<string, string> = {};
      rawHeaders.forEach((value, key) => {
        headersRecord[key.toLowerCase()] = value;
      });
      const parsedBody =
        typeof init?.body === 'string' && init.body.trim().startsWith('{')
          ? (JSON.parse(init.body) as Record<string, unknown>)
          : {};

      if (url.includes('/api/jobs/search/export') && method === 'POST') {
        controller.exportCalls.push({
          url,
          method,
          body: parsedBody,
          headers: headersRecord,
        });
        return new Response('title,company\nStaff Python Platform Engineer,FinCore Labs\n', {
          status: 200,
          headers: {
            'Content-Type': 'text/csv',
            'Content-Disposition': 'attachment; filename="jobs-filtered.csv"',
          },
        });
      }

      if (url.includes('/api/jobs/search') && method === 'POST') {
        controller.searchCalls.push({
          url,
          method,
          body: parsedBody,
          headers: headersRecord,
        });
        if (controller.failNextSearch) {
          controller.failNextSearch = false;
          return makeJsonResponse(
            {
              detail: {
                message: 'Search service temporarily unavailable',
                code: 'MEILI_UNAVAILABLE',
              },
            },
            { status: 503, requestId: 'req-fail-503-xyz' },
          );
        }

        const jobs = [JOB_1_SUMMARY, JOB_2_SOCIAL_SUMMARY, JOB_3_MANUAL_SUMMARY];
        return makeJsonResponse(
          {
            jobs,
            total: jobs.length,
            page: 1,
            page_size: 25,
            total_pages: 1,
            result_kind: 'exhaustive',
            export_max_rows: 10000,
            facets: {
              sources: [
                { id: 'jobsdb', label: 'JobsDB', count: 12, is_selectable: true, order: 1 },
                { id: 'jobstreet_sg', label: 'JobStreet SG', count: 9, is_selectable: true, order: 2 },
                { id: 'ctgoodjobs', label: 'CTGoodJobs', count: 6, is_selectable: true, order: 3 },
                { id: 'offertoday', label: 'OfferToday', count: 4, is_selectable: true, order: 4 },
                { id: 'linkedin', label: 'LinkedIn', count: 5, is_selectable: true, order: 5 },
              ],
              countries: [
                { id: 'HK', label: 'HK', count: 18, is_selectable: true, order: 1 },
                { id: 'SG', label: 'SG', count: 9, is_selectable: true, order: 2 },
              ],
              employer_kinds: [
                { id: 'direct', label: 'Direct Employers', count: 21, is_selectable: true, order: 1 },
                { id: 'agency', label: 'Recruitment Agencies', count: 6, is_selectable: true, order: 2 },
              ],
              source_classifications: [
                {
                  id: 'jobsdb:6281',
                  label: 'Information Technology',
                  path: 'Information Technology',
                  count: 14,
                  is_selectable: true,
                  order: 1,
                },
              ],
              company_industries: [
                {
                  id: 'fintech_financial_services',
                  label: 'FinTech & Financial Services',
                  parent_id: null,
                  level: '1',
                  count: 8,
                  is_selectable: true,
                  order: 1,
                },
                {
                  id: 'fintech_payments',
                  label: 'Digital Payments & Wallets',
                  parent_id: 'fintech_financial_services',
                  level: '2',
                  count: 5,
                  is_selectable: true,
                  order: 2,
                },
                {
                  id: 'ai_data_cloud',
                  label: 'AI, Data & Cloud',
                  parent_id: null,
                  level: '1',
                  count: 6,
                  is_selectable: true,
                  order: 3,
                },
              ],
              skills: [
                { id: 'python', label: 'Python', count: 10, is_selectable: true, order: 1 },
                { id: 'rust', label: 'Rust', count: 3, is_selectable: true, order: 2 },
              ],
            },
          },
          { requestId: 'req-search-ok-101' },
        );
      }

      if (url.includes('/api/companies/industries') && method === 'GET') {
        controller.industriesCalls += 1;
        return makeJsonResponse({
          industries: [
            {
              code: 'fintech_financial_services',
              parent_code: null,
              level: 1,
              name_en: 'FinTech & Financial Services',
              name_zh_hk: '金融科技與金融服務',
              sort_order: 300,
              children: [
                {
                  code: 'fintech_payments',
                  parent_code: 'fintech_financial_services',
                  level: 2,
                  name_en: 'Digital Payments & Wallets',
                  name_zh_hk: '電子支付與錢包',
                  sort_order: 301,
                  children: [],
                },
              ],
            },
            {
              code: 'ai_data_cloud',
              parent_code: null,
              level: 1,
              name_en: 'AI, Data & Cloud',
              name_zh_hk: '人工智能、數據與雲端',
              sort_order: 200,
              children: [
                {
                  code: 'ai_generative_ml',
                  parent_code: 'ai_data_cloud',
                  level: 2,
                  name_en: 'Artificial Intelligence & Machine Learning',
                  name_zh_hk: '人工智能與機器學習',
                  sort_order: 201,
                  children: [],
                },
              ],
            },
          ],
        });
      }

      if (url.includes('/api/capabilities') && method === 'GET') {
        return makeJsonResponse({ sources: {}, source_groups: [] });
      }

      if (url.includes('/api/jobs/filters') && method === 'GET') {
        return makeJsonResponse({
          locations: ['Hong Kong', 'Singapore'],
          regions: ['HK', 'SG'],
          location_hierarchy: [],
          employment_types: [
            { code: 'full_time', label: 'Full-time', order: 1 },
            { code: 'contract', label: 'Contract', order: 2 },
          ],
          source_classifications: [
            {
              id: 'jobsdb:6281',
              label: 'Information Technology',
              path: 'Information Technology',
              source: 'jobsdb',
            },
          ],
          industries: [],
        });
      }

      if (url.includes('/api/job-intelligence/skills/tree') && method === 'GET') {
        return makeJsonResponse({
          taxonomy: 'skill',
          nodes: [
            {
              code: 'python',
              level: 'skill',
              is_assignable: true,
              order: 1,
              parent_code: 'languages',
              labels: { en: 'Python' },
            },
            {
              code: 'typescript',
              level: 'skill',
              is_assignable: true,
              order: 2,
              parent_code: 'languages',
              labels: { en: 'TypeScript' },
            },
          ],
        });
      }

      if (url.includes('/api/companies') && method === 'GET') {
        return makeJsonResponse({
          items: [
            {
              id: 'aaaa1111-1111-4111-8111-111111111111',
              name: 'FinCore Labs',
              location: 'Singapore',
            },
            {
              id: 'bbbb2222-2222-4222-8222-222222222222',
              name: 'Harbour AI',
              location: 'Hong Kong',
            },
          ],
          page: 1,
          page_size: 25,
          total: 2,
          total_pages: 1,
        });
      }

      if (url.includes('/api/ai/enrich') && method === 'POST') {
        controller.enrichCalls.push({
          url,
          method,
          body: parsedBody,
          headers: headersRecord,
        });
        return makeJsonResponse({
          task_id: 'run-777',
          run_id: 'run-777',
          status: 'started',
          run_status: 'running',
          total_items: 1,
        });
      }

      if (url.includes('/api/jobs/manual') && (method === 'POST' || method === 'PATCH')) {
        controller.manualCalls.push({
          url,
          method,
          body: parsedBody,
          headers: headersRecord,
        });
        const created: JobDetailRecord = {
          ...jobDetails[JOB_3_MANUAL_SUMMARY.id],
          id:
            method === 'PATCH'
              ? JOB_3_MANUAL_SUMMARY.id
              : '44444444-4444-4444-8444-444444444444',
          job_id: method === 'PATCH' ? JOB_3_MANUAL_SUMMARY.job_id : 'manual:m-new',
          title: String(parsedBody.title ?? 'Manual Role'),
          company_name:
            typeof parsedBody.company === 'object' &&
            parsedBody.company !== null &&
            'name' in parsedBody.company
              ? String((parsedBody.company as { name?: string }).name)
              : 'Apex Clearing',
        };
        jobDetails[created.id] = created;
        return makeJsonResponse(created);
      }

      const similarMatch = url.match(/\/api\/jobs\/([^/?]+)\/similar/);
      if (similarMatch && method === 'GET') {
        const sourceId = decodeURIComponent(similarMatch[1]);
        controller.similarCalls.push(sourceId);
        return makeJsonResponse({
          source_job_id: sourceId,
          result_source: 'similarity',
          recommendations: [
            {
              id: JOB_2_SOCIAL_SUMMARY.id,
              job_id: JOB_2_SOCIAL_SUMMARY.job_id,
              title: JOB_2_SOCIAL_SUMMARY.title,
              company_name: JOB_2_SOCIAL_SUMMARY.company_name,
              location: JOB_2_SOCIAL_SUMMARY.location,
              origin: 'social_post',
            },
          ],
        });
      }

      const detailMatch = url.match(/\/api\/jobs\/([^/?]+)$/);
      if (detailMatch && method === 'GET') {
        const id = decodeURIComponent(detailMatch[1]);
        controller.detailCalls.push(id);
        const record = jobDetails[id];
        if (record) {
          return makeJsonResponse(record, { requestId: `req-detail-${id.slice(0, 6)}` });
        }
        return makeJsonResponse({ detail: 'Not found' }, { status: 404 });
      }

      return makeJsonResponse({ detail: `Unhandled mock route: ${method} ${url}` }, { status: 404 });
    }),
  );

  return controller;
}

function renderJobsWorkspace(initialUrl = '/jobs') {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false, staleTime: 0 },
    },
  });

  const rootRoute = createRootRoute({
    component: () => <Outlet />,
  });
  const jobsRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/jobs',
    validateSearch: (raw: Record<string, unknown>): JobsRouteSearch =>
      raw as JobsRouteSearch,
    component: JobsWorkspace,
  });
  const companiesRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/companies',
    component: () => <h1>Companies Directory Target</h1>,
  });

  const router = createRouter({
    routeTree: rootRoute.addChildren([jobsRoute, companiesRoute]),
    history: createMemoryHistory({ initialEntries: [initialUrl] }),
  });

  const rendered = render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );

  return { ...rendered, router, queryClient };
}

beforeEach(() => {
  window.localStorage.clear();
  vi.spyOn(window, 'scrollTo').mockImplementation(() => {});
});

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe('JobsWorkspace', () => {
  it('renders Quiet Health Master-Detail explorer with folded duplicate badge, inferred currency tooltip, sanitized HTML, and collapsed Technical Details', async () => {
    const user = userEvent.setup();
    const api = installMockApi();

    renderJobsWorkspace();

    const listbox = await screen.findByRole(
      'listbox',
      { name: 'Job postings' },
      { timeout: 5000 },
    );
    expect(
      within(listbox).getByText('Staff Python Platform Engineer'),
    ).toBeInTheDocument();
    expect(within(listbox).getByText('+1 source')).toBeInTheDocument();
    const inferredBadge = within(listbox).getByText('~SGD');
    expect(inferredBadge).toBeInTheDocument();
    expect(inferredBadge).toHaveAttribute('title', expect.stringMatching(/inferred/i));

    // Fetches curated 2-level taxonomy from GET /api/companies/industries
    await waitFor(() => {
      expect(api.industriesCalls).toBeGreaterThanOrEqual(1);
    });

    // Quiet Health assertions: zero healthy status banners or review lockouts
    expect(screen.queryByText(/Operational overview/i)).not.toBeInTheDocument();
    expect(screen.queryByText(/Console Ready/i)).not.toBeInTheDocument();
    expect(screen.queryByText(/I have reviewed current runs/i)).not.toBeInTheDocument();

    // Detail pane renders first job automatically with sanitized description, resolved 2-level industry & Alternate Sources
    const detailPane = screen.getByRole('region', { name: 'Job detail preview' });
    expect(
      await within(detailPane).findByRole('heading', {
        name: 'Staff Python Platform Engineer',
      }),
    ).toBeInTheDocument();
    expect(
      within(detailPane).getByText(
        'FinTech & Financial Services › Digital Payments & Wallets',
      ),
    ).toBeInTheDocument();
    expect(
      within(detailPane).getByText(/Build resilient/i),
    ).toBeInTheDocument();
    expect(detailPane.querySelector('script')).toBeNull();

    // Alternate Sources section shows JobStreet SG alternate URL and toggles cleanly
    const altToggle = within(detailPane).getByRole('button', {
      name: /Alternate Sources \(1\)/i,
    });
    expect(altToggle).toHaveAttribute('aria-expanded', 'true');
    const altLink = within(detailPane).getByRole('link', { name: /Open/i });
    expect(altLink).toHaveAttribute('href', 'https://sg.jobstreet.com/job/9901');
    expect(within(detailPane).getByText('JobStreet SG')).toBeInTheDocument();

    await user.click(altToggle);
    expect(altToggle).toHaveAttribute('aria-expanded', 'false');
    expect(within(detailPane).queryByRole('link', { name: /Open/i })).not.toBeInTheDocument();
    await user.click(altToggle);
    expect(within(detailPane).getByRole('link', { name: /Open/i })).toBeInTheDocument();

    // Technical Details collapsed by default: job_id & Diagnostic ID hidden until expanded
    expect(within(detailPane).queryByText('jobsdb:8001')).not.toBeInTheDocument();
    expect(within(detailPane).queryByText('req-detail-111111')).not.toBeInTheDocument();

    await user.click(
      within(detailPane).getByRole('button', { name: 'Technical Details' }),
    );
    expect(within(detailPane).getByText('jobsdb:8001')).toBeInTheDocument();
    expect(within(detailPane).getByText('req-detail-111111')).toBeInTheDocument();
  });

  it('applies exact Stage 3 Facet Rail filters (jobstreet_sg, Country SG, Direct Employers Only, Fold Duplicates, 2-level Industry from /api/companies/industries, SGD + Monthly Salary, Skill, and Saved Search)', async () => {
    const user = userEvent.setup({ delay: null });
    const api = installMockApi();

    renderJobsWorkspace();
    await screen.findByRole('listbox', { name: 'Job postings' });

    // Initial request defaults to fold_duplicates: true
    expect(api.searchCalls[0].body.fold_duplicates).toBe(true);
    const initialSearchCount = api.searchCalls.length;

    // 1. Typing in top search box updates draft only (no auto-search)
    const searchInput = screen.getByRole('textbox', { name: 'Search jobs' });
    await user.type(searchInput, 'Python');
    expect(api.searchCalls.length).toBe(initialSearchCount);

    // 2. Country = SG pill (draft only)
    const countryGroup = screen.getByRole('group', { name: 'Country' });
    await user.click(within(countryGroup).getByRole('button', { name: /^SG/ }));

    // 3. Direct Employers Only switch (draft only)
    await user.click(
      screen.getByRole('switch', { name: 'Direct Employers Only' }),
    );

    // 4. Fold Duplicate Sources switch toggled off -> fold_duplicates: false (draft only)
    await user.click(
      screen.getByRole('switch', { name: 'Fold Duplicate Sources' }),
    );

    // 5. Source = JobStreet SG badge (draft only)
    const sourcesGroup = screen.getByRole('group', { name: 'Job sources' });
    await user.click(
      within(sourcesGroup).getByRole('button', { name: /JobStreet SG/i }),
    );

    // 6. 2-level Company Industry Command combobox (populated from GET /api/companies/industries)
    await user.click(screen.getByRole('combobox', { name: 'Company Industry' }));
    await user.click(await screen.findByText('Digital Payments & Wallets'));

    // 7. Effective Currency = SGD + Normalized Monthly Salary min
    await user.selectOptions(
      screen.getByLabelText('Effective Currency'),
      'SGD',
    );
    await user.type(screen.getByLabelText('Minimum monthly salary'), '10000');

    // 8. Skill Command combobox
    await user.click(screen.getByRole('combobox', { name: 'Filter by skill' }));
    await user.click(await screen.findByText('Rust'));
    await user.keyboard('{Escape}');

    // Still zero search requests until clicking Apply Filters!
    expect(api.searchCalls.length).toBe(initialSearchCount);

    await user.click(screen.getByRole('button', { name: /Apply Filters/i }));

    await waitFor(() => {
      expect(api.searchCalls.length).toBe(initialSearchCount + 1);
      const latest = api.searchCalls.at(-1)?.body as {
        fold_duplicates?: boolean;
        scope?: {
          layers?: Array<{
            text_expression?: string;
            structured_filters?: Record<string, unknown>;
          }>;
        };
      };
      expect(latest?.fold_duplicates).toBe(false);
      expect(latest?.scope?.layers?.[0]?.text_expression).toBe('Python');
      const filters = latest?.scope?.layers?.[0]?.structured_filters;
      expect(filters).toMatchObject({
        country_code: 'SG',
        source_site: 'jobstreet_sg',
        direct_employers_only: true,
        employer_kind: 'direct',
        company_industry_code: 'fintech_payments',
        company_industry_codes: ['fintech_payments'],
        effective_salary_currency: 'SGD',
        salary_min: 10000,
        skill_ids: ['rust'],
      });
    });

    // 9. Save search & verify 1-click immediate execution after resetting filters
    await user.type(screen.getByLabelText('Saved search name'), 'SG Direct FinTech');
    await user.click(screen.getByRole('button', { name: 'Save' }));

    const resetButtons = screen.getAllByRole('button', { name: /Reset filters/i });
    await user.click(resetButtons[0]);

    await waitFor(() => {
      const latest = api.searchCalls.at(-1)?.body as {
        fold_duplicates?: boolean;
        scope?: { layers?: unknown[] };
      };
      expect(latest?.scope?.layers).toEqual([]);
      expect(latest?.fold_duplicates).toBe(true);
    });

    const callsBeforeSavedClick = api.searchCalls.length;
    await user.click(screen.getByRole('button', { name: 'SG Direct FinTech' }));

    await waitFor(() => {
      expect(api.searchCalls.length).toBeGreaterThan(callsBeforeSavedClick);
      const latest = api.searchCalls.at(-1)?.body as {
        fold_duplicates?: boolean;
        scope?: {
          layers?: Array<{ structured_filters?: Record<string, unknown> }>;
        };
      };
      expect(latest?.fold_duplicates).toBe(false);
      expect(latest?.scope?.layers?.[0]?.structured_filters).toMatchObject({
        country_code: 'SG',
        source_site: 'jobstreet_sg',
        direct_employers_only: true,
        employer_kind: 'direct',
        company_industry_code: 'fintech_payments',
        company_industry_codes: ['fintech_payments'],
        effective_salary_currency: 'SGD',
        salary_min: 10000,
      });
    });
  }, 30_000);

  it('displays JobStreet SG postings with SG country badge and explicit SGD monthly salary without inferred badge when currency_inferred is false', async () => {
    installMockApi();
    const originalFetch = globalThis.fetch;
    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method ?? 'GET').toUpperCase();
        if (url.includes('/api/jobs/search') && method === 'POST') {
          return makeJsonResponse({
            jobs: [
              {
                id: '55555555-5555-4555-8555-555555555555',
                job_id: 'jobstreet_sg:770123',
                title: 'Senior Rust Systems Engineer',
                company_id: 'eeee5555-5555-4555-8555-555555555555',
                company_name: 'Merlion Cloud',
                location: 'Jurong East, West',
                country_code: 'SG',
                source_site: 'jobstreet_sg',
                employer_kind: 'direct',
                company_industry_code: 'ai_cloud_infrastructure',
                effective_salary_currency: 'SGD',
                currency_inferred: false,
                normalized_monthly_salary_min: 6000,
                normalized_monthly_salary_max: 7000,
                salary_currency: 'SGD',
                salary_min: 72000,
                salary_max: 84000,
                salary_period: 'year',
                salary_range: 'SGD 72,000 - 84,000 per annum',
                posted_date: '2026-06-20T00:00:00Z',
                alternate_sources: [],
              },
            ],
            total: 1,
            page: 1,
            page_size: 25,
            total_pages: 1,
            result_kind: 'exhaustive',
            export_max_rows: 10000,
            facets: {
              sources: [
                {
                  id: 'jobstreet_sg',
                  label: 'JobStreet SG',
                  count: 1,
                  is_selectable: true,
                  order: 1,
                },
              ],
              countries: [
                { id: 'SG', label: 'SG', count: 1, is_selectable: true, order: 1 },
              ],
            },
          });
        }
        return originalFetch(input, init);
      }),
    );

    renderJobsWorkspace();
    const listbox = await screen.findByRole(
      'listbox',
      { name: 'Job postings' },
      { timeout: 5000 },
    );
    expect(
      within(listbox).getByText('Senior Rust Systems Engineer'),
    ).toBeInTheDocument();
    expect(within(listbox).getByText('JobStreet SG')).toBeInTheDocument();
    expect(within(listbox).getByText('SG')).toBeInTheDocument();
    expect(within(listbox).getByText('SGD 6k–7k/mo')).toBeInTheDocument();
    expect(within(listbox).queryByText('~SGD')).not.toBeInTheDocument();
  });

  it('supports J/K keyboard stepping, Hiring Contact Evidence card on social_post jobs, clickable Skill chips, and 1-click Enrich This Job', async () => {
    const user = userEvent.setup();
    const api = installMockApi();

    renderJobsWorkspace();

    const detailPane = await screen.findByRole('region', {
      name: 'Job detail preview',
    });
    await within(detailPane).findByRole('heading', {
      name: 'Staff Python Platform Engineer',
    });

    // Typing J inside search input must NOT step the selection
    const searchInput = screen.getByRole('textbox', { name: 'Search jobs' });
    await user.click(searchInput);
    await user.keyboard('j');
    expect(searchInput).toHaveValue('j');
    expect(
      within(detailPane).getByRole('heading', {
        name: 'Staff Python Platform Engineer',
      }),
    ).toBeInTheDocument();

    // Blur input, then press J to step to social_post job (Job 2)
    searchInput.blur();
    await user.keyboard('j');

    expect(
      await within(detailPane).findByRole('heading', {
        name: 'Founding AI Engineer (Hiring Direct)',
      }),
    ).toBeInTheDocument();

    // Hiring Contact Evidence card renders prominently for social_post jobs
    const contactCard = within(detailPane).getByRole('region', {
      name: 'Hiring Contact Evidence',
    });
    expect(within(contactCard).getByText('Alex Chan')).toBeInTheDocument();
    expect(
      within(contactCard).getByText('CTO & Co-Founder at Harbour AI'),
    ).toBeInTheDocument();
    expect(
      within(contactCard).getByRole('link', { name: /Author Profile/i }),
    ).toHaveAttribute('href', 'https://www.linkedin.com/in/alex-chan-cto');
    expect(
      within(contactCard).getByRole('link', { name: /Original Post/i }),
    ).toHaveAttribute(
      'href',
      'https://www.linkedin.com/feed/update/urn:li:activity:999',
    );
    expect(
      within(contactCard).getByText(/DM Alex on LinkedIn/i),
    ).toBeInTheDocument();

    // Press K to step back to Job 1
    await user.keyboard('k');
    expect(
      await within(detailPane).findByRole('heading', {
        name: 'Staff Python Platform Engineer',
      }),
    ).toBeInTheDocument();

    // Clickable Skill chip immediately adds skill filter
    await user.click(within(detailPane).getByRole('button', { name: 'Python' }));
    await waitFor(() => {
      const latest = api.searchCalls.at(-1)?.body as {
        scope?: {
          layers?: Array<{ structured_filters?: { skill_ids?: string[] } }>;
        };
      };
      expect(latest?.scope?.layers?.[0]?.structured_filters?.skill_ids).toContain(
        'python',
      );
    });

    // 1-click Enrich This Job calls POST /api/ai/enrich without all_pending_acknowledged
    await user.click(
      within(detailPane).getByRole('button', { name: /Enrich This Job/i }),
    );
    await waitFor(() => {
      expect(api.enrichCalls).toHaveLength(1);
      expect(api.enrichCalls[0].body).toEqual({
        job_id: JOB_1_SUMMARY.id,
        job_ids: [JOB_1_SUMMARY.id],
        limit: 1,
      });
      expect(api.enrichCalls[0].body).not.toHaveProperty(
        'all_pending_acknowledged',
      );
    });
    expect(
      await within(detailPane).findByText(/Enrichment queued/i),
    ).toBeInTheDocument();
  });

  it('opens slide-over + Add Job Sheet drawer, submits manual job with Idempotency-Key, and exports CSV', async () => {
    const user = userEvent.setup();
    const api = installMockApi();

    // Auto-open via ?drawer=add route search param
    renderJobsWorkspace('/jobs?drawer=add');

    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('Add Job')).toBeInTheDocument();

    await user.type(within(dialog).getByLabelText(/Job Title/i), 'Staff ML Engineer');
    await user.type(within(dialog).getByLabelText(/Company Name/i), 'Kowloon Quantum');
    await user.type(within(dialog).getByLabelText(/Min Salary/i), '75000');
    await user.type(within(dialog).getByLabelText(/Max Salary/i), '95000');

    const searchCountBeforeSave = api.searchCalls.length;
    await user.click(within(dialog).getByRole('button', { name: 'Save Job' }));

    await waitFor(() => {
      expect(api.manualCalls).toHaveLength(1);
    });
    expect(api.manualCalls[0].method).toBe('POST');
    expect(api.manualCalls[0].headers['idempotency-key']).toBeTruthy();
    expect(api.manualCalls[0].body).toMatchObject({
      title: 'Staff ML Engineer',
      company: { mode: 'new', name: 'Kowloon Quantum' },
      salary_min: 75000,
      salary_max: 95000,
      salary_currency: 'HKD',
    });

    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
      expect(api.searchCalls.length).toBeGreaterThan(searchCountBeforeSave);
    });

    // Export CSV
    await user.click(screen.getByRole('button', { name: /Export CSV/i }));
    await waitFor(() => {
      expect(api.exportCalls).toHaveLength(1);
    });
  });

  it('shows inline Retry error alert with expandable Technical Details on failed search and recovers on Retry', async () => {
    const user = userEvent.setup();
    installMockApi({ failFirstSearch: true });

    renderJobsWorkspace();

    const alert = await screen.findByRole('alert');
    expect(
      within(alert).getByText(/Search service temporarily unavailable/i),
    ).toBeInTheDocument();

    // Diagnostic ID tucked inside collapsed Technical Details
    expect(within(alert).queryByText('req-fail-503-xyz')).not.toBeInTheDocument();
    await user.click(
      within(alert).getByRole('button', { name: 'Technical Details' }),
    );
    expect(within(alert).getByText('req-fail-503-xyz')).toBeInTheDocument();

    // 1-click Retry recovers immediately
    await user.click(within(alert).getByRole('button', { name: 'Retry' }));
    const listbox = await screen.findByRole(
      'listbox',
      { name: 'Job postings' },
      { timeout: 5000 },
    );
    expect(
      within(listbox).getByText('Staff Python Platform Engineer'),
    ).toBeInTheDocument();
  });

  it('supports Related Jobs navigation, clickable Company filter/navigation, and Edit Job PATCH with dirty-state guard', async () => {
    const user = userEvent.setup();
    const api = installMockApi();
    const confirmSpy = vi.spyOn(window, 'confirm').mockReturnValue(false);

    renderJobsWorkspace();

    const detailPane = await screen.findByRole('region', {
      name: 'Job detail preview',
    });
    await within(detailPane).findByRole('heading', {
      name: 'Staff Python Platform Engineer',
    });

    // Clickable Company link filters Jobs by that company
    await user.click(
      within(detailPane).getByRole('button', { name: 'FinCore Labs' }),
    );
    await waitFor(() => {
      const latest = api.searchCalls.at(-1)?.body as {
        scope?: {
          layers?: Array<{ structured_filters?: { company_id?: string } }>;
        };
      };
      expect(latest?.scope?.layers?.[0]?.structured_filters?.company_id).toBe(
        'aaaa1111-1111-4111-8111-111111111111',
      );
    });

    // Related Jobs card jumps preview directly to the recommended job
    const relatedSection = await within(detailPane).findByRole('region', {
      name: 'Related jobs',
    });
    await user.click(
      within(relatedSection).getByRole('button', {
        name: /Founding AI Engineer/i,
      }),
    );
    expect(
      await within(detailPane).findByRole('heading', {
        name: 'Founding AI Engineer (Hiring Direct)',
      }),
    ).toBeInTheDocument();

    // Select manual job (Job 3) and open Edit Job drawer
    const listbox = screen.getByRole('listbox', { name: 'Job postings' });
    await user.click(
      within(listbox).getByRole('option', {
        name: /Principal Data Architect/i,
      }),
    );
    await within(detailPane).findByRole('heading', {
      name: 'Principal Data Architect',
    });

    await user.click(
      await within(detailPane).findByRole('button', { name: /Edit Job/i }),
    );
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('Edit Job')).toBeInTheDocument();

    const titleInput = within(dialog).getByLabelText(/Job Title/i);
    await user.clear(titleInput);
    await user.type(titleInput, 'VP of Data Architecture');

    // Dirty-state guard prevents accidental discard when confirm returns false
    await user.click(within(dialog).getByRole('button', { name: 'Cancel' }));
    expect(confirmSpy).toHaveBeenCalledTimes(1);
    expect(screen.getByRole('dialog')).toBeInTheDocument();

    // Saving submits PATCH /api/jobs/manual/{id} with Idempotency-Key
    await user.click(
      within(dialog).getByRole('button', { name: 'Save Changes' }),
    );
    await waitFor(() => {
      expect(api.manualCalls).toHaveLength(1);
    });
    expect(api.manualCalls[0].method).toBe('PATCH');
    expect(api.manualCalls[0].url).toContain(
      `/api/jobs/manual/${JOB_3_MANUAL_SUMMARY.id}`,
    );
    expect(api.manualCalls[0].headers['idempotency-key']).toBeTruthy();
    expect(api.manualCalls[0].body).toMatchObject({
      title: 'VP of Data Architecture',
    });
    // Saving cleanly closes drawer WITHOUT prompting "Discard unsaved job changes?" again
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });
    expect(confirmSpy).toHaveBeenCalledTimes(1);
  });

  it('verifies social_post source_site filter, canonical skill chips without display-name leaks, manual_entry origin normalization, preserved alternate_sources, 409 confirmation token, status=all lookup, and route job_id/company_name hydration', async () => {
    // 1. jobsModel unit assertions
    const socialReq = buildJobSearchRequest(
      { ...DEFAULT_JOBS_FILTERS, sources: ['social_post'] },
      1,
      25,
    );
    expect(socialReq.scope.layers[0].structured_filters).toMatchObject({
      source_site: 'social_post',
    });

    const chips = getJobSkillChips({
      ...JOB_DETAILS[JOB_1_SUMMARY.id],
      skills: ['Python', 'Amazon Web Services', 'Node.js'],
      skill_state: {
        job_id: JOB_1_SUMMARY.id,
        skills: [
          {
            code: 'python',
            name: 'Python',
            confidence: 0.95,
            mention_count: 2,
            provenance: {},
            source: 'ai',
          },
          {
            code: 'aws',
            name: 'Amazon Web Services',
            confidence: 0.9,
            mention_count: 1,
            provenance: {},
            source: 'ai',
          },
        ],
      },
    });
    expect(chips).toEqual([
      { id: 'python', label: 'Python' },
      { id: 'aws', label: 'Amazon Web Services' },
    ]);

    expect(
      resolveJobSourceKey({
        ...JOB_3_MANUAL_SUMMARY,
        source_site: null,
        origin: 'manual_entry',
        job_origin: null,
      }),
    ).toBe('manual');

    // 2. Runtime behavior: preserved alternates when detail returns [], status=all company lookup, 409 confirmation token, clean save without confirm prompt, route job_id + company_name sync
    const user = userEvent.setup();
    const companyLookupUrls: string[] = [];
    const manualBodies: Array<Record<string, unknown>> = [];
    const confirmToken = 'a'.repeat(64);
    let firstManualAttempt = true;
    const exitGuards: Array<() => boolean> = [];
    const confirmSpy = vi.spyOn(window, 'confirm').mockReturnValue(true);

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method ?? 'GET').toUpperCase();
        const parsedBody =
          typeof init?.body === 'string' && init.body.trim().startsWith('{')
            ? (JSON.parse(init.body) as Record<string, unknown>)
            : {};

        if (url.includes('/api/jobs/search') && method === 'POST') {
          return makeJsonResponse({
            jobs: [JOB_1_SUMMARY, JOB_2_SOCIAL_SUMMARY],
            total: 2,
            page: 1,
            page_size: 25,
            total_pages: 1,
            result_kind: 'exhaustive',
            facets: {},
          });
        }
        if (url.includes('/api/companies/industries')) {
          return makeJsonResponse({ industries: [] });
        }
        if (url.includes('/api/jobs/filters')) {
          return makeJsonResponse({
            locations: [],
            regions: [],
            employment_types: [],
            source_classifications: [],
          });
        }
        if (url.includes('/api/job-intelligence/skills/tree')) {
          return makeJsonResponse({ nodes: [] });
        }
        if (url.includes('/api/companies?') && method === 'GET') {
          companyLookupUrls.push(url);
          return makeJsonResponse({
            items: [
              {
                id: 'aaaa1111-1111-4111-8111-111111111111',
                name: 'FinCore Labs',
                location: 'Singapore',
              },
            ],
            total: 1,
          });
        }
        if (url.includes('/api/jobs/manual') && method === 'POST') {
          manualBodies.push(parsedBody);
          if (firstManualAttempt) {
            firstManualAttempt = false;
            return makeJsonResponse(
              {
                detail: {
                  message: 'Potential duplicate job detected',
                  confirmation: confirmToken,
                },
              },
              { status: 409 },
            );
          }
          return makeJsonResponse({
            ...JOB_DETAILS[JOB_3_MANUAL_SUMMARY.id],
            id: '55555555-5555-4555-8555-555555555555',
            title: String(parsedBody.title ?? 'Duplicate Confirmed Role'),
          });
        }
        if (url.includes('/similar')) {
          return makeJsonResponse({
            source_job_id: JOB_1_SUMMARY.id,
            recommendations: [],
          });
        }
        if (url.endsWith(`/api/jobs/${JOB_1_SUMMARY.id}`)) {
          // Detail omits alternate_sources -> JobDetailPane must preserve JOB_1_SUMMARY.alternate_sources
          return makeJsonResponse({
            ...JOB_DETAILS[JOB_1_SUMMARY.id],
            alternate_sources: [],
          });
        }
        if (url.endsWith(`/api/jobs/${JOB_2_SOCIAL_SUMMARY.id}`)) {
          return makeJsonResponse(JOB_DETAILS[JOB_2_SOCIAL_SUMMARY.id]);
        }
        return makeJsonResponse({});
      }),
    );

    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false, staleTime: 0 } },
    });
    const rootRoute = createRootRoute({ component: () => <Outlet /> });
    const jobsRoute = createRoute({
      getParentRoute: () => rootRoute,
      path: '/jobs',
      validateSearch: (raw: Record<string, unknown>): JobsRouteSearch =>
        raw as JobsRouteSearch,
      component: JobsWorkspace,
    });
    const router = createRouter({
      routeTree: rootRoute.addChildren([jobsRoute]),
      history: createMemoryHistory({
        initialEntries: [
          `/jobs?company_id=${JOB_1_SUMMARY.company_id}`,
        ],
      }),
    });

    render(
      <QueryClientProvider client={queryClient}>
        <ManualJobExitContext.Provider
          value={(guard) => {
            exitGuards.push(guard);
            return () => {};
          }}
        >
          <RouterProvider router={router} />
        </ManualJobExitContext.Provider>
      </QueryClientProvider>,
    );

    // Company chip resolves FinCore Labs from search results instead of displaying raw UUID
    expect(
      await screen.findByText('Company: FinCore Labs'),
    ).toBeInTheDocument();

    // Detail pane preserves summary alternate_sources (JobStreet SG) even though detail returned []
    const detailPane = screen.getByRole('region', {
      name: 'Job detail preview',
    });
    expect(
      await within(detailPane).findByText(/JobStreet SG/i),
    ).toBeInTheDocument();

    // Navigating to /jobs?job_id=<JOB_2> updates selected job preview
    await act(async () => {
      await router.navigate({
        to: '/jobs',
        search: {
          company_id: JOB_1_SUMMARY.company_id ?? undefined,
          job_id: JOB_2_SOCIAL_SUMMARY.id,
        },
      });
    });
    expect(
      await within(detailPane).findByRole('heading', {
        name: 'Founding AI Engineer (Hiring Direct)',
      }),
    ).toBeInTheDocument();

    // Open Add Job sheet -> Existing company lookup sends status=all
    await user.click(screen.getByRole('button', { name: /Add Job/i }));
    const dialog = await screen.findByRole('dialog');
    await user.click(
      within(dialog).getByRole('button', { name: /Existing Company/i }),
    );
    await waitFor(() => {
      expect(
        companyLookupUrls.some((u) => u.includes('status=all')),
      ).toBe(true);
    });

    // Switch back to New Company, trigger 409 with details.confirmation -> Save Anyway succeeds without confirm prompt
    await user.click(
      within(dialog).getByRole('button', { name: /New Company/i }),
    );
    await user.type(
      within(dialog).getByLabelText(/Job Title/i),
      'Duplicate Confirmed Role',
    );
    await user.type(
      within(dialog).getByLabelText(/Company Name/i),
      'FinCore Labs',
    );
    await user.click(within(dialog).getByRole('button', { name: 'Save Job' }));

    const saveAnywayBtn = await within(dialog).findByRole('button', {
      name: /Save Anyway/i,
    });
    await user.click(saveAnywayBtn);

    await waitFor(() => expect(manualBodies).toHaveLength(2));
    expect(manualBodies[1].duplicate_confirmation).toBe(confirmToken);
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });
    // Exit guard must allow navigation without prompting after successful save
    expect(exitGuards.every((guard) => guard() === true)).toBe(true);
    expect(confirmSpy).not.toHaveBeenCalled();
  });

  it('organizes JobsFacetRail sources into collapsible groups with Job Boards and Other Origins expanded by default and filters by agency/ecosystem sources', async () => {
    const api = installMockApi();
    const user = userEvent.setup();

    renderJobsWorkspace();
    await screen.findByRole('listbox', { name: 'Job postings' });

    const sourcesGroup = screen.getByRole('group', { name: 'Job sources' });

    // Job Boards and Other Origins are expanded by default (legacy sources + Manual + Social Post immediately visible)
    expect(
      within(sourcesGroup).getByRole('button', { name: /JobsDB/i }),
    ).toBeInTheDocument();
    expect(
      within(sourcesGroup).getByRole('button', { name: /CTGoodJobs/i }),
    ).toBeInTheDocument();
    expect(
      within(sourcesGroup).getByRole('button', { name: /OfferToday/i }),
    ).toBeInTheDocument();
    expect(
      within(sourcesGroup).getByRole('button', { name: /LinkedIn/i }),
    ).toBeInTheDocument();
    expect(
      within(sourcesGroup).getByRole('button', { name: /Manual/i }),
    ).toBeInTheDocument();
    expect(
      within(sourcesGroup).getByRole('button', { name: /Social Post/i }),
    ).toBeInTheDocument();

    // Ecosystems and Agencies start collapsed to keep the left rail scannable
    const ecosystemsToggle = within(sourcesGroup).getByRole('button', {
      name: /HK Public & Tech Ecosystems/i,
    });
    const agenciesToggle = within(sourcesGroup).getByRole('button', {
      name: /Recruitment Agencies/i,
    });
    expect(ecosystemsToggle).toHaveAttribute('aria-expanded', 'false');
    expect(agenciesToggle).toHaveAttribute('aria-expanded', 'false');
    expect(
      within(sourcesGroup).queryByRole('button', { name: /Michael Page HK/i }),
    ).not.toBeInTheDocument();

    // Expanding Recruitment Agencies reveals agency source pills and stages draft filter until Apply Filters
    await user.click(agenciesToggle);
    expect(agenciesToggle).toHaveAttribute('aria-expanded', 'true');
    const callsBeforeAgencyClick = api.searchCalls.length;
    const michaelPageBtn = within(sourcesGroup).getByRole('button', {
      name: /Michael Page HK/i,
    });
    await user.click(michaelPageBtn);
    expect(api.searchCalls.length).toBe(callsBeforeAgencyClick);

    await user.click(screen.getByRole('button', { name: /Apply Filters/i }));

    await waitFor(() => {
      expect(api.searchCalls.length).toBe(callsBeforeAgencyClick + 1);
      const latest = api.searchCalls[api.searchCalls.length - 1];
      const layers = (
        latest?.body as {
          scope?: { layers?: Array<{ structured_filters?: Record<string, unknown> }> };
        }
      )?.scope?.layers;
      expect(layers?.[0]?.structured_filters).toMatchObject({
        source_site: 'michael_page',
      });
    });

    // Expanding HK Public & Tech Ecosystems reveals ecosystem source pills
    await user.click(ecosystemsToggle);
    expect(ecosystemsToggle).toHaveAttribute('aria-expanded', 'true');
    expect(
      within(sourcesGroup).getByRole('button', {
        name: /HKSTP Park Companies/i,
      }),
    ).toBeInTheDocument();
  });

  it('deduplicates Recent searches across retrieval mode toggles and syncs foldDuplicates & retrievalMode with intra-workspace Back/Forward', async () => {
    const user = userEvent.setup();
    installMockApi();

    const { router } = renderJobsWorkspace(
      '/jobs?q=Data&retrieval_mode=lexical&fold_duplicates=false',
    );
    await screen.findByRole('listbox', { name: 'Job postings' });

    // Initial URL params hydrate retrievalMode and foldDuplicates
    const modeSelect = screen.getByLabelText('Retrieval mode');
    const foldSwitch = screen.getByRole('switch', {
      name: 'Fold Duplicate Sources',
    });
    expect(modeSelect).toHaveValue('lexical');
    expect(foldSwitch).not.toBeChecked();

    // Toggling retrieval mode with the same query records only ONE Recent entry
    await user.selectOptions(modeSelect, 'semantic');
    await user.selectOptions(modeSelect, 'hybrid');
    await waitFor(() => {
      expect(router.state.location.search).toMatchObject({
        q: 'Data',
        fold_duplicates: false,
      });
    });

    const recentButtons = screen.getAllByRole('button', { name: /“Data”/i });
    expect(recentButtons).toHaveLength(1);

    // Toggling Fold Duplicate Sources ON stages change until Apply Filters, then clears fold_duplicates param and pushes history
    await user.click(foldSwitch);
    await user.click(screen.getByRole('button', { name: /Apply Filters/i }));
    await waitFor(() => {
      expect(router.state.location.search).toMatchObject({ q: 'Data' });
      expect(router.state.location.search).not.toHaveProperty(
        'fold_duplicates',
      );
    });

    // Browser Back restores fold_duplicates=false and mode
    await act(async () => { router.history.back(); });
    await waitFor(() => {
      expect(
        screen.getByRole('switch', { name: 'Fold Duplicate Sources' }),
      ).not.toBeChecked();
    });
  });

  it('supports JobsSortBy serialization, URL omission of default relevance, and deep filter diffing via areFiltersEqual/countUnappliedFilterChanges', () => {
    expect(SORT_BY_OPTIONS.map((opt) => opt.value)).toEqual([
      'relevance',
      'posted_date_desc',
      'posted_date_asc',
      'salary_desc',
      'salary_asc',
      'created_at_desc',
      'experience_asc',
      'experience_desc',
    ]);
    expect(DEFAULT_JOBS_FILTERS.sortBy).toBe('relevance');

    const defaultPayload = buildJobSearchRequest(DEFAULT_JOBS_FILTERS, 1, 25);
    expect(defaultPayload.sort_by).toBe('relevance');

    const sortedFilters = {
      ...DEFAULT_JOBS_FILTERS,
      sortBy: 'salary_desc' as const,
      country: 'HK' as const,
    };
    const sortedPayload = buildJobSearchRequest(sortedFilters, 1, 25);
    expect(sortedPayload.sort_by).toBe('salary_desc');

    // routeSearchFromFilters omits sort_by when 'relevance', includes when non-default
    expect(routeSearchFromFilters(DEFAULT_JOBS_FILTERS)).not.toHaveProperty(
      'sort_by',
    );
    expect(routeSearchFromFilters(sortedFilters)).toMatchObject({
      sort_by: 'salary_desc',
      country: 'HK',
    });

    // filtersFromRouteSearch hydrates valid sort_by and falls back to 'relevance'
    expect(filtersFromRouteSearch({ sort_by: 'experience_asc' }).sortBy).toBe(
      'experience_asc',
    );
    expect(filtersFromRouteSearch({}).sortBy).toBe('relevance');

    // areFiltersEqual & countUnappliedFilterChanges
    expect(areFiltersEqual(DEFAULT_JOBS_FILTERS, { ...DEFAULT_JOBS_FILTERS })).toBe(
      true,
    );
    expect(
      areFiltersEqual(
        { ...DEFAULT_JOBS_FILTERS, q: '  Python  ', sources: ['jobsdb', 'linkedin'] },
        { ...DEFAULT_JOBS_FILTERS, q: 'Python', sources: ['linkedin', 'jobsdb'] },
      ),
    ).toBe(true);
    expect(
      areFiltersEqual(
        { ...DEFAULT_JOBS_FILTERS, companyId: 'comp-1', companyName: '' },
        { ...DEFAULT_JOBS_FILTERS, companyId: 'comp-1', companyName: 'FinCore Labs' },
      ),
    ).toBe(true);

    const edited = {
      ...DEFAULT_JOBS_FILTERS,
      q: 'Rust',
      country: 'SG' as const,
      directOnly: true,
      sources: ['jobstreet_sg'],
    };
    expect(areFiltersEqual(edited, DEFAULT_JOBS_FILTERS)).toBe(false);
    expect(countUnappliedFilterChanges(edited, DEFAULT_JOBS_FILTERS)).toBe(4);
    expect(
      countUnappliedFilterChanges(DEFAULT_JOBS_FILTERS, DEFAULT_JOBS_FILTERS),
    ).toBe(0);
  });

  it('requires explicit Search button or Enter to fire search on typing and Apply Filters for left-rail edits, with active chips reflecting applied filters', async () => {
    const user = userEvent.setup();
    const api = installMockApi();

    renderJobsWorkspace();
    await screen.findByRole('listbox', { name: 'Job postings' });

    const initialCalls = api.searchCalls.length;
    const searchButton = screen.getByRole('button', { name: /^Search$/i });
    const applyButton = screen.getByRole('button', { name: /Apply Filters/i });
    expect(searchButton).toHaveAttribute('data-dirty', 'false');
    expect(applyButton).toBeDisabled();

    // Typing in search box does NOT fire search even after >300ms
    const searchInput = screen.getByRole('textbox', { name: 'Search jobs' });
    await user.type(searchInput, 'Kubernetes');
    await act(async () => { await new Promise((resolve) => setTimeout(resolve, 320)); });
    expect(api.searchCalls.length).toBe(initialCalls);
    expect(searchButton).toHaveAttribute('data-dirty', 'true');
    expect(applyButton).toBeEnabled();

    // Clicking Search commits draft and triggers POST /api/jobs/search
    await user.click(searchButton);
    await waitFor(() => {
      expect(api.searchCalls.length).toBe(initialCalls + 1);
      const latest = api.searchCalls.at(-1)?.body as {
        scope?: { layers?: Array<{ text_expression?: string }> };
      };
      expect(latest?.scope?.layers?.[0]?.text_expression).toBe('Kubernetes');
    });
    expect(searchButton).toHaveAttribute('data-dirty', 'false');
    expect(applyButton).toBeDisabled();

    // Pressing Enter in search input also commits immediately
    await user.clear(searchInput);
    await user.type(searchInput, 'Golang{Enter}');
    await waitFor(() => {
      expect(api.searchCalls.length).toBe(initialCalls + 2);
      const latest = api.searchCalls.at(-1)?.body as {
        scope?: { layers?: Array<{ text_expression?: string }> };
      };
      expect(latest?.scope?.layers?.[0]?.text_expression).toBe('Golang');
    });

    // Editing a left-rail filter does NOT show an applied chip or trigger search until Apply Filters is clicked
    const countryGroup = screen.getByRole('group', { name: 'Country' });
    await user.click(within(countryGroup).getByRole('button', { name: /^HK/ }));
    expect(api.searchCalls.length).toBe(initialCalls + 2);
    expect(screen.queryByText('Country: HK')).not.toBeInTheDocument();
    expect(applyButton).toBeEnabled();
    expect(applyButton).toHaveAttribute('data-dirty', 'true');

    await user.click(applyButton);
    await waitFor(() => {
      expect(api.searchCalls.length).toBe(initialCalls + 3);
    });
    expect(screen.getByText('Country: HK')).toBeInTheDocument();

    // Removing an active applied filter chip commits immediately
    await user.click(screen.getByRole('button', { name: 'Remove Country: HK' }));
    await waitFor(() => {
      expect(api.searchCalls.length).toBe(initialCalls + 4);
      const latest = api.searchCalls.at(-1)?.body as {
        scope?: { layers?: Array<{ structured_filters?: Record<string, unknown> }> };
      };
      expect(latest?.scope?.layers?.[0]?.structured_filters).not.toHaveProperty(
        'country_code',
      );
    });

    // Inline Clear search query button commits immediately
    await user.click(screen.getByRole('button', { name: 'Clear search query' }));
    await waitFor(() => {
      expect(api.searchCalls.length).toBe(initialCalls + 5);
      const latest = api.searchCalls.at(-1)?.body as {
        scope?: { layers?: unknown[] };
      };
      expect(latest?.scope?.layers).toEqual([]);
    });
  });

  it('sends sort_by on search and CSV export, syncs URL sort_by (omitting relevance), and shows salary currency hint when currency and country are unset', async () => {
    const user = userEvent.setup();
    const api = installMockApi();

    const { router } = renderJobsWorkspace();
    await screen.findByRole('listbox', { name: 'Job postings' });

    const sortSelect = screen.getByLabelText('Sort by');
    expect(sortSelect).toHaveValue('relevance');
    expect(router.state.location.search).not.toHaveProperty('sort_by');
    expect(
      screen.queryByText(/select HKD\/SGD currency for apples-to-apples salary sorting/i),
    ).not.toBeInTheDocument();

    // Draft a query, then switch Sort by -> commits both immediately!
    const searchInput = screen.getByRole('textbox', { name: 'Search jobs' });
    await user.type(searchInput, 'Quant');
    await user.selectOptions(sortSelect, 'salary_desc');

    await waitFor(() => {
      const latest = api.searchCalls.at(-1)?.body as {
        sort_by?: string;
        scope?: { layers?: Array<{ text_expression?: string }> };
      };
      expect(latest?.sort_by).toBe('salary_desc');
      expect(latest?.scope?.layers?.[0]?.text_expression).toBe('Quant');
      expect(router.state.location.search).toMatchObject({
        q: 'Quant',
        sort_by: 'salary_desc',
      });
    });

    // Salary currency tip appears when currency === '' and country === 'ALL'
    expect(
      screen.getByText(/select HKD\/SGD currency for apples-to-apples salary sorting/i),
    ).toBeInTheDocument();

    // CSV export carries the active sort_by
    await user.click(screen.getByRole('button', { name: /Export CSV/i }));
    await waitFor(() => {
      expect(api.exportCalls).toHaveLength(1);
      expect(api.exportCalls[0].body.sort_by).toBe('salary_desc');
    });

    // Selecting HKD + Apply Filters clears the currency hint
    await user.selectOptions(screen.getByLabelText('Effective Currency'), 'HKD');
    await user.click(screen.getByRole('button', { name: /Apply Filters/i }));
    await waitFor(() => {
      expect(
        screen.queryByText(/select HKD\/SGD currency for apples-to-apples salary sorting/i),
      ).not.toBeInTheDocument();
    });

    // Switching back to 'relevance' omits sort_by from URL
    await user.selectOptions(sortSelect, 'relevance');
    await waitFor(() => {
      expect(router.state.location.search).not.toHaveProperty('sort_by');
      expect(api.searchCalls.at(-1)?.body.sort_by).toBe('relevance');
    });
  });

  it('caches job details and similar jobs across repeated selections and debounces /similar during rapid J/K stepping', async () => {
    const user = userEvent.setup();
    const api = installMockApi();

    renderJobsWorkspace();
    const detailPane = await screen.findByRole('region', {
      name: 'Job detail preview',
    });
    await within(detailPane).findByRole('heading', {
      name: 'Staff Python Platform Engineer',
    });

    // Wait for initial Job 1 detail + debounced similar jobs fetch
    await waitFor(() => {
      expect(api.detailCalls).toContain(JOB_1_SUMMARY.id);
      expect(api.similarCalls).toContain(JOB_1_SUMMARY.id);
    });
    const job1DetailCountBefore = api.detailCalls.filter(
      (id) => id === JOB_1_SUMMARY.id,
    ).length;
    const job1SimilarCountBefore = api.similarCalls.filter(
      (id) => id === JOB_1_SUMMARY.id,
    ).length;

    // Rapidly press J twice (Job 1 -> Job 2 -> Job 3) before 120ms debounce expires
    await user.keyboard('jj');
    await within(detailPane).findByRole('heading', {
      name: 'Principal Data Architect',
    });

    // Wait for settled Job 3 /similar request
    await waitFor(() => {
      expect(api.similarCalls).toContain(JOB_3_MANUAL_SUMMARY.id);
    });
    // Intermediate Job 2 must NOT have triggered a wasted /similar HTTP fetch
    expect(api.similarCalls).not.toContain(JOB_2_SOCIAL_SUMMARY.id);

    // Step back to Job 1 via list click -> 0ms cache hit with zero redundant detail or similar refetch
    const listbox = screen.getByRole('listbox', { name: 'Job postings' });
    await user.click(
      within(listbox).getByRole('option', {
        name: /Staff Python Platform Engineer/i,
      }),
    );
    await within(detailPane).findByRole('heading', {
      name: 'Staff Python Platform Engineer',
    });
    await act(async () => { await new Promise((resolve) => setTimeout(resolve, 180)); });

    expect(
      api.detailCalls.filter((id) => id === JOB_1_SUMMARY.id).length,
    ).toBe(job1DetailCountBefore);
    expect(
      api.similarCalls.filter((id) => id === JOB_1_SUMMARY.id).length,
    ).toBe(job1SimilarCountBefore);
  });

  it('retains accepted results on contradictory page-2 metadata and auto-recovers shrinking out-of-range pages to page 1', async () => {
    const user = userEvent.setup();
    installMockApi();
    const originalFetch = globalThis.fetch;
    let page1Calls = 0;
    let page2Calls = 0;

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method ?? 'GET').toUpperCase();
        if (url.includes('/api/jobs/search') && !url.includes('/facets') && !url.includes('/export') && method === 'POST') {
          const body = JSON.parse(String(init?.body ?? '{}')) as { page?: number };
          if (body.page === 2) {
            page2Calls += 1;
            if (page2Calls === 1) {
              return makeJsonResponse(
                {
                  jobs: [JOB_2_SOCIAL_SUMMARY],
                  total: 25,
                  page: 2,
                  page_size: 24,
                  total_pages: 1,
                },
                { requestId: 'req-jobs-bad-p2' },
              );
            }
            // Shrunk dataset: page 2 is now empty and total_pages shrank to 1
            return makeJsonResponse({
              jobs: [],
              total: 1,
              page: 2,
              page_size: 25,
              total_pages: 1,
            });
          }
          page1Calls += 1;
          if (page1Calls === 1) {
            return makeJsonResponse({
              jobs: [JOB_1_SUMMARY],
              total: 26,
              page: 1,
              page_size: 25,
              total_pages: 2,
            });
          }
          return makeJsonResponse({
            jobs: [JOB_1_SUMMARY],
            total: 1,
            page: 1,
            page_size: 25,
            total_pages: 1,
          });
        }
        return originalFetch(input, init);
      }),
    );

    renderJobsWorkspace();
    const listbox = await screen.findByRole('listbox', { name: 'Job postings' });
    expect(within(listbox).getByText('Staff Python Platform Engineer')).toBeInTheDocument();

    // Go to page 2 -> contradictory metadata rejected while retaining page 1 rows
    await user.click(screen.getByRole('button', { name: /^Next$/i }));
    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent(/total_pages contradicts total and page_size/i);
    expect(within(screen.getByRole('listbox', { name: 'Job postings' })).getByText('Staff Python Platform Engineer')).toBeInTheDocument();

    // Retry returns shrunk empty page 2 -> auto-recovers back to page 1 cleanly
    await user.click(within(alert).getByRole('button', { name: 'Retry' }));
    await waitFor(() => {
      expect(screen.queryByRole('alert')).not.toBeInTheDocument();
      expect(screen.getByText('Page 1 of 1')).toBeInTheDocument();
    });
    expect(within(screen.getByRole('listbox', { name: 'Job postings' })).getByText('Staff Python Platform Engineer')).toBeInTheDocument();
  });

  it('surfaces Normalized Monthly Salary + raw evidence, Related Jobs error/Retry, social-post contact fallback, and JobIntakeSheet in-flight/beforeunload/lookup guards', async () => {
    const user = userEvent.setup({ delay: null });
    installMockApi();

    let resolveManualSave!: (res: Response) => void;
    let manualPostCount = 0;
    let failSimilar = true;
    let failCompanyLookup = true;

    const originalFetch = globalThis.fetch;
    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method ?? 'GET').toUpperCase();

        if (url.includes('/api/jobs/search') && method === 'POST') {
          return makeJsonResponse({
            jobs: [
              {
                ...JOB_1_SUMMARY,
                effective_salary_currency: 'SGD',
                currency_inferred: false,
                normalized_monthly_salary_min: 6000,
                normalized_monthly_salary_max: 7000,
                salary_currency: 'SGD',
                salary_min: 72000,
                salary_max: 84000,
                salary_period: 'year',
                salary_range: 'SGD 72,000 - 84,000 per annum',
              },
              {
                ...JOB_2_SOCIAL_SUMMARY,
                hiring_contact_evidence: null,
              },
            ],
            total: 2,
            page: 1,
            page_size: 25,
            total_pages: 1,
            result_kind: 'exhaustive',
            export_max_rows: 10000,
            facets: {},
          });
        }

        if (url.includes(`/api/jobs/${JOB_1_SUMMARY.id}/similar`)) {
          if (failSimilar) {
            return makeJsonResponse(
              { detail: 'Vector service temporarily down' },
              { status: 503, requestId: 'req-sim-503' },
            );
          }
          return makeJsonResponse({
            recommendations: [
              {
                id: JOB_2_SOCIAL_SUMMARY.id,
                job_id: JOB_2_SOCIAL_SUMMARY.job_id,
                title: JOB_2_SOCIAL_SUMMARY.title,
                company_name: JOB_2_SOCIAL_SUMMARY.company_name,
                location: JOB_2_SOCIAL_SUMMARY.location,
                score: 0.91,
              },
            ],
          });
        }

        if (url.includes(`/api/jobs/${JOB_2_SOCIAL_SUMMARY.id}`) && !url.includes('/similar')) {
          return makeJsonResponse({
            ...JOB_DETAILS[JOB_2_SOCIAL_SUMMARY.id],
            hiring_contact_evidence: {
              author_profile_url: 'javascript:alert(1)',
              post_url: 'data:text/html,xss',
            },
          });
        }

        if (url.includes('/api/companies') && method === 'GET') {
          if (failCompanyLookup) {
            return makeJsonResponse(
              { detail: 'Company directory unreachable' },
              { status: 503, requestId: 'req-comp-503' },
            );
          }
          return makeJsonResponse({
            items: [{ id: 'comp-ok-1', name: 'Merlion Cloud', location: 'SG' }],
          });
        }

        if (url.includes('/api/jobs/manual') && method === 'POST') {
          manualPostCount += 1;
          return new Promise<Response>((resolve) => {
            resolveManualSave = resolve;
          });
        }

        return originalFetch(input, init);
      }),
    );

    const confirmSpy = vi.spyOn(window, 'confirm').mockReturnValue(true);
    renderJobsWorkspace();

    const detailPane = await screen.findByRole('region', {
      name: 'Job detail preview',
    });

    // Normalized Monthly Salary + preserved raw salary evidence appear in detail pane
    expect(
      await within(detailPane).findByText('SGD 6k–7k/mo'),
    ).toBeInTheDocument();
    expect(
      within(detailPane).getByText('(SGD 72,000 - 84,000 per annum)'),
    ).toBeInTheDocument();

    // Related Jobs renders inline error + Retry when /similar fails, then recovers on Retry
    const relatedSection = await within(detailPane).findByRole('region', {
      name: 'Related jobs',
    });
    expect(
      await within(relatedSection).findByText(/Vector service temporarily down/i),
    ).toBeInTheDocument();
    failSimilar = false;
    await user.click(
      within(relatedSection).getByRole('button', { name: /Retry/i }),
    );
    expect(
      await within(relatedSection).findByText(/Founding AI Engineer/i),
    ).toBeInTheDocument();

    // Social post with missing/unsafe contact URLs shows fallback message rather than empty card
    const listbox = screen.getByRole('listbox', { name: 'Job postings' });
    await user.click(
      within(listbox).getByRole('option', {
        name: /Founding AI Engineer/i,
      }),
    );
    const contactCard = await within(detailPane).findByRole('region', {
      name: 'Hiring Contact Evidence',
    });
    expect(
      within(contactCard).getByText(/No structured hiring contact metadata recorded/i),
    ).toBeInTheDocument();

    // JobIntakeSheet: company lookup error + Retry recovery
    await user.click(screen.getByRole('button', { name: /Add Job/i }));
    const dialog = await screen.findByRole('dialog');
    await user.click(
      within(dialog).getByRole('button', { name: /Existing Company/i }),
    );
    expect(
      await within(dialog).findByText(/Company directory unreachable/i),
    ).toBeInTheDocument();
    failCompanyLookup = false;
    await user.click(within(dialog).getByRole('button', { name: /^Retry$/i }));
    expect(
      await within(dialog).findByRole('button', { name: /Merlion Cloud/i }),
    ).toBeInTheDocument();
    await user.click(
      within(dialog).getByRole('button', { name: /Merlion Cloud/i }),
    );
    await user.type(
      within(dialog).getByLabelText(/Job Title/i),
      'Staff Systems Architect',
    );

    // beforeunload warns while dirty
    const unloadEvent = new Event('beforeunload', { cancelable: true });
    window.dispatchEvent(unloadEvent);
    expect(unloadEvent.defaultPrevented).toBe(true);

    // In-flight Save Job disables Cancel, ignores Escape, and prevents double submit
    await user.click(within(dialog).getByRole('button', { name: 'Save Job' }));
    await waitFor(() => expect(manualPostCount).toBe(1));
    expect(within(dialog).getByRole('button', { name: 'Cancel' })).toBeDisabled();
    await user.keyboard('{Escape}');
    expect(screen.getByRole('dialog')).toBeInTheDocument();
    expect(confirmSpy).not.toHaveBeenCalled();

    // Settle in-flight save cleanly without triggering discard prompt
    resolveManualSave(
      makeJsonResponse({
        ...JOB_DETAILS[JOB_3_MANUAL_SUMMARY.id],
        id: '99999999-9999-4999-8999-999999999999',
        title: 'Staff Systems Architect',
      }),
    );
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
    );
    expect(confirmSpy).not.toHaveBeenCalled();
  });

  it('guards CSV export against double-click, announces prepared download, and wraps narrow error banners and active filter chips', async () => {
    const user = userEvent.setup({ delay: null });
    let exportAttempts = 0;
    let resolveFirstExport!: (res: Response) => void;
    let failSearch = false;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url =
        typeof input === 'string'
          ? input
          : input instanceof Request
            ? input.url
            : String(input);
      const method = (init?.method ?? 'GET').toUpperCase();

      if (url.includes('/api/jobs/filters')) {
        return makeJsonResponse({
          locations: ['Hong Kong'],
          regions: ['HK'],
          industries: ['Technology'],
          source_classifications: [],
          employment_types: [],
        });
      }
      if (url.includes('/api/companies/industries')) {
        return makeJsonResponse({ industries: [] });
      }
      if (url.includes('/api/job-intelligence/skills/tree')) {
        return makeJsonResponse({ nodes: [] });
      }
      if (url.includes('/api/jobs/search/export') && method === 'POST') {
        exportAttempts += 1;
        if (exportAttempts === 1) {
          return new Promise<Response>((resolve) => {
            resolveFirstExport = resolve;
          });
        }
        return makeJsonResponse(
          { detail: 'Export row limit (10,000) exceeded for current scope.' },
          {
            status: 422,
            requestId: 'req-export-mobile-wrap-0123456789abcdef',
          },
        );
      }
      if (url.includes('/api/jobs/search') && method === 'POST') {
        if (failSearch) {
          return makeJsonResponse(
            { detail: 'Search backend temporarily overloaded.' },
            {
              status: 503,
              requestId: 'req-search-mobile-wrap-fedcba9876543210',
            },
          );
        }
        return makeJsonResponse({
          jobs: [JOB_1_SUMMARY],
          total: 1,
          page: 1,
          page_size: 25,
          total_pages: 1,
          result_kind: 'exhaustive',
          facets: {
            sources: [],
            countries: [{ id: 'HK', label: 'Hong Kong', count: 1 }],
            employer_kinds: [],
            company_industries: [],
            source_classifications: [],
            employment_types: [],
            skills: [],
            companies: [],
          },
        });
      }
      if (url.includes(`/api/jobs/${JOB_1_SUMMARY.id}/similar`)) {
        return makeJsonResponse({
          source_job_id: JOB_1_SUMMARY.id,
          result_source: 'similarity',
          recommendations: [],
        });
      }
      if (url.includes(`/api/jobs/${JOB_1_SUMMARY.id}`)) {
        return makeJsonResponse(JOB_DETAILS[JOB_1_SUMMARY.id]);
      }
      return makeJsonResponse({});
    });

    const longCompany =
      'Distributed Systems & Cloud Settlement Platform Holdings Limited (Hong Kong / Singapore)';
    renderJobsWorkspace(
      `/jobs?company_id=comp-long&company_name=${encodeURIComponent(longCompany)}`,
    );

    await screen.findByRole('listbox', { name: 'Job postings' });

    // Active filter chip truncates safely for narrow viewports
    const activeFilters = screen.getByLabelText('Active filters');
    const removeChipBtn = within(activeFilters).getByRole('button', {
      name: `Remove Company: ${longCompany}`,
    });
    const chipBadge = removeChipBtn.parentElement!;
    expect(chipBadge.className).toContain('max-w-full');
    expect(chipBadge.className).toContain('min-w-0');
    expect(removeChipBtn.previousElementSibling?.className).toContain('truncate');

    // Synchronous double-click on Export CSV triggers only one request
    const exportBtn = screen.getByRole('button', { name: /Export CSV/i });
    exportBtn.click();
    exportBtn.click();
    await waitFor(() => expect(exportAttempts).toBe(1));

    resolveFirstExport(
      new Response('id,title\n1,Staff Python Platform Engineer\n', {
        status: 200,
        headers: {
          'Content-Type': 'text/csv',
          'Content-Disposition': 'attachment; filename="hong-kong-jobs.csv"',
        },
      }),
    );

    const exportStatus = await screen.findByRole('status');
    expect(exportStatus).toHaveTextContent(
      'CSV prepared (hong-kong-jobs.csv); download requested.',
    );

    // Next export fails -> notice clears and inline alert wraps cleanly on narrow screens
    await user.click(screen.getByRole('button', { name: /Export CSV/i }));
    const exportAlert = await screen.findByRole('alert');
    expect(exportAlert).toHaveTextContent(/Export row limit/i);
    expect(screen.queryByRole('status')).not.toBeInTheDocument();

    const exportRetry = within(exportAlert).getByRole('button', {
      name: 'Retry',
    });
    expect(exportRetry.className).toContain('shrink-0');
    expect(exportRetry.parentElement?.className).toContain('flex-wrap');
    expect(exportRetry.previousElementSibling?.className).toContain('min-w-0');
    await user.click(
      within(exportAlert).getByRole('button', { name: /Technical Details/i }),
    );
    expect(
      within(exportAlert).getByText(
        'Diagnostic ID: req-export-mobile-wrap-0123456789abcdef',
      ).className,
    ).toContain('break-all');

    // Search error while prior rows are visible wraps cleanly
    failSearch = true;
    await user.type(screen.getByLabelText('Search jobs'), 'golang');
    await user.click(screen.getByRole('button', { name: /^Search$/i }));
    const resultsRegion = screen.getByRole('region', { name: 'Job results' });
    const searchAlert = await within(resultsRegion).findByRole('alert');
    const searchRetry = within(searchAlert).getByRole('button', {
      name: 'Retry',
    });
    expect(searchRetry.className).toContain('shrink-0');
    expect(searchRetry.parentElement?.className).toContain('flex-wrap');
    expect(searchRetry.previousElementSibling?.className).toContain('break-words');
    await user.click(
      within(searchAlert).getByRole('button', { name: /Technical Details/i }),
    );
    expect(
      within(searchAlert).getByText(
        'Diagnostic ID: req-search-mobile-wrap-fedcba9876543210',
      ).className,
    ).toContain('break-all');
  });

  it('guards J/K stepping while typing in inputs/selects and recovers from empty search state via Reset filters', async () => {
    const user = userEvent.setup({ delay: null });

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url =
        typeof input === 'string'
          ? input
          : input instanceof Request
            ? input.url
            : String(input);
      const method = (init?.method ?? 'GET').toUpperCase();

      if (url.includes('/api/jobs/filters')) {
        return makeJsonResponse({
          locations: ['Singapore', 'Hong Kong'],
          regions: ['SG', 'HK'],
          industries: ['FinTech'],
          source_classifications: [],
          employment_types: [],
        });
      }
      if (url.includes('/api/companies/industries')) {
        return makeJsonResponse({ industries: [] });
      }
      if (url.includes('/api/job-intelligence/skills/tree')) {
        return makeJsonResponse({ nodes: [] });
      }
      if (url.includes('/api/jobs/search') && method === 'POST') {
        const body = init?.body ? (JSON.parse(String(init.body)) as {
          scope?: { layers?: Array<{ text_expression?: string }> };
        }) : {};
        const query = body.scope?.layers?.[0]?.text_expression ?? '';
        const items = query.includes('zzzz')
          ? []
          : [JOB_1_SUMMARY, JOB_2_SOCIAL_SUMMARY];
        return makeJsonResponse({
          jobs: items,
          total: items.length,
          page: 1,
          page_size: 25,
          total_pages: items.length > 0 ? 1 : 0,
          result_kind: 'exhaustive',
          facets: {
            sources: [],
            countries: [],
            employer_kinds: [],
            company_industries: [],
            source_classifications: [],
            employment_types: [],
            skills: [],
            companies: [],
          },
        });
      }
      if (url.includes(`/api/jobs/${JOB_1_SUMMARY.id}/similar`)) {
        return makeJsonResponse({
          source_job_id: JOB_1_SUMMARY.id,
          result_source: 'similarity',
          recommendations: [],
        });
      }
      if (url.includes(`/api/jobs/${JOB_2_SOCIAL_SUMMARY.id}/similar`)) {
        return makeJsonResponse({
          source_job_id: JOB_2_SOCIAL_SUMMARY.id,
          result_source: 'similarity',
          recommendations: [],
        });
      }
      if (url.includes(`/api/jobs/${JOB_1_SUMMARY.id}`)) {
        return makeJsonResponse(JOB_DETAILS[JOB_1_SUMMARY.id]);
      }
      if (url.includes(`/api/jobs/${JOB_2_SOCIAL_SUMMARY.id}`)) {
        return makeJsonResponse(JOB_DETAILS[JOB_2_SOCIAL_SUMMARY.id]);
      }
      return makeJsonResponse({});
    });

    renderJobsWorkspace('/jobs');

    const listbox = await screen.findByRole('listbox', { name: 'Job postings' });
    const options = within(listbox).getAllByRole('option');
    expect(options[0]).toHaveAttribute('aria-selected', 'true');
    expect(options[1]).toHaveAttribute('aria-selected', 'false');

    // Typing 'j' inside the search input or select must NOT advance job selection
    const searchInput = screen.getByLabelText('Search jobs');
    await user.click(searchInput);
    await user.keyboard('j');
    expect(searchInput).toHaveValue('j');
    expect(options[0]).toHaveAttribute('aria-selected', 'true');
    expect(options[1]).toHaveAttribute('aria-selected', 'false');

    const sortSelect = screen.getByLabelText('Sort by');
    sortSelect.focus();
    await user.keyboard('j');
    expect(options[0]).toHaveAttribute('aria-selected', 'true');
    expect(options[1]).toHaveAttribute('aria-selected', 'false');

    // Outside typing targets, J advances and K rewinds selection
    (document.activeElement as HTMLElement | null)?.blur();
    await user.keyboard('j');
    await waitFor(() =>
      expect(within(listbox).getAllByRole('option')[1]).toHaveAttribute(
        'aria-selected',
        'true',
      ),
    );
    await user.keyboard('k');
    await waitFor(() =>
      expect(within(listbox).getAllByRole('option')[0]).toHaveAttribute(
        'aria-selected',
        'true',
      ),
    );

    // Search returning 0 rows shows empty state and recovers on Reset filters
    await user.clear(searchInput);
    await user.type(searchInput, 'zzzznonexistent{Enter}');

    expect(
      await screen.findByText('No jobs match the current filters.'),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole('listbox', { name: 'Job postings' }),
    ).not.toBeInTheDocument();

    const resultsRegion = screen.getByRole('region', { name: 'Job results' });
    await user.click(
      within(resultsRegion).getByRole('button', { name: 'Reset filters' }),
    );

    await waitFor(() =>
      expect(
        screen.getByRole('listbox', { name: 'Job postings' }),
      ).toBeInTheDocument(),
    );
    expect(searchInput).toHaveValue('');
  });
});
