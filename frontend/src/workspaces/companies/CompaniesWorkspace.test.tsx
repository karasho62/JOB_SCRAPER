import {
  act,
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import {
  Outlet,
  RouterProvider,
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  useSearch,
} from '@tanstack/react-router';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { CompaniesListResponse } from './types';
import { CompaniesWorkspace } from './CompaniesWorkspace';
import { decodeCompaniesListResponse } from './useCompanies';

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

function JobsDestinationProbe() {
  const search = useSearch({ strict: false }) as Record<string, unknown>;
  return (
    <div>
      <h1>Jobs Destination</h1>
      <div data-testid="jobs-destination-search">{JSON.stringify(search)}</div>
    </div>
  );
}

function renderCompaniesWorkspace(options?: {
  initialPath?: string;
  enrichmentPollIntervalMs?: number;
}) {
  const initialPath = options?.initialPath ?? '/companies';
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

  const rootRoute = createRootRoute({
    component: () => <Outlet />,
  });

  const companiesRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/companies',
    component: () => (
      <CompaniesWorkspace
        enrichmentPollIntervalMs={options?.enrichmentPollIntervalMs}
      />
    ),
  });

  const jobsRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/jobs',
    component: JobsDestinationProbe,
  });

  const routeTree = rootRoute.addChildren([companiesRoute, jobsRoute]);
  const history = createMemoryHistory({ initialEntries: [initialPath] });
  const router = createRouter({ routeTree, history });

  const utils = render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );

  return { ...utils, queryClient, router };
}

function makeGroupedSampleCompanies() {
  return [
    {
      id: '11111111-1111-4111-8111-111111111111',
      company_id: '998877',
      name: 'Acme Cloud HK',
      canonical_employer_id: 'ce-acme-cloud',
      canonical_employer_name: 'Acme Cloud',
      employer_kind: 'direct',
      source_site: 'jobsdb',
      grouped_sources: ['jobsdb', 'jobstreet_sg'],
      countries: ['HK', 'SG'],
      location: 'Central, Hong Kong',
      website: 'https://acmecloud.example.com',
      primary_industry_code: 'tech_enterprise_saas',
      primary_industry_label: 'Enterprise Software & SaaS',
      primary_industry_label_zh_hk: '企業軟件與 SaaS',
      industry_override_by_operator: false,
      employer_kind_override_by_operator: false,
      job_count: 22,
      ai_description: 'Enterprise cloud infrastructure and SaaS platform.',
      ai_description_updated_at: '2026-11-28T10:00:00Z',
      created_at: '2026-11-20T00:00:00Z',
      updated_at: '2026-11-28T10:00:00Z',
    },
    {
      id: '22222222-2222-4222-8222-222222222222',
      company_id: 'jobstreet_sg:998877',
      name: 'Acme Cloud SG',
      canonical_employer_id: 'ce-acme-cloud',
      canonical_employer_name: 'Acme Cloud',
      employer_kind: 'direct',
      source_site: 'jobstreet_sg',
      grouped_sources: ['jobsdb', 'jobstreet_sg'],
      countries: ['HK', 'SG'],
      location: 'Raffles Place, Singapore',
      website: 'https://acmecloud.example.com',
      primary_industry_code: 'tech_enterprise_saas',
      primary_industry_label: 'Enterprise Software & SaaS',
      primary_industry_label_zh_hk: '企業軟件與 SaaS',
      industry_override_by_operator: false,
      employer_kind_override_by_operator: false,
      job_count: 22,
      ai_description: null,
      ai_description_updated_at: null,
      created_at: '2026-11-21T00:00:00Z',
      updated_at: '2026-11-28T10:00:00Z',
    },
    {
      id: '33333333-3333-4333-8333-333333333333',
      company_id: 'ctgoodjobs:mp-001',
      name: 'Michael Page',
      canonical_employer_id: 'ce-michael-page',
      canonical_employer_name: 'Michael Page',
      employer_kind: 'agency',
      source_site: 'ctgoodjobs',
      grouped_sources: ['ctgoodjobs', 'linkedin'],
      countries: ['HK', 'SG'],
      location: 'Admiralty, Hong Kong',
      primary_industry_code: 'recruit_executive_search',
      primary_industry_label: 'Executive Search & Headhunting',
      primary_industry_label_zh_hk: '高管獵頭與人才搜尋',
      industry_override_by_operator: false,
      employer_kind_override_by_operator: false,
      job_count: 31,
      ai_description: null,
      ai_description_updated_at: null,
      created_at: '2026-11-22T00:00:00Z',
      updated_at: '2026-11-28T10:00:00Z',
    },
  ];
}

describe('CompaniesWorkspace', () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    vi.spyOn(window, 'scrollTo').mockImplementation(() => {});
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('keeps search and filters completely unlocked during an active AI enrichment run with zero lockout copy', async () => {
    const user = userEvent.setup();
    const listRequests: URL[] = [];
    const companies = makeGroupedSampleCompanies();

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );

      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({ detail: 'Not Found' }, { status: 404 });
      }

      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse({
          id: 'run-active-1',
          status: 'running',
          total_items: 10,
          pending_items: 6,
          completed_items: 4,
          failed_items: 0,
          mode: 'generate_missing',
          requested_limit: 10,
          web_search_enabled: false,
          current_company_id: companies[0].id,
          current_company_name: 'Acme Cloud',
          error_message: null,
        });
      }

      if (url.pathname === '/api/companies') {
        listRequests.push(url);
        const q = (url.searchParams.get('q') ?? '').toLowerCase();
        const status = url.searchParams.get('status') ?? 'all';
        const filtered = companies.filter((item) => {
          if (q && !item.name.toLowerCase().includes(q)) return false;
          if (status === 'ready' && !item.ai_description) return false;
          if (status === 'pending' && item.ai_description) return false;
          return true;
        });
        return jsonResponse({
          items: filtered,
          total: filtered.length,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }

      return jsonResponse({ detail: 'Unexpected request' }, { status: 404 });
    });

    renderCompaniesWorkspace({ enrichmentPollIntervalMs: 60_000 });

    // Inline active run pill is visible without blocking the directory
    expect(
      await screen.findByText(/Enriching companies · 4\/10 \(Acme Cloud\)/i),
    ).toBeInTheDocument();

    // Zero defensive lockouts or legacy healthy banners
    expect(
      screen.queryByText(/I have reviewed current runs/i),
    ).not.toBeInTheDocument();
    expect(
      screen.queryByText(/Operational overview/i),
    ).not.toBeInTheDocument();
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();

    // Search, status tabs, employer kind, country, and industry filters remain enabled
    const searchInput = screen.getByLabelText('Search employers');
    const kindSelect = screen.getByLabelText('Filter by employer kind');
    const countrySelect = screen.getByLabelText('Filter by country');
    const industryL1Select = screen.getByLabelText('Filter by industry sector');
    const enrichedTab = screen.getByRole('tab', { name: 'Enriched' });

    expect(searchInput).toBeEnabled();
    expect(kindSelect).toBeEnabled();
    expect(countrySelect).toBeEnabled();
    expect(industryL1Select).toBeEnabled();
    expect(enrichedTab).toBeEnabled();

    // Interactive search & filtering while run is active
    await user.type(searchInput, 'Acme');
    await waitFor(() => {
      expect(
        listRequests.some((url) => url.searchParams.get('q') === 'Acme'),
      ).toBe(true);
    });

    await user.click(enrichedTab);
    await waitFor(() => {
      expect(
        listRequests.some((url) => url.searchParams.get('status') === 'ready'),
      ).toBe(true);
    });

    await user.selectOptions(kindSelect, 'direct');
    expect(screen.getByRole('button', { name: 'Acme Cloud' })).toBeInTheDocument();
    expect(
      screen.queryByRole('button', { name: 'Michael Page' }),
    ).not.toBeInTheDocument();
  });

  it('groups global Canonical Employers across HK/SG sources, shows Direct vs Agency and 2-level Industry, and navigates to /jobs on View Jobs click', async () => {
    const user = userEvent.setup();
    const companies = makeGroupedSampleCompanies();

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({ detail: 'Not Found' }, { status: 404 });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse(null);
      }
      if (url.pathname === '/api/companies') {
        return jsonResponse({
          items: companies,
          total: companies.length,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }
      return jsonResponse({}, { status: 404 });
    });

    renderCompaniesWorkspace();

    // Wait for grouped Canonical Employers to load with zero healthy banners
    const acmeHeading = await screen.findByRole('button', {
      name: 'Acme Cloud',
    });
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    expect(screen.queryByText(/Diagnostic ID/i)).not.toBeInTheDocument();
    expect(
      screen.queryByText(/I have reviewed current runs/i),
    ).not.toBeInTheDocument();

    // Two raw HK/SG rows sharing canonical_employer_id collapse into ONE Acme Cloud card
    const cards = screen.getAllByRole('article');
    expect(cards).toHaveLength(2);

    const acmeCard = acmeHeading.closest('article')!;
    expect(within(acmeCard).getByText('Direct Employer')).toBeInTheDocument();
    expect(within(acmeCard).getByText('HK')).toBeInTheDocument();
    expect(within(acmeCard).getByText('SG')).toBeInTheDocument();
    expect(within(acmeCard).getByText('JobsDB')).toBeInTheDocument();
    expect(within(acmeCard).getByText('JobStreet SG')).toBeInTheDocument();
    expect(
      within(acmeCard).getByText(
        'Technology & Software › Enterprise Software & SaaS',
      ),
    ).toBeInTheDocument();
    // Canonical siblings carrying aggregated job_count: 22 render 22 jobs (not double-counted 44)
    expect(within(acmeCard).getByText('22 jobs')).toBeInTheDocument();

    const agencyCard = screen
      .getByRole('button', { name: 'Michael Page' })
      .closest('article')!;
    expect(
      within(agencyCard).getByText('Recruitment Agency'),
    ).toBeInTheDocument();
    expect(within(agencyCard).getByText('CTGoodJobs')).toBeInTheDocument();
    expect(within(agencyCard).getByText('LinkedIn')).toBeInTheDocument();
    expect(
      within(agencyCard).getByText(
        'Recruitment & Staffing › Executive Search & Headhunting',
      ),
    ).toBeInTheDocument();
    expect(within(agencyCard).getByText('31 jobs')).toBeInTheDocument();

    // Click View 22 Jobs -> navigates cleanly to /jobs scoped to Acme Cloud
    const viewJobsLink = within(acmeCard).getByRole('link', {
      name: /View 22 Jobs/i,
    });
    await user.click(viewJobsLink);

    expect(
      await screen.findByRole('heading', { name: 'Jobs Destination' }),
    ).toBeInTheDocument();
    const searchPayload = JSON.parse(
      screen.getByTestId('jobs-destination-search').textContent || '{}',
    ) as Record<string, string>;
    expect(searchPayload).toEqual({
      company_id: '11111111-1111-4111-8111-111111111111',
      company_name: 'Acme Cloud',
    });
  });

  it('fetches 2-level bilingual tree from GET /api/companies/industries and applies immediate PATCH /api/companies/{id}/classification with exact Stage 3 schema', async () => {
    const user = userEvent.setup();
    const companies = makeGroupedSampleCompanies();
    const patchCalls: Array<{ url: string; body: Record<string, unknown> }> = [];
    let industriesFetchCount = 0;
    let industriesHasRequestId = false;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method ?? 'GET').toUpperCase();

      if (url.pathname === '/api/companies/industries') {
        industriesFetchCount += 1;
        const headers = new Headers(init?.headers);
        industriesHasRequestId = Boolean(headers.get('X-Request-ID'));
        return jsonResponse({
          industries: [
            {
              code: 'technology_software',
              parent_code: null,
              level: 1,
              name_en: 'Technology & Software',
              name_zh_hk: '科技與軟件',
              sort_order: 100,
              children: [
                {
                  code: 'tech_enterprise_saas',
                  parent_code: 'technology_software',
                  level: 2,
                  name_en: 'Enterprise Software & SaaS',
                  name_zh_hk: '企業軟件與 SaaS',
                  sort_order: 101,
                  children: [],
                },
              ],
            },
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
          ],
        });
      }

      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse(null);
      }

      if (url.pathname === '/api/companies' && method === 'GET') {
        return jsonResponse({
          items: companies,
          total: companies.length,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }

      if (
        url.pathname ===
          '/api/companies/11111111-1111-4111-8111-111111111111/classification' &&
        method === 'PATCH'
      ) {
        const body = JSON.parse(String(init?.body ?? '{}')) as Record<
          string,
          unknown
        >;
        patchCalls.push({ url: url.pathname, body });
        for (const row of companies) {
          if (row.canonical_employer_id !== 'ce-acme-cloud') continue;
          Object.assign(row, {
            ...body,
            primary_industry_label: 'Digital Payments & Wallets',
            primary_industry_label_zh_hk: '電子支付與錢包',
            industry_override_by_operator: true,
            employer_kind_override_by_operator: true,
          });
        }
        return jsonResponse(companies[0]);
      }

      return jsonResponse({}, { status: 404 });
    });

    renderCompaniesWorkspace();

    const acmeButton = await screen.findByRole('button', {
      name: 'Acme Cloud',
    });
    await waitFor(() => {
      expect(industriesFetchCount).toBeGreaterThanOrEqual(1);
    });
    expect(industriesHasRequestId).toBe(true);

    const acmeCard = acmeButton.closest('article')!;
    await user.click(
      within(acmeCard).getByRole('button', { name: /Edit Classification/i }),
    );

    const dialog = await screen.findByRole('dialog');
    // Linked HK/SG source records are displayed
    expect(within(dialog).getByText('Acme Cloud HK')).toBeInTheDocument();
    expect(within(dialog).getByText('Acme Cloud SG')).toBeInTheDocument();

    // Bilingual options loaded from GET /api/companies/industries
    expect(
      within(dialog).getByRole('option', {
        name: /FinTech & Financial Services · 金融科技與金融服務/,
      }),
    ).toBeInTheDocument();

    // Technical Details is collapsed by default, revealing raw IDs only when expanded
    expect(within(dialog).queryByText('ce-acme-cloud')).not.toBeInTheDocument();
    await user.click(
      within(dialog).getByRole('button', { name: 'Technical Details' }),
    );
    expect(within(dialog).getByText('ce-acme-cloud')).toBeInTheDocument();

    // Immediately override employer_kind to agency & 2-level industry to FinTech > Digital Payments & Wallets
    await user.selectOptions(
      within(dialog).getByLabelText('Employer Kind'),
      'agency',
    );
    await user.selectOptions(
      within(dialog).getByLabelText('Industry Sector'),
      'fintech_financial_services',
    );
    await user.selectOptions(
      within(dialog).getByLabelText('Sub-Industry'),
      'fintech_payments',
    );

    await user.click(
      within(dialog).getByRole('button', { name: /Save Classification/i }),
    );

    // Confirm exact CompanyClassificationUpdateSchema PATCH payload (extra="forbid")
    await waitFor(() => {
      expect(patchCalls).toHaveLength(1);
    });
    expect(patchCalls[0]).toEqual({
      url: '/api/companies/11111111-1111-4111-8111-111111111111/classification',
      body: {
        employer_kind: 'agency',
        primary_industry_code: 'fintech_payments',
      },
    });

    expect(
      await within(dialog).findByText('Classification saved'),
    ).toBeInTheDocument();
    expect(within(dialog).getByText('Operator override')).toBeInTheDocument();

    // Close drawer and verify directory card reflects updated classification immediately
    await user.click(within(dialog).getByRole('button', { name: 'Close' }));
    const updatedCard = screen
      .getByRole('button', { name: 'Acme Cloud' })
      .closest('article')!;
    expect(
      within(updatedCard).getByText('Recruitment Agency'),
    ).toBeInTheDocument();
    expect(
      within(updatedCard).getByText(
        'FinTech & Financial Services › Digital Payments & Wallets',
      ),
    ).toBeInTheDocument();
    expect(
      within(updatedCard).getByText('Operator override'),
    ).toBeInTheDocument();
  });

  it('stops polling automatically once an active enrichment run reaches completed and refreshes companies', async () => {
    let runPollCount = 0;
    let companyListFetchCount = 0;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({ detail: 'Not Found' }, { status: 404 });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        runPollCount += 1;
        if (runPollCount === 1) {
          return jsonResponse({
            id: 'run-poll-1',
            status: 'running',
            total_items: 5,
            pending_items: 3,
            completed_items: 2,
            failed_items: 0,
            mode: 'generate_missing',
            requested_limit: 5,
            web_search_enabled: false,
            current_company_id: '33333333-3333-4333-8333-333333333333',
            current_company_name: 'Michael Page',
            error_message: null,
          });
        }
        return jsonResponse({
          id: 'run-poll-1',
          status: 'completed',
          total_items: 5,
          pending_items: 0,
          completed_items: 5,
          failed_items: 0,
          mode: 'generate_missing',
          requested_limit: 5,
          web_search_enabled: false,
          current_company_id: null,
          current_company_name: null,
          error_message: null,
        });
      }
      if (url.pathname === '/api/companies') {
        companyListFetchCount += 1;
        return jsonResponse({
          items: [
            {
              id: '33333333-3333-4333-8333-333333333333',
              company_id: 'ctgoodjobs:mp-001',
              name: 'Michael Page',
              employer_kind: 'agency',
              source_site: 'ctgoodjobs',
              country_code: 'HK',
              job_count: 31,
              ai_description:
                companyListFetchCount >= 2
                  ? 'Specialist recruitment consultancy across Asia-Pacific.'
                  : null,
              created_at: '2026-11-22T00:00:00Z',
              updated_at: '2026-11-28T10:00:00Z',
            },
          ],
          total: 1,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }
      return jsonResponse({}, { status: 404 });
    });

    renderCompaniesWorkspace({ enrichmentPollIntervalMs: 120 });

    // Initially running
    expect(
      await screen.findByText(/Enriching companies · 2\/5 \(Michael Page\)/i),
    ).toBeInTheDocument();

    // Transitions to completed -> active pill vanishes (Quiet Health) and list refreshes
    await waitFor(() => {
      expect(
        screen.queryByText(/Enriching companies/i),
      ).not.toBeInTheDocument();
    });
    expect(
      await screen.findByText(
        'Specialist recruitment consultancy across Asia-Pacific.',
      ),
    ).toBeInTheDocument();

    const pollsAfterCompletion = runPollCount;
    expect(pollsAfterCompletion).toBe(2);

    // Wait >2x poll interval to prove polling stopped completely
    await new Promise((resolve) => window.setTimeout(resolve, 260));
    expect(runPollCount).toBe(pollsAfterCompletion);
  });

  it('recovers cleanly with inline Retry and collapsible Technical Details on API failure', async () => {
    const user = userEvent.setup();
    let listAttempts = 0;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({ detail: 'Not Found' }, { status: 404 });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse(null);
      }
      if (url.pathname === '/api/companies') {
        listAttempts += 1;
        if (listAttempts === 1) {
          return jsonResponse(
            { detail: 'Database temporarily unavailable' },
            {
              status: 503,
              headers: { 'X-Request-ID': 'req-comp-503' },
            },
          );
        }
        return jsonResponse({
          items: [makeGroupedSampleCompanies()[0]],
          total: 1,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }
      return jsonResponse({}, { status: 404 });
    });

    renderCompaniesWorkspace();

    const alert = await screen.findByRole('alert');
    expect(within(alert).getByText('Unable to load companies')).toBeInTheDocument();
    expect(
      within(alert).getByText('Database temporarily unavailable'),
    ).toBeInTheDocument();

    // Diagnostic ID is hidden inside collapsed Technical Details by default
    expect(within(alert).queryByText('req-comp-503')).not.toBeInTheDocument();
    await user.click(
      within(alert).getByRole('button', { name: 'Technical Details' }),
    );
    expect(within(alert).getByText('req-comp-503')).toBeInTheDocument();

    // 1-click Retry recovers to healthy Quiet Health view
    await user.click(within(alert).getByRole('button', { name: 'Retry' }));

    expect(
      await screen.findByRole('button', { name: 'Acme Cloud' }),
    ).toBeInTheDocument();
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('supports 1-click Enrich Description on a company card and Retry Failed on a failed AI run', async () => {
    const user = userEvent.setup();
    const postCalls: string[] = [];
    const mutableMichaelPage = { ...makeGroupedSampleCompanies()[2] };

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method ?? 'GET').toUpperCase();

      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({ detail: 'Not Found' }, { status: 404 });
      }

      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse({
          id: 'run-failed-9',
          status: 'completed_with_failures',
          total_items: 5,
          pending_items: 0,
          completed_items: 3,
          failed_items: 2,
          mode: 'generate_missing',
          requested_limit: 5,
          web_search_enabled: false,
          current_company_id: null,
          current_company_name: null,
          error_message: null,
        });
      }

      if (
        url.pathname === '/api/companies/enrichment-runs/run-failed-9/retry-failed' &&
        method === 'POST'
      ) {
        postCalls.push(url.pathname);
        return jsonResponse({
          id: 'run-retry-10',
          status: 'running',
          total_items: 2,
          pending_items: 2,
          completed_items: 0,
          failed_items: 0,
          mode: 'generate_missing',
          requested_limit: 2,
          web_search_enabled: false,
          current_company_id: null,
          current_company_name: null,
          error_message: null,
        });
      }

      if (url.pathname === '/api/companies' && method === 'GET') {
        return jsonResponse({
          items: [mutableMichaelPage],
          total: 1,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }

      if (
        url.pathname ===
          '/api/companies/33333333-3333-4333-8333-333333333333/enrich-description' &&
        method === 'POST'
      ) {
        postCalls.push(url.pathname);
        mutableMichaelPage.ai_description =
          'Global recruitment agency serving HK and SG.';
        return jsonResponse({
          company_id: '33333333-3333-4333-8333-333333333333',
          ai_description: 'Global recruitment agency serving HK and SG.',
        });
      }

      return jsonResponse({}, { status: 404 });
    });

    renderCompaniesWorkspace({ enrichmentPollIntervalMs: 60_000 });

    // Failed run alert shows Retry Failed button
    expect(
      await screen.findByText(/Enrichment finished with 2 failed companies/i),
    ).toBeInTheDocument();

    // 1-click Enrich Description updates card in place
    await user.click(
      screen.getByRole('button', { name: /Enrich Description/i }),
    );
    expect(
      await screen.findByText('Global recruitment agency serving HK and SG.'),
    ).toBeInTheDocument();

    // 1-click Retry Failed starts retry run
    await user.click(screen.getByRole('button', { name: /Retry Failed/i }));
    expect(
      await screen.findByText(/Enriching companies · 0\/2/i),
    ).toBeInTheDocument();

    expect(postCalls).toEqual([
      '/api/companies/33333333-3333-4333-8333-333333333333/enrich-description',
      '/api/companies/enrichment-runs/run-failed-9/retry-failed',
    ]);
  });

  it('triggers Enrich Missing Companies with expected payload and sends exact Stage 3 industry_code & country_code query params', async () => {
    const user = userEvent.setup();
    const startRunBodies: Array<Record<string, unknown>> = [];
    const listRequests: URL[] = [];
    const companies = makeGroupedSampleCompanies();

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method ?? 'GET').toUpperCase();

      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({ detail: 'Not Found' }, { status: 404 });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse(null);
      }
      if (url.pathname === '/api/companies/enrichment-runs' && method === 'POST') {
        const body = JSON.parse(String(init?.body ?? '{}')) as Record<
          string,
          unknown
        >;
        startRunBodies.push(body);
        return jsonResponse({
          id: 'run-new-42',
          status: 'running',
          total_items: 2,
          pending_items: 2,
          completed_items: 0,
          failed_items: 0,
          mode: 'generate_missing',
          requested_limit: 10,
          web_search_enabled: false,
          current_company_id: null,
          current_company_name: null,
          error_message: null,
        });
      }
      if (url.pathname === '/api/companies' && method === 'GET') {
        listRequests.push(url);
        return jsonResponse({
          items: companies,
          total: companies.length,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }
      return jsonResponse({}, { status: 404 });
    });

    renderCompaniesWorkspace({ enrichmentPollIntervalMs: 60_000 });

    await screen.findByRole('button', { name: 'Acme Cloud' });

    // Start enrichment run via 1-click button
    await user.click(
      screen.getByRole('button', { name: /Enrich Missing Companies/i }),
    );
    expect(
      await screen.findByText(/Enriching companies · 0\/2/i),
    ).toBeInTheDocument();
    expect(startRunBodies).toEqual([
      {
        mode: 'generate_missing',
        requested_limit: 10,
        web_search_enabled: false,
        regenerate_confirmed: false,
      },
    ]);

    // 2-level Company Industry filter sends industry_code while run is active
    const l1Select = screen.getByLabelText('Filter by industry sector');
    const l2Select = screen.getByLabelText('Filter by sub-industry');
    expect(l2Select).toBeDisabled();

    await user.selectOptions(l1Select, 'technology_software');
    expect(l2Select).toBeEnabled();
    await user.selectOptions(l2Select, 'tech_enterprise_saas');

    await waitFor(() => {
      expect(
        listRequests.some(
          (url) => url.searchParams.get('industry_code') === 'tech_enterprise_saas',
        ),
      ).toBe(true);
    });

    expect(screen.getByRole('button', { name: 'Acme Cloud' })).toBeInTheDocument();
    expect(
      screen.queryByRole('button', { name: 'Michael Page' }),
    ).not.toBeInTheDocument();

    // Country filter sends country_code=SG
    await user.selectOptions(screen.getByLabelText('Filter by country'), 'SG');
    await waitFor(() => {
      expect(
        listRequests.some(
          (url) =>
            url.searchParams.get('country_code') === 'SG' &&
            url.searchParams.get('industry_code') === 'tech_enterprise_saas',
        ),
      ).toBe(true);
    });
    expect(screen.getByRole('button', { name: 'Acme Cloud' })).toBeInTheDocument();
  });

  it('allows bounded custom batch size (1..50) for Enrich Missing Companies and renders per-source linked_companies job counts in EmployerDetailSheet', async () => {
    const user = userEvent.setup();
    const startRunBodies: Array<Record<string, unknown>> = [];
    const companiesWithLinked = [
      {
        ...makeGroupedSampleCompanies()[0],
        job_count: 940,
        linked_companies: [
          {
            id: '11111111-1111-4111-8111-111111111111',
            company_id: '998877',
            name: 'Acme Cloud HK',
            source_site: 'jobsdb',
            country_code: 'HK',
            location: 'Central, Hong Kong',
            job_count: 379,
          },
          {
            id: '22222222-2222-4222-8222-222222222222',
            company_id: 'jobstreet_sg:998877',
            name: 'Acme Cloud SG',
            source_site: 'jobstreet_sg',
            country_code: 'SG',
            location: 'Raffles Place, Singapore',
            job_count: 287,
          },
          {
            id: '44444444-4444-4444-8444-444444444444',
            company_id: 'ctgoodjobs:998877',
            name: 'Acme Cloud',
            source_site: 'ctgoodjobs',
            country_code: 'HK',
            location: null,
            job_count: 274,
          },
        ],
      },
    ];

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method ?? 'GET').toUpperCase();
      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({ detail: 'Not Found' }, { status: 404 });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse(null);
      }
      if (url.pathname === '/api/companies/enrichment-runs' && method === 'POST') {
        const body = JSON.parse(String(init?.body ?? '{}')) as Record<
          string,
          unknown
        >;
        startRunBodies.push(body);
        return jsonResponse({ status: 'empty', run: null });
      }
      if (url.pathname === '/api/companies' && method === 'GET') {
        return jsonResponse({
          items: companiesWithLinked,
          total: 1,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }
      return jsonResponse({}, { status: 404 });
    });

    renderCompaniesWorkspace();
    const acmeBtn = await screen.findByRole('button', { name: 'Acme Cloud' });

    const batchInput = screen.getByLabelText('Company enrichment batch size');
    expect(batchInput).toHaveValue(10);
    await user.clear(batchInput);
    await user.type(batchInput, '99');
    await user.click(
      screen.getByRole('button', { name: /Enrich Missing Companies/i }),
    );
    await waitFor(() => expect(startRunBodies).toHaveLength(1));
    expect(startRunBodies[0].requested_limit).toBe(50);

    await user.click(acmeBtn);
    const dialog = await screen.findByRole('dialog');
    expect(
      within(dialog).getByText('Linked Source Records (3)'),
    ).toBeInTheDocument();
    expect(within(dialog).getByText('379 jobs')).toBeInTheDocument();
    expect(within(dialog).getByText('287 jobs')).toBeInTheDocument();
    expect(within(dialog).getByText('274 jobs')).toBeInTheDocument();
  });

  it('sends ONLY modified fields on classification PATCH, invalidates jobs & overview caches, and syncs cleared route search params on navigation', async () => {
    const user = userEvent.setup();
    const companies = makeGroupedSampleCompanies();
    const patchBodies: Array<Record<string, unknown>> = [];
    const invalidatedKeys: string[] = [];

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method ?? 'GET').toUpperCase();

      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({
          industries: [
            {
              code: 'technology_software',
              parent_code: null,
              level: 1,
              name_en: 'Technology & Software',
              name_zh_hk: '科技與軟件',
              children: [
                {
                  code: 'tech_enterprise_saas',
                  parent_code: 'technology_software',
                  level: 2,
                  name_en: 'Enterprise Software & SaaS',
                  name_zh_hk: '企業軟件與 SaaS',
                  children: [],
                },
              ],
            },
          ],
        });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse(null);
      }
      if (url.pathname === '/api/companies' && method === 'GET') {
        return jsonResponse({
          items: companies,
          total: companies.length,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }
      if (
        url.pathname ===
          '/api/companies/11111111-1111-4111-8111-111111111111/classification' &&
        method === 'PATCH'
      ) {
        const body = JSON.parse(String(init?.body ?? '{}')) as Record<
          string,
          unknown
        >;
        patchBodies.push(body);
        return jsonResponse({
          id: '11111111-1111-4111-8111-111111111111',
          canonical_employer_id: 'ce-acme-cloud',
          employer_kind: body.employer_kind ?? 'direct',
          primary_industry_code: 'tech_enterprise_saas',
          employer_kind_override_by_operator: true,
          industry_override_by_operator: false,
        });
      }
      return jsonResponse({}, { status: 404 });
    });

    const { queryClient, router } = renderCompaniesWorkspace({
      initialPath:
        '/companies?company_id=11111111-1111-4111-8111-111111111111&country=SG&employer_kind=direct&industry=tech_enterprise_saas',
      enrichmentPollIntervalMs: 60_000,
    });
    const invalidateSpy = vi
      .spyOn(queryClient, 'invalidateQueries')
      .mockImplementation(async (filters) => {
        if (filters?.queryKey) {
          invalidatedKeys.push(JSON.stringify(filters.queryKey));
        }
      });

    // Sheet opens automatically from ?company_id=... and changing ONLY employer_kind omits primary_industry_code
    const dialog = await screen.findByRole('dialog');
    expect(
      within(dialog).getByRole('heading', { name: 'Acme Cloud' }),
    ).toBeInTheDocument();
    await user.selectOptions(
      within(dialog).getByLabelText('Employer Kind'),
      'agency',
    );
    // An enrichment poll can refresh the company while the operator edits.
    act(() => {
      queryClient.setQueriesData<CompaniesListResponse>(
        { queryKey: ['companies', 'list'] },
        (old) => old && ({
          ...old,
          items: old.items.map((company) => ({
            ...company,
            ai_description: 'Updated while editing',
          })),
        }),
      );
    });
    await within(dialog).findByText('Updated while editing');
    expect(within(dialog).getByLabelText('Employer Kind')).toHaveValue('agency');
    await user.click(
      within(dialog).getByRole('button', { name: /Save Classification/i }),
    );

    await waitFor(() => expect(patchBodies).toHaveLength(1));
    expect(patchBodies[0]).toEqual({ employer_kind: 'agency' });
    expect(patchBodies[0]).not.toHaveProperty('primary_industry_code');

    expect(invalidatedKeys).toContain(JSON.stringify(['companies', 'list']));
    expect(invalidatedKeys).toContain(JSON.stringify(['jobs', 'search']));
    expect(invalidatedKeys).toContain(JSON.stringify(['jobs', 'detail']));
    expect(invalidatedKeys).toContain(JSON.stringify(['overview', 'facets']));

    // Navigating back to /companies (clearing all params) closes drawer and resets filters
    await act(async () => { await router.navigate({ to: '/companies', search: {} }); });
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });
    expect(screen.getByLabelText('Filter by country')).toHaveValue('all');
    expect(screen.getByLabelText('Filter by employer kind')).toHaveValue('all');
    expect(screen.getByLabelText('Filter by industry sector')).toHaveValue('');

    invalidateSpy.mockRestore();
  });

  it('validates company pagination metadata strictly while preserving original items and legacy/sparse shapes', () => {
    const firstItem = makeGroupedSampleCompanies()[0];
    const secondItem = makeGroupedSampleCompanies()[2];
    const items = [firstItem, secondItem];

    // Preserves exact object references, order, and optional legacy omitted fields
    const legacy = decodeCompaniesListResponse(
      { items, total: 2 },
      { page: 1, pageSize: 25 },
      'req-legacy',
    );
    expect(legacy.items).toBe(items);
    expect(legacy.items[0]).toBe(firstItem);
    expect(legacy.page).toBe(1);
    expect(legacy.page_size).toBe(25);
    expect(legacy.total_pages).toBe(1);

    // Separate count/row SQL compatibility + sparse/empty out-of-range page allowed
    const separateCount = decodeCompaniesListResponse(
      { items, total: 1, page: 1, page_size: 2, total_pages: 1 },
      { page: 1, pageSize: 2 },
    );
    expect(separateCount.total).toBe(1);

    const emptyOutOfRange = decodeCompaniesListResponse(
      { items: [], total: 10, page: 3, page_size: 25, total_pages: 1 },
      { page: 3, pageSize: 25 },
    );
    expect(emptyOutOfRange.total_pages).toBe(1);

    // Exact integer ceil at MAX_SAFE_INTEGER boundary without addition overflow
    const maxSafe = decodeCompaniesListResponse(
      {
        items: [firstItem],
        total: Number.MAX_SAFE_INTEGER,
        page: 1,
        page_size: 2,
        total_pages: 4503599627370496,
      },
      { page: 1, pageSize: 2 },
    );
    expect(maxSafe.total_pages).toBe(4503599627370496);

    // Contradictory payloads must be rejected
    const invalidCases: Array<[string, unknown]> = [
      ['non-object', null],
      ['missing items', { total: 0, page: 1, page_size: 25, total_pages: 0 }],
      ['positive total with zero pages', { items, total: 25, page: 1, page_size: 25, total_pages: 0 }],
      ['zero total with positive pages', { items: [], total: 0, page: 1, page_size: 25, total_pages: 1 }],
      ['wrong ceil(total/page_size)', { items, total: 26, page: 1, page_size: 25, total_pages: 1 }],
      ['items exceed page_size', { items, total: 2, page: 1, page_size: 1, total_pages: 2 }],
      ['zero page', { items, total: 2, page: 0, page_size: 25, total_pages: 1 }],
      ['null page', { items, total: 2, page: null, page_size: 25, total_pages: 1 }],
      ['zero page_size', { items, total: 2, page: 1, page_size: 0, total_pages: 1 }],
      ['negative total', { items: [], total: -1, page: 1, page_size: 25, total_pages: 0 }],
    ];
    for (const [label, payload] of invalidCases) {
      expect(
        () => decodeCompaniesListResponse(payload, { page: 1, pageSize: 25 }, 'req-bad'),
        label,
      ).toThrow(/Invalid companies list response/);
    }
  });

  it('rejects contradictory pagination metadata on initial and page-2 reads, preserves accepted cards, and recovers on retry/prev', async () => {
    const user = userEvent.setup();
    const companies = makeGroupedSampleCompanies();
    let page1Attempts = 0;
    let page2Attempts = 0;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({ detail: 'Not Found' }, { status: 404 });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse(null);
      }
      if (url.pathname === '/api/companies') {
        const requestedPage = Number(url.searchParams.get('page') ?? '1');
        if (requestedPage === 1) {
          page1Attempts += 1;
          if (page1Attempts === 1) {
            return jsonResponse(
              {
                items: [companies[0]],
                total: 26,
                page: 1,
                page_size: 25,
                total_pages: 0,
              },
              { headers: { 'X-Request-ID': 'req-bad-p1' } },
            );
          }
          return jsonResponse({
            items: [companies[0]],
            total: 26,
            page: 1,
            page_size: 25,
            total_pages: 2,
          });
        }

        page2Attempts += 1;
        if (page2Attempts === 1) {
          return jsonResponse(
            {
              items: [companies[2]],
              total: 50,
              page: 2,
              page_size: 25,
              total_pages: 1,
            },
            { headers: { 'X-Request-ID': 'req-bad-p2' } },
          );
        }
        return jsonResponse({
          items: [companies[2]],
          total: 26,
          page: 2,
          page_size: 25,
          total_pages: 2,
        });
      }
      return jsonResponse({}, { status: 404 });
    });

    renderCompaniesWorkspace();

    // Initial contradictory response shows error and withholds bad cards
    const initialAlert = await screen.findByRole('alert');
    expect(within(initialAlert).getByText('Unable to load companies')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Acme Cloud' })).not.toBeInTheDocument();

    // Retry loads valid page 1
    await user.click(within(initialAlert).getByRole('button', { name: 'Retry' }));
    expect(await screen.findByRole('button', { name: 'Acme Cloud' })).toBeInTheDocument();
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();

    // Page 2 returns contradictory metadata -> inline alert appears while retaining accepted page 1 card
    await user.click(screen.getByRole('button', { name: /Next/i }));
    const refreshAlert = await screen.findByRole('alert');
    expect(within(refreshAlert).getByText('Unable to refresh companies')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Acme Cloud' })).toBeInTheDocument();

    // Retry recovers valid page 2
    await user.click(within(refreshAlert).getByRole('button', { name: 'Retry' }));
    expect(await screen.findByRole('button', { name: 'Michael Page' })).toBeInTheDocument();
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('keeps pagination visible when an out-of-range page shrinks to 1 total page so Previous returns to page 1', async () => {
    const user = userEvent.setup();
    const companies = makeGroupedSampleCompanies();
    let page1Calls = 0;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({ detail: 'Not Found' }, { status: 404 });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse(null);
      }
      if (url.pathname === '/api/companies') {
        const requestedPage = Number(url.searchParams.get('page') ?? '1');
        if (requestedPage === 1) {
          page1Calls += 1;
          if (page1Calls === 1) {
            return jsonResponse({
              items: [companies[0]],
              total: 26,
              page: 1,
              page_size: 25,
              total_pages: 2,
            });
          }
          return jsonResponse({
            items: [companies[0]],
            total: 1,
            page: 1,
            page_size: 25,
            total_pages: 1,
          });
        }
        return jsonResponse({
          items: [],
          total: 1,
          page: 2,
          page_size: 25,
          total_pages: 1,
        });
      }
      return jsonResponse({}, { status: 404 });
    });

    renderCompaniesWorkspace();
    expect(await screen.findByRole('button', { name: 'Acme Cloud' })).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Next/i }));
    expect(await screen.findByText('No employers found')).toBeInTheDocument();
    const nav = screen.getByRole('navigation', { name: 'Companies pagination' });
    expect(within(nav).getByText('Page 2 of 1 (1 total)')).toBeInTheDocument();
    const prevBtn = within(nav).getByRole('button', { name: /Previous/i });
    expect(prevBtn).toBeEnabled();
    expect(within(nav).getByRole('button', { name: /Next/i })).toBeDisabled();

    await user.click(prevBtn);
    expect(await screen.findByRole('button', { name: 'Acme Cloud' })).toBeInTheDocument();
  });

  it('wraps EmployerDetailSheet header/error rows and diagnostic metadata for narrow mobile viewports and supports Retry', async () => {
    const user = userEvent.setup();
    let enrichAttempts = 0;
    const mutableAcme = { ...makeGroupedSampleCompanies()[0] };

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method ?? 'GET').toUpperCase();
      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({ detail: 'Not Found' }, { status: 404 });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse(null);
      }
      if (url.pathname === '/api/companies' && method === 'GET') {
        return jsonResponse({
          items: [mutableAcme],
          total: 1,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }
      if (
        url.pathname ===
          '/api/companies/11111111-1111-4111-8111-111111111111/enrich-description' &&
        method === 'POST'
      ) {
        enrichAttempts += 1;
        if (enrichAttempts === 1) {
          return jsonResponse(
            {
              detail:
                'Upstream LLM gateway timed out while generating company overview for Acme Cloud Limited.',
            },
            {
              status: 504,
              headers: {
                'X-Request-Id': 'req-enrich-mobile-wrap-0123456789abcdef',
              },
            },
          );
        }
        mutableAcme.ai_description = 'Recovered overview description.';
        return jsonResponse({
          company_id: mutableAcme.id,
          ai_description: mutableAcme.ai_description,
        });
      }
      if (
        url.pathname ===
          '/api/companies/11111111-1111-4111-8111-111111111111/classification' &&
        method === 'PATCH'
      ) {
        return jsonResponse(
          {
            detail:
              'Classification update conflicted with an ongoing operator override update.',
          },
          {
            status: 409,
            headers: {
              'X-Request-Id': 'req-save-mobile-wrap-fedcba9876543210',
            },
          },
        );
      }
      return jsonResponse({}, { status: 404 });
    });

    renderCompaniesWorkspace();
    await user.click(await screen.findByRole('button', { name: 'Acme Cloud' }));

    const dialog = await screen.findByRole('dialog');
    const overviewHeading = within(dialog).getByRole('heading', {
      name: 'Company Overview',
    });
    expect(overviewHeading.parentElement?.className).toContain('flex-wrap');

    const enrichBtn = within(dialog).getByRole('button', {
      name: /Regenerate Description/i,
    });
    expect(enrichBtn.className).toContain('shrink-0');
    await user.click(enrichBtn);

    const enrichAlert = await within(dialog).findByRole('alert');
    expect(enrichAlert).toHaveTextContent(/Upstream LLM gateway timed out/i);
    const enrichRetry = within(enrichAlert).getByRole('button', {
      name: 'Retry',
    });
    expect(enrichRetry.className).toContain('shrink-0');
    expect(enrichRetry.parentElement?.className).toContain('flex-wrap');
    expect(enrichRetry.previousElementSibling?.className).toContain('min-w-0');
    expect(enrichRetry.previousElementSibling?.className).toContain(
      'break-words',
    );
    await user.click(
      within(enrichAlert).getByRole('button', { name: /Technical Details/i }),
    );
    const enrichDiagDd = within(enrichAlert).getByText(
      'req-enrich-mobile-wrap-0123456789abcdef',
    );
    expect(enrichDiagDd.className).toContain('break-all');

    // Trigger saveError as well and verify identical wrapping & break-all
    await user.selectOptions(
      within(dialog).getByLabelText('Employer Kind'),
      'agency',
    );
    await user.click(
      within(dialog).getByRole('button', { name: /Save Classification/i }),
    );

    const alerts = await within(dialog).findAllByRole('alert');
    expect(alerts).toHaveLength(2);
    const saveAlert = alerts[1];
    const saveRetry = within(saveAlert).getByRole('button', { name: 'Retry' });
    expect(saveRetry.className).toContain('shrink-0');
    expect(saveRetry.parentElement?.className).toContain('flex-wrap');
    expect(saveRetry.previousElementSibling?.className).toContain('break-words');
    await user.click(
      within(saveAlert).getByRole('button', { name: /Technical Details/i }),
    );
    expect(
      within(saveAlert).getByText('req-save-mobile-wrap-fedcba9876543210')
        .className,
    ).toContain('break-all');

    const detailToggles = within(dialog).getAllByRole('button', {
      name: /Technical Details/i,
    });
    await user.click(detailToggles[detailToggles.length - 1]);
    const industryDd = within(dialog).getByText('tech_enterprise_saas');
    expect(industryDd.className).toContain('break-all');
    const updatedDd = within(dialog).getByText('2026-11-28T10:00:00Z');
    expect(updatedDd.className).toContain('break-all');

    // Verify Retry recovers the enrich error cleanly
    await user.click(enrichRetry);
    expect(
      await within(dialog).findByText('Recovered overview description.'),
    ).toBeInTheDocument();
  });

  it('surfaces deep-link ?company_id detail error with Retry/Diagnostic ID and blocks synchronous double-click on batch and card enrich', async () => {
    const user = userEvent.setup({ delay: null });
    const allCompanies = makeGroupedSampleCompanies();
    const companies = [allCompanies[0], allCompanies[2]];
    const missingId = '99999999-9999-4999-8999-999999999999';
    let detailAttempts = 0;
    let startRunCalls = 0;
    const singleEnrichCalls: string[] = [];

    let resolveBatchRun!: (res: Response) => void;
    const resolveCardEnrich = new Map<string, (res: Response) => void>();

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method ?? 'GET').toUpperCase();

      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({ detail: 'Not Found' }, { status: 404 });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse(null);
      }
      if (url.pathname === '/api/companies' && method === 'GET') {
        return jsonResponse({
          items: companies.map((item) => ({ ...item, ai_description: null })),
          total: 2,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }
      if (url.pathname === `/api/companies/${missingId}` && method === 'GET') {
        detailAttempts += 1;
        if (detailAttempts === 1) {
          return jsonResponse(
            { detail: 'Employer record temporarily unavailable' },
            { status: 503, headers: { 'X-Request-ID': 'req-comp-detail-503' } },
          );
        }
        return jsonResponse({
          ...companies[0],
          id: missingId,
          canonical_employer_id: 'ce-deep-link',
          canonical_employer_name: 'Deep Link BioLabs',
          name: 'Deep Link BioLabs',
          linked_companies: [],
        });
      }
      if (url.pathname === '/api/companies/enrichment-runs' && method === 'POST') {
        startRunCalls += 1;
        return new Promise<Response>((resolve) => {
          resolveBatchRun = resolve;
        });
      }
      const match = url.pathname.match(/^\/api\/companies\/([^/]+)\/enrich-description$/);
      if (match && method === 'POST') {
        const id = match[1];
        singleEnrichCalls.push(id);
        return new Promise<Response>((resolve) => {
          resolveCardEnrich.set(id, resolve);
        });
      }
      return jsonResponse({}, { status: 404 });
    });

    renderCompaniesWorkspace({
      initialPath: `/companies?company_id=${missingId}`,
    });

    // Deep-link load error displays inline alert with Diagnostic ID and recovers on Retry
    const detailAlert = await screen.findByRole('alert');
    expect(within(detailAlert).getByText('Unable to load selected employer')).toBeInTheDocument();
    await user.click(
      within(detailAlert).getByRole('button', { name: /Technical Details/i }),
    );
    expect(within(detailAlert).getByText('req-comp-detail-503')).toBeInTheDocument();

    await user.click(within(detailAlert).getByRole('button', { name: 'Retry' }));
    const dialog = await screen.findByRole('dialog');
    expect(
      within(dialog).getByRole('heading', { name: 'Deep Link BioLabs' }),
    ).toBeInTheDocument();

    await user.keyboard('{Escape}');
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
    );

    // Synchronous double-click on Enrich Missing Companies fires only 1 POST
    const batchBtn = screen.getByRole('button', {
      name: /Enrich Missing Companies/i,
    });
    batchBtn.click();
    batchBtn.click();
    await waitFor(() => expect(startRunCalls).toBe(1));
    resolveBatchRun(jsonResponse({ status: 'empty', run: null }));

    // Synchronous double-click on single card fires once while a second card can enrich concurrently
    const enrichButtons = await screen.findAllByRole('button', {
      name: /Enrich Description/i,
    });
    enrichButtons[0].click();
    enrichButtons[0].click();
    enrichButtons[1].click();
    await waitFor(() => expect(singleEnrichCalls).toHaveLength(2));

    for (const [id, resolve] of resolveCardEnrich.entries()) {
      resolve(
        jsonResponse({
          company_id: id,
          ai_description: 'Generated profile.',
          ai_description_updated_at: '2026-12-18T00:00:00Z',
        }),
      );
    }
  });

  it('retries the exact failing enrichment mutation even after a prior failed run and shows Retrying state', async () => {
    const user = userEvent.setup();
    let startCalls = 0;
    let retryFailedCalls = 0;
    let resolveRetryStart!: (response: Response) => void;

    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(
        typeof input === 'string' ? input : input instanceof URL ? input.href : input.url,
        'http://localhost',
      );
      const method = (init?.method ?? 'GET').toUpperCase();

      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({ industries: [] });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse({
          run: {
            id: 'run-failed-prev',
            status: 'failed',
            total_items: 5,
            completed_items: 2,
            failed_items: 3,
            skipped_items: 0,
            error_message: 'Previous run failed',
          },
        });
      }
      if (url.pathname === '/api/companies') {
        return jsonResponse({
          items: [
            {
              id: 'comp-retry-1',
              name: 'Retry Test Corp',
              employer_kind: 'direct',
              grouped_sources: ['jobsdb'],
              countries: ['HK'],
              job_count: 1,
            },
          ],
          total: 1,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }
      if (url.pathname === '/api/companies/enrichment-runs' && method === 'POST') {
        startCalls += 1;
        if (startCalls === 1) {
          return jsonResponse(
            { detail: { message: 'Upstream queue unavailable' } },
            { status: 503, headers: { 'X-Request-ID': 'req-start-503' } },
          );
        }
        return new Promise<Response>((resolve) => {
          resolveRetryStart = resolve;
        });
      }
      if (
        url.pathname === '/api/companies/enrichment-runs/run-failed-prev/retry-failed' &&
        method === 'POST'
      ) {
        retryFailedCalls += 1;
        return jsonResponse({
          id: 'run-retried-prev',
          status: 'running',
          total_companies: 3,
          completed_companies: 0,
          failed_companies: 0,
          skipped_companies: 0,
        });
      }
      return jsonResponse({}, { status: 404 });
    });

    renderCompaniesWorkspace();

    const startBtn = await screen.findByRole('button', {
      name: /Enrich Missing Companies/i,
    });
    await user.click(startBtn);

    const startErrorAlert = (await screen.findAllByRole('alert')).find((el) =>
      el.textContent?.includes('Upstream queue unavailable'),
    );
    expect(startErrorAlert).toBeDefined();

    const retryBtn = within(startErrorAlert!).getByRole('button', {
      name: 'Retry',
    });
    await user.click(retryBtn);

    await waitFor(() => expect(startCalls).toBe(2));
    expect(retryFailedCalls).toBe(0);
    expect(startBtn).toBeDisabled();

    await act(async () => {
      resolveRetryStart(
        jsonResponse({
          id: null,
          status: 'empty',
          total_items: 0,
          completed_items: 0,
          failed_items: 0,
          skipped_items: 0,
        }),
      );
    });

    await waitFor(() => {
      expect(
        screen.queryByText('Upstream queue unavailable'),
      ).not.toBeInTheDocument();
    });
    expect(
      await screen.findByText('All companies already have descriptions.'),
    ).toBeInTheDocument();
    expect(startBtn).toBeEnabled();
  });

  it('distinguishes unfiltered vs filtered empty states, submits search on Enter, recovers via Clear filters, and supports keyboard status tabs', async () => {
    const user = userEvent.setup({ delay: null });
    let returnUnfilteredCompanies = false;

    vi.stubGlobal('fetch', async (input: RequestInfo | URL) => {
      const url = new URL(
        typeof input === 'string' ? input : input instanceof URL ? input.href : input.url,
        'http://localhost',
      );
      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({ industries: [] });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse(null);
      }
      if (url.pathname === '/api/companies') {
        const q = (url.searchParams.get('q') ?? '').trim().toLowerCase();
        const status = url.searchParams.get('status') ?? 'all';
        if (!returnUnfilteredCompanies || q.includes('nomatch') || status === 'pending') {
          return jsonResponse({
            items: [],
            total: 0,
            page: 1,
            page_size: 25,
            total_pages: 0,
          });
        }
        return jsonResponse({
          items: [
            {
              id: 'comp-empty-1',
              name: 'Harbour Cloud Ltd',
              canonical_employer_id: 'ce-harbour',
              canonical_employer_name: 'Harbour Cloud Ltd',
              employer_kind: 'direct',
              grouped_sources: ['jobsdb'],
              countries: ['HK'],
              job_count: 4,
              ai_description: 'Cloud engineering employer in Hong Kong.',
            },
          ],
          total: 1,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }
      return jsonResponse({}, { status: 404 });
    });

    // 1. Unfiltered zero-company state omits Clear filters button
    const firstRender = renderCompaniesWorkspace();
    expect(await screen.findByText('No employers found')).toBeInTheDocument();
    expect(
      screen.getByText('Employers will appear here once jobs are ingested.'),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole('button', { name: 'Clear filters' }),
    ).not.toBeInTheDocument();
    firstRender.unmount();

    // 2. Populated state -> Enter search empty state -> Clear filters recovery + Tab ArrowRight navigation
    returnUnfilteredCompanies = true;
    renderCompaniesWorkspace();

    expect(
      await screen.findByRole('button', { name: 'Harbour Cloud Ltd' }),
    ).toBeInTheDocument();

    const searchInput = screen.getByLabelText('Search employers');
    await user.type(searchInput, 'nomatch{Enter}');

    expect(await screen.findByText('No employers found')).toBeInTheDocument();
    expect(
      screen.getByText('Try broadening your search or clearing active filters.'),
    ).toBeInTheDocument();

    const clearFiltersButtons = screen.getAllByRole('button', {
      name: 'Clear filters',
    });
    expect(clearFiltersButtons).toHaveLength(2);
    await user.click(clearFiltersButtons[1]);
    expect(
      await screen.findByRole('button', { name: 'Harbour Cloud Ltd' }),
    ).toBeInTheDocument();
    expect(searchInput).toHaveValue('');

    // Keyboard ArrowRight across status tabs (All -> Enriched -> Needs Description)
    const statusTabList = screen.getByRole('tablist', {
      name: 'Description status',
    });
    const allTab = within(statusTabList).getByRole('tab', { name: 'All' });
    allTab.focus();
    await user.keyboard('{ArrowRight}');
    const enrichedTab = within(statusTabList).getByRole('tab', {
      name: 'Enriched',
    });
    expect(enrichedTab).toHaveAttribute('aria-selected', 'true');
    await user.keyboard('{ArrowRight}');
    const pendingTab = within(statusTabList).getByRole('tab', {
      name: 'Needs Description',
    });
    expect(pendingTab).toHaveAttribute('aria-selected', 'true');
    expect(await screen.findByText('No employers found')).toBeInTheDocument();
  });
});
