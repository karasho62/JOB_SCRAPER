import { act, render, screen, waitFor, within } from '@testing-library/react';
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
import { OverviewWorkspace } from './OverviewWorkspace';
import { formatCompactAxisLabel, resolveOverviewChartLayout } from './types';

class MockResizeObserver {
  observe() {}
  unobserve() {}
  disconnect() {}
}

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function createTestQueryClient() {
  return new QueryClient({
    defaultOptions: {
      queries: { retry: false, gcTime: 0 },
    },
  });
}

function mockOverviewEndpoints(overrides?: {
  failedJobs?: number;
  manualCrawlTotal?: number;
  pendingLeadsTotal?: number;
}) {
  const failedJobs = overrides?.failedJobs ?? 0;
  const manualCrawlTotal = overrides?.manualCrawlTotal ?? 0;
  const pendingLeadsTotal = overrides?.pendingLeadsTotal ?? 0;

  return vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
    const url = new URL(
      typeof input === 'string' ? input : input.toString(),
      'http://localhost',
    );

    if (url.pathname === '/api/stats/overview') {
      return jsonResponse({
        total_jobs: 1420,
        enriched_jobs: 1180,
        eligible_enriched_jobs: 1150,
        ai_eligible_jobs: 1300,
        ineligible_jobs: 120,
        pending_enrichment: 150,
      });
    }

    if (url.pathname === '/api/ai/overview') {
      return jsonResponse({
        total_jobs: 1420,
        enriched_jobs: 1180,
        pending_jobs: 150,
        running_runs: 0,
        active_runs: 0,
        failed_jobs: failedJobs,
        failed_items: failedJobs,
      });
    }

    if (url.pathname === '/api/stats/skills') {
      return jsonResponse({
        processed_total: 1180,
        matched_job_total: 1038,
        match_coverage: 88,
        skills: [
          {
            code: 'python',
            name: 'Python',
            category: 'Programming',
            count: 420,
            prevalence: 36,
            dashboard_bucket: 'Programming',
          },
          {
            code: 'typescript',
            name: 'TypeScript',
            category: 'Programming',
            count: 310,
            prevalence: 26,
            dashboard_bucket: 'Programming',
          },
        ],
      });
    }

    if (url.pathname === '/api/jobs/search/facets') {
      return jsonResponse({
        sources: [
          { id: 'jobsdb', label: 'JobsDB', count: 650, is_selectable: true, order: 0 },
          { id: 'jobstreet_sg', label: 'JobStreet SG', count: 380, is_selectable: true, order: 1 },
          { id: 'ctgoodjobs', label: 'CTgoodjobs', count: 190, is_selectable: true, order: 2 },
          { id: 'offertoday', label: 'OfferToday', count: 90, is_selectable: true, order: 3 },
          { id: 'linkedin', label: 'LinkedIn', count: 80, is_selectable: true, order: 4 },
          { id: 'social_post', label: 'Social Posts', count: 30, is_selectable: true, order: 5 },
        ],
        countries: [
          { id: 'HK', label: 'Hong Kong', count: 960, is_selectable: true, order: 0 },
          { id: 'SG', label: 'Singapore', count: 460, is_selectable: true, order: 1 },
        ],
      });
    }

    if (url.pathname === '/api/crawl-jobs/tasks') {
      return jsonResponse({
        items:
          manualCrawlTotal > 0
            ? [{ id: 'crawl-1', source_site: 'jobsdb', status: 'manual_action_required' }]
            : [],
        total: manualCrawlTotal,
      });
    }

    if (url.pathname === '/api/leads') {
      return jsonResponse({
        items: [],
        total: pendingLeadsTotal,
        page: 1,
        page_size: 5,
        counts_by_status: {
          pending_review: pendingLeadsTotal,
          promoted: 0,
          dismissed: 0,
        },
        auto_promote_high_confidence_leads: false,
      });
    }

    return jsonResponse({});
  });
}

describe('OverviewWorkspace', () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    vi.stubGlobal('ResizeObserver', MockResizeObserver);
    vi.spyOn(window, 'scrollTo').mockImplementation(() => {});
  });

  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it('renders plain KPI cards and hides alert strip & legacy status banners when all clear', async () => {
    mockOverviewEndpoints({
      failedJobs: 0,
      manualCrawlTotal: 0,
      pendingLeadsTotal: 0,
    });

    render(
      <QueryClientProvider client={createTestQueryClient()}>
        <OverviewWorkspace />
      </QueryClientProvider>,
    );

    expect(await screen.findByText('1,420')).toBeInTheDocument();
    expect(screen.getByText('Published Jobs')).toBeInTheDocument();
    expect(screen.queryByText('Active Jobs')).not.toBeInTheDocument();
    expect(screen.getByText('1,180')).toBeInTheDocument();
    expect(screen.getByText('150')).toBeInTheDocument();
    expect(screen.getByText('88%')).toBeInTheDocument();

    // Quiet Health: zero alert strip and zero legacy status copy
    expect(
      screen.queryByRole('region', { name: /Actionable Alerts/i }),
    ).not.toBeInTheDocument();
    expect(
      screen.queryByText(/Operational overview: Current/i),
    ).not.toBeInTheDocument();
    expect(
      screen.queryByText(/Dashboard data status/i),
    ).not.toBeInTheDocument();
  });

  it('renders exception-first alert strip with direct navigation and interactive chart drill-downs', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();

    mockOverviewEndpoints({
      failedJobs: 3,
      manualCrawlTotal: 2,
      pendingLeadsTotal: 4,
    });

    render(
      <QueryClientProvider client={createTestQueryClient()}>
        <OverviewWorkspace onNavigate={onNavigate} />
      </QueryClientProvider>,
    );

    // Alert strip appears with all 3 actionable items
    const alertRegion = await screen.findByRole('region', {
      name: /Actionable Alerts/i,
    });
    expect(alertRegion).toBeInTheDocument();

    await user.click(
      screen.getByRole('button', { name: /3 failed AI enrichment jobs/i }),
    );
    expect(onNavigate).toHaveBeenCalledWith('/ai-leads', { tab: 'jobs' });

    await user.click(
      screen.getByRole('button', { name: /2 crawl runs need manual action/i }),
    );
    expect(onNavigate).toHaveBeenCalledWith('/collection', { tab: 'runs' });

    await user.click(
      screen.getByRole('button', { name: /4 hiring leads pending review/i }),
    );
    expect(onNavigate).toHaveBeenCalledWith('/ai-leads', { tab: 'leads' });

    // Interactive chart drill-downs -> /jobs with filters
    await user.click(screen.getByRole('button', { name: /Python/i }));
    expect(onNavigate).toHaveBeenCalledWith('/jobs', { skill_ids: 'python' });

    await user.click(screen.getByRole('button', { name: /JobStreet SG/i }));
    expect(onNavigate).toHaveBeenCalledWith('/jobs', {
      source_site: 'jobstreet_sg',
    });

    await user.click(screen.getByRole('button', { name: /Singapore \(SG\)/i }));
    expect(onNavigate).toHaveBeenCalledWith('/jobs', { country: 'SG' });
  });

  it('navigates via TanStack Router when onNavigate prop is omitted', async () => {
    const user = userEvent.setup();
    mockOverviewEndpoints();

    function JobsProbe() {
      const search = useSearch({ strict: false }) as Record<string, unknown>;
      return <div data-testid="jobs-probe">{JSON.stringify(search)}</div>;
    }

    const rootRoute = createRootRoute({ component: () => <Outlet /> });
    const overviewRoute = createRoute({
      getParentRoute: () => rootRoute,
      path: '/overview',
      component: () => <OverviewWorkspace />,
    });
    const jobsRoute = createRoute({
      getParentRoute: () => rootRoute,
      path: '/jobs',
      component: JobsProbe,
    });
    const router = createRouter({
      routeTree: rootRoute.addChildren([overviewRoute, jobsRoute]),
      history: createMemoryHistory({ initialEntries: ['/overview'] }),
    });

    render(
      <QueryClientProvider client={createTestQueryClient()}>
        <RouterProvider router={router} />
      </QueryClientProvider>,
    );

    const hkButton = await screen.findByRole('button', {
      name: /Hong Kong \(HK\)/i,
    });
    await user.click(hkButton);

    await waitFor(() =>
      expect(screen.getByTestId('jobs-probe')).toHaveTextContent('"country":"HK"'),
    );
  });

  it('requests /api/leads without unused limit param and surfaces alert query failures instead of silently showing 0 alerts', async () => {
    const requestedUrls: string[] = [];

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const rawUrl = typeof input === 'string' ? input : input.toString();
      requestedUrls.push(rawUrl);
      const url = new URL(rawUrl, 'http://localhost');

      if (url.pathname === '/api/stats/overview') {
        return jsonResponse({
          total_jobs: 100,
          enriched_jobs: 80,
          pending_enrichment: 20,
        });
      }
      if (url.pathname === '/api/ai/overview') {
        return jsonResponse({ failed_jobs: 0, pending_jobs: 20 });
      }
      if (url.pathname === '/api/stats/skills') {
        return jsonResponse({
          processed_total: 80,
          matched_job_total: 70,
          match_coverage: 88,
          skills: [],
        });
      }
      if (url.pathname === '/api/jobs/search/facets') {
        return jsonResponse({ sources: [], countries: [] });
      }
      if (url.pathname === '/api/crawl-jobs/tasks') {
        return jsonResponse({ items: [], total: 0 });
      }
      if (url.pathname === '/api/leads') {
        return jsonResponse(
          { detail: 'Lead inbox database unavailable' },
          503,
        );
      }
      return jsonResponse({});
    });

    render(
      <QueryClientProvider client={createTestQueryClient()}>
        <OverviewWorkspace />
      </QueryClientProvider>,
    );

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent(/Lead inbox database unavailable/i);
    expect(
      requestedUrls.some(
        (entry) =>
          entry.includes('/api/leads?status=pending_review&page_size=5') &&
          !entry.includes('limit='),
      ),
    ).toBe(true);
  });

  it('uses singular grammar when exactly 1 crawl run needs manual action', async () => {
    mockOverviewEndpoints({
      failedJobs: 1,
      manualCrawlTotal: 1,
      pendingLeadsTotal: 1,
    });

    render(
      <QueryClientProvider client={createTestQueryClient()}>
        <OverviewWorkspace />
      </QueryClientProvider>,
    );

    expect(
      await screen.findByRole('button', {
        name: /1 crawl run needs manual action/i,
      }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: /1 failed AI enrichment job$/i }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: /1 hiring lead pending review/i }),
    ).toBeInTheDocument();
  });

  it('uses compact chart axis widths/truncation and mobile-safe KPI card overflow classes on narrow viewports', async () => {
    expect(resolveOverviewChartLayout(false)).toMatchObject({
      skillsAxisWidth: 145,
      sourcesAxisWidth: 165,
      axisFontSize: 12,
    });
    expect(resolveOverviewChartLayout(true)).toMatchObject({
      skillsAxisWidth: 104,
      sourcesAxisWidth: 112,
      skillsMaxTickChars: 14,
      sourcesMaxTickChars: 15,
      axisFontSize: 11,
    });
    expect(formatCompactAxisLabel('TypeScript', 14)).toBe('TypeScript');
    expect(formatCompactAxisLabel('HKSAR Civil Service (CSB)', 15)).toBe(
      'HKSAR Civil Se…',
    );

    vi.spyOn(window, 'matchMedia').mockImplementation((query: string) => ({
      matches: query === '(width < 40rem)',
      media: query,
      onchange: null,
      addListener: vi.fn(),
      removeListener: vi.fn(),
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
      dispatchEvent: vi.fn(),
    }));

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/stats/overview') {
        return jsonResponse({
          total_jobs: 1234567,
          enriched_jobs: 987654,
          pending_enrichment: 246913,
        });
      }
      if (url.pathname === '/api/ai/overview') {
        return jsonResponse({ failed_jobs: 0, pending_jobs: 246913 });
      }
      if (url.pathname === '/api/stats/skills') {
        return jsonResponse({
          processed_total: 987654,
          matched_job_total: 900000,
          match_coverage: 91,
          skills: [
            {
              code: 'kubernetes_orchestration',
              name: 'Kubernetes Container Orchestration',
              category: 'Cloud',
              count: 12000,
              prevalence: 12,
            },
          ],
        });
      }
      if (url.pathname === '/api/jobs/search/facets') {
        return jsonResponse({
          sources: [
            {
              id: 'gov_csb',
              label: 'HKSAR Civil Service (CSB)',
              count: 1200,
              is_selectable: true,
              order: 0,
            },
          ],
          countries: [{ id: 'HK', label: 'Hong Kong', count: 1234567 }],
        });
      }
      if (url.pathname === '/api/crawl-jobs/tasks') {
        return jsonResponse({ items: [], total: 0 });
      }
      if (url.pathname === '/api/leads') {
        return jsonResponse({
          items: [],
          total: 0,
          page: 1,
          page_size: 5,
          counts_by_status: { pending_review: 0 },
        });
      }
      return jsonResponse({});
    });

    render(
      <QueryClientProvider client={createTestQueryClient()}>
        <OverviewWorkspace />
      </QueryClientProvider>,
    );

    const kpiValue = await screen.findByText('1,234,567');
    expect(kpiValue.className).toContain('truncate');
    expect(kpiValue.className).toContain('text-2xl');
    expect(kpiValue.parentElement?.className).toContain('min-w-0');

    const topSkillsHeading = screen.getByRole('heading', { name: 'Top Skills' });
    const topSkillsArticle = topSkillsHeading.closest('article');
    expect(topSkillsArticle?.className).toContain('min-w-0');
  });

  it('retries only errored Overview queries with Retrying state and recovers cleanly', async () => {
    const user = userEvent.setup();
    let statsCalls = 0;
    let skillsCalls = 0;
    let resolveStatsRetry!: (response: Response) => void;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const rawUrl = typeof input === 'string' ? input : input.toString();
      const url = new URL(rawUrl, 'http://localhost');

      if (url.pathname === '/api/stats/overview') {
        statsCalls += 1;
        if (statsCalls === 1) {
          return jsonResponse(
            { detail: 'Overview stats store unavailable' },
            503,
          );
        }
        return new Promise<Response>((resolve) => {
          resolveStatsRetry = resolve;
        });
      }
      if (url.pathname === '/api/ai/overview') {
        return jsonResponse({ failed_jobs: 0, pending_jobs: 12 });
      }
      if (url.pathname === '/api/stats/skills') {
        skillsCalls += 1;
        return jsonResponse({
          processed_total: 100,
          matched_job_total: 88,
          match_coverage: 88,
          skills: [],
        });
      }
      if (url.pathname === '/api/jobs/search/facets') {
        return jsonResponse({ sources: [], countries: [] });
      }
      if (url.pathname === '/api/crawl-jobs/tasks') {
        return jsonResponse({ items: [], total: 0 });
      }
      if (url.pathname === '/api/leads') {
        return jsonResponse({
          items: [],
          total: 0,
          page: 1,
          page_size: 5,
          counts_by_status: { pending_review: 0 },
        });
      }
      return jsonResponse({});
    });

    render(
      <QueryClientProvider client={createTestQueryClient()}>
        <OverviewWorkspace />
      </QueryClientProvider>,
    );

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent(/Overview stats store unavailable/i);
    expect(skillsCalls).toBe(1);

    const retryBtn = within(alert).getByRole('button', { name: 'Retry' });
    await user.click(retryBtn);

    await waitFor(() => expect(statsCalls).toBe(2));
    expect(skillsCalls).toBe(1);
    await waitFor(() => {
      expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    });

    await act(async () => {
      resolveStatsRetry(
        jsonResponse({
          total_jobs: 2450,
          enriched_jobs: 2100,
          pending_enrichment: 350,
        }),
      );
    });

    await waitFor(() => {
      expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    });
    expect(await screen.findByText('2,450')).toBeInTheDocument();
  });
});
