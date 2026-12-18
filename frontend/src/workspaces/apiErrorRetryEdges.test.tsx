import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import {
  Outlet,
  RouterProvider,
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
} from '@tanstack/react-router';
import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import type { CompaniesRouteSearch, JobsRouteSearch } from '@/router';
import { AiLeadsWorkspace } from './aiLeads/AiLeadsWorkspace';
import { CompaniesWorkspace } from './companies/CompaniesWorkspace';
import JobsWorkspace from './jobs/JobsWorkspace';
import { ManualJobExitContext } from './jobs/manualJobExitGuard';
import { SettingsWorkspace } from './settings/SettingsWorkspace';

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

function htmlErrorResponse(status: number, requestId: string): Response {
  return new Response(`<html><body><h1>${status} Gateway Failure</h1></body></html>`, {
    status,
    statusText: 'Bad Gateway',
    headers: {
      'Content-Type': 'text/html',
      'X-Request-ID': requestId,
    },
  });
}

function makeTestClient() {
  return new QueryClient({
    defaultOptions: {
      queries: { retry: false, gcTime: 0 },
      mutations: { retry: false },
    },
  });
}

function renderRoutedWorkspace(initialPath: '/companies' | '/jobs') {
  const client = makeTestClient();
  const noopExitGuard = () => () => {};
  const rootRoute = createRootRoute({ component: () => <Outlet /> });
  const companiesRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/companies',
    validateSearch: (raw: Record<string, unknown>): CompaniesRouteSearch =>
      raw as CompaniesRouteSearch,
    component: () => <CompaniesWorkspace />,
  });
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
  const router = createRouter({
    routeTree: rootRoute.addChildren([companiesRoute, jobsRoute]),
    history: createMemoryHistory({ initialEntries: [initialPath] }),
  });

  return render(
    <QueryClientProvider client={client}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
}

describe('Non-JSON API error banners, aborted request suppression, and mutation retry recovery (Wave 21B)', () => {
  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it('handles non-JSON 502 HTML gateway errors and recovers cleanly on Retry & mutation re-attempt in SettingsWorkspace Lead Policy', async () => {
    const user = userEvent.setup({ delay: null });
    let failGetOnce = true;
    let failPutOnce = true;
    let autoPromote = false;

    vi.spyOn(console, 'error').mockImplementation(() => {});
    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = new URL(
          typeof input === 'string' ? input : input.toString(),
          'http://localhost',
        );
        const method = (init?.method ?? 'GET').toUpperCase();
        if (url.pathname === '/api/settings/ai' && method === 'GET') {
          if (failGetOnce) {
            failGetOnce = false;
            return htmlErrorResponse(502, 'req-settings-502');
          }
          return jsonResponse({
            persisted_config: {
              llm_provider: 'anthropic',
              auto_promote_high_confidence_leads: autoPromote,
            },
            effective_config: {
              llm_provider: 'anthropic',
              auto_promote_high_confidence_leads: autoPromote,
            },
            runtime_status: { is_ready: true, requires_test: false },
          });
        }
        if (url.pathname === '/api/settings/ai' && method === 'PUT') {
          if (failPutOnce) {
            failPutOnce = false;
            return htmlErrorResponse(502, 'req-settings-put-502');
          }
          autoPromote = true;
          return jsonResponse({
            persisted_config: {
              llm_provider: 'anthropic',
              auto_promote_high_confidence_leads: true,
            },
            effective_config: {
              llm_provider: 'anthropic',
              auto_promote_high_confidence_leads: true,
            },
            runtime_status: { is_ready: true, requires_test: false },
          });
        }
        return jsonResponse({});
      }),
    );

    const client = makeTestClient();
    render(
      <QueryClientProvider client={client}>
        <SettingsWorkspace initialSection="leads" />
      </QueryClientProvider>,
    );

    const loadAlert = await screen.findByRole('alert');
    expect(loadAlert.textContent).toMatch(/502|Bad Gateway|HTTP/i);
    expect(loadAlert.textContent).not.toContain('<h1>');

    await user.click(within(loadAlert).getByRole('button', { name: 'Retry' }));
    const toggle = await screen.findByRole('switch', {
      name: 'Auto-Promote High-Confidence Leads',
    });

    // First toggle fails with 502 HTML -> shows safe alert without raw markup
    await user.click(toggle);
    const putAlert = await screen.findByRole('alert');
    expect(putAlert.textContent).toMatch(/502|Bad Gateway|HTTP/i);
    expect(putAlert.textContent).not.toContain('<html>');

    // Retrying toggle clears stale updateMutation.error and shows polite status notice
    await user.click(toggle);
    expect(
      await screen.findByText(/Auto-promote enabled for high-confidence/i),
    ).toBeInTheDocument();
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('surfaces Diagnostic ID on non-JSON 502 batch enrichment failure, clears stale error on Retry, and suppresses unmount aborts in CompaniesWorkspace', async () => {
    const user = userEvent.setup({ delay: null });
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    let failEnrichOnce = true;
    let firstCompaniesAbortSignal: AbortSignal | undefined;

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = new URL(
          typeof input === 'string' ? input : input.toString(),
          'http://localhost',
        );
        const method = (init?.method ?? 'GET').toUpperCase();
        if (url.pathname === '/api/companies/industries') {
          return jsonResponse({ industries: [] });
        }
        if (url.pathname === '/api/companies/enrichment-runs/current') {
          return jsonResponse(null);
        }
        if (
          url.pathname === '/api/companies/enrichment-runs' &&
          method === 'POST'
        ) {
          if (failEnrichOnce) {
            failEnrichOnce = false;
            return htmlErrorResponse(502, 'req-comp-502');
          }
          return jsonResponse({
            status: 'empty',
            selected_count: 0,
          });
        }
        if (url.pathname === '/api/companies') {
          firstCompaniesAbortSignal ??= init?.signal ?? undefined;
          return jsonResponse({
            items: [],
            total: 0,
            page: 1,
            page_size: 25,
            total_pages: 0,
          });
        }
        return jsonResponse({});
      }),
    );

    const view = renderRoutedWorkspace('/companies');
    const enrichBtn = await screen.findByRole('button', {
      name: /Enrich Missing Companies/i,
    });
    await user.click(enrichBtn);

    const alert = await screen.findByRole('alert');
    expect(alert.textContent).toMatch(/502|Bad Gateway|HTTP/i);
    expect(alert.textContent).not.toContain('<h1>');
    await user.click(
      within(alert).getByRole('button', { name: /Technical Details/i }),
    );
    expect(within(alert).getByText('req-comp-502')).toBeInTheDocument();

    await user.click(within(alert).getByRole('button', { name: 'Retry' }));
    await waitFor(() =>
      expect(screen.queryByRole('alert')).not.toBeInTheDocument(),
    );
    expect(
      await screen.findByText('All companies already have descriptions.'),
    ).toBeInTheDocument();

    // Unmounting while a subsequent abortable query runs suppresses console.error
    errorSpy.mockClear();
    view.unmount();
    expect(firstCompaniesAbortSignal).toBeDefined();
    expect(errorSpy).not.toHaveBeenCalled();
  });

  it('clears sibling launch/retry mutation errors cleanly in AiLeadsWorkspace EmployerEnrichmentTab', async () => {
    const user = userEvent.setup({ delay: null });
    let failLaunch = true;

    vi.spyOn(console, 'error').mockImplementation(() => {});
    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = new URL(
          typeof input === 'string' ? input : input.toString(),
          'http://localhost',
        );
        const method = (init?.method ?? 'GET').toUpperCase();
        if (url.pathname === '/api/capabilities') {
          return jsonResponse({ ai: { companies: { web_search: { available: false } } } });
        }
        if (url.pathname === '/api/companies/enrichment-runs/current') {
          return jsonResponse({
            id: 'comp-run-9',
            status: 'completed_with_failures',
            execution_mode: 'interactive',
            mode: 'enrich_missing',
            total_items: 2,
            completed_items: 1,
            failed_items: 1,
            skipped_items: 0,
            created_at: '2026-12-10T00:00:00Z',
          });
        }
        if (
          url.pathname === '/api/companies/enrichment-runs' &&
          method === 'POST'
        ) {
          if (failLaunch) {
            failLaunch = false;
            return new Response('Upstream gateway timeout', {
              status: 504,
              statusText: 'Gateway Timeout',
              headers: { 'Content-Type': 'text/plain' },
            });
          }
          return jsonResponse({ status: 'empty' });
        }
        if (
          url.pathname === '/api/companies/enrichment-runs/comp-run-9/retry-failed' &&
          method === 'POST'
        ) {
          return jsonResponse({
            id: 'comp-run-10',
            status: 'queued',
            execution_mode: 'interactive',
            mode: 'retry_failed',
            total_items: 1,
            completed_items: 0,
            failed_items: 0,
            skipped_items: 0,
            created_at: '2026-12-10T00:02:00Z',
          });
        }
        return jsonResponse({});
      }),
    );

    const client = makeTestClient();
    render(
      <QueryClientProvider client={client}>
        <AiLeadsWorkspace initialTab="employers" />
      </QueryClientProvider>,
    );

    const startBtn = await screen.findByRole('button', {
      name: /Launch Employer Enrichment/i,
    });
    await user.click(startBtn);

    expect(
      await screen.findByText(/Upstream gateway timeout|504/i),
    ).toBeInTheDocument();

    // Clicking Retry Failed resets stale launchMutation.error immediately
    await user.click(screen.getByRole('button', { name: /Retry Failed/i }));
    await waitFor(() =>
      expect(
        screen.queryByText(/Upstream gateway timeout|504/i),
      ).not.toBeInTheDocument(),
    );
  });

  it('surfaces Diagnostic ID on non-JSON 502 Jobs CSV export, recovers on Retry, and suppresses aborted search noise on unmount', async () => {
    const user = userEvent.setup({ delay: null });
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const originalCreate = Object.getOwnPropertyDescriptor(URL, 'createObjectURL');
    const originalRevoke = Object.getOwnPropertyDescriptor(URL, 'revokeObjectURL');
    Object.defineProperty(URL, 'createObjectURL', {
      configurable: true,
      writable: true,
      value: vi.fn(() => 'blob:jobs-retry'),
    });
    Object.defineProperty(URL, 'revokeObjectURL', {
      configurable: true,
      writable: true,
      value: vi.fn(),
    });
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {});

    let failExportOnce = true;
    let firstSearchDeferred!: (res: Response) => void;
    let searchCount = 0;

    try {
      vi.stubGlobal(
        'fetch',
        vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
          const url = new URL(
            typeof input === 'string' ? input : input.toString(),
            'http://localhost',
          );
          if (url.pathname === '/api/jobs/filters') {
            return jsonResponse({
              locations: [],
              regions: ['HK'],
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
          if (url.pathname === '/api/jobs/search/export') {
            if (failExportOnce) {
              failExportOnce = false;
              return htmlErrorResponse(502, 'req-jobs-export-502');
            }
            return new Response('id,title\nj1,Staff Engineer', {
              status: 200,
              headers: {
                'Content-Type': 'text/csv',
                'Content-Disposition': 'attachment; filename="jobs-recovered.csv"',
              },
            });
          }
          if (url.pathname === '/api/jobs/search') {
            searchCount += 1;
            if (searchCount === 1) {
              return jsonResponse({
                jobs: [],
                total: 0,
                page: 1,
                page_size: 25,
                total_pages: 0,
                facets: {},
              });
            }
            return await new Promise<Response>((resolve, reject) => {
              firstSearchDeferred = resolve;
              init?.signal?.addEventListener('abort', () => {
                reject(new DOMException('Aborted', 'AbortError'));
              });
            });
          }
          return jsonResponse({});
        }),
      );

      const view = renderRoutedWorkspace('/jobs');
      const exportBtn = await screen.findByRole('button', {
        name: 'Export CSV',
      });
      await user.click(exportBtn);

      const exportAlert = await screen.findByRole('alert');
      expect(exportAlert.textContent).toMatch(/502|Bad Gateway|HTTP/i);
      expect(exportAlert.textContent).not.toContain('<h1>');
      await user.click(
        within(exportAlert).getByRole('button', { name: /Technical Details/i }),
      );
      expect(
        within(exportAlert).getByText(/req-jobs-export-502/),
      ).toBeInTheDocument();

      await user.click(within(exportAlert).getByRole('button', { name: 'Retry' }));
      expect(
        await screen.findByText(/CSV prepared \(jobs-recovered\.csv\)/),
      ).toBeInTheDocument();
      expect(screen.queryByRole('alert')).not.toBeInTheDocument();

      // Trigger an in-flight search, then unmount so React Query aborts without logging errors
      errorSpy.mockClear();
      await user.type(screen.getByLabelText('Search jobs'), 'rust{Enter}');
      await waitFor(() => expect(searchCount).toBe(2));
      view.unmount();
      if (firstSearchDeferred) {
        firstSearchDeferred(jsonResponse({ jobs: [], total: 0 }));
      }
      expect(errorSpy).not.toHaveBeenCalled();
    } finally {
      if (originalCreate) {
        Object.defineProperty(URL, 'createObjectURL', originalCreate);
      } else {
        delete (URL as unknown as Record<string, unknown>).createObjectURL;
      }
      if (originalRevoke) {
        Object.defineProperty(URL, 'revokeObjectURL', originalRevoke);
      } else {
        delete (URL as unknown as Record<string, unknown>).revokeObjectURL;
      }
    }
  });
});
