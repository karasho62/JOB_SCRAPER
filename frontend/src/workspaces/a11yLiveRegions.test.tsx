import {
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
} from '@tanstack/react-router';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { CompaniesWorkspace } from './companies/CompaniesWorkspace';
import { SettingsWorkspace } from './settings/SettingsWorkspace';
import type { SettingsSection } from './settings/types';

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(body === null ? 'null' : JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function createTestClient() {
  return new QueryClient({
    defaultOptions: {
      queries: { retry: false, gcTime: 0 },
      mutations: { retry: false },
    },
  });
}

function renderCompaniesRoute() {
  const client = createTestClient();
  const rootRoute = createRootRoute({ component: () => <Outlet /> });
  const companiesRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/companies',
    component: () => <CompaniesWorkspace />,
  });
  const jobsRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/jobs',
    component: () => <div>Jobs</div>,
  });
  const router = createRouter({
    routeTree: rootRoute.addChildren([companiesRoute, jobsRoute]),
    history: createMemoryHistory({ initialEntries: ['/companies'] }),
  });

  return render(
    <QueryClientProvider client={client}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
}

function renderSettingsRoute(initialSection: SettingsSection) {
  const client = createTestClient();
  return render(
    <QueryClientProvider client={client}>
      <SettingsWorkspace initialSection={initialSection} />
    </QueryClientProvider>,
  );
}

function makeAiSettings(autoPromote = false) {
  return {
    effective_config: {
      provider: 'anthropic',
      model: 'claude-sonnet-4-5',
      concurrency: 4,
      companies_provider: 'anthropic',
      companies_model: 'claude-sonnet-4-5',
      companies_concurrency: 2,
      auto_promote_high_confidence_leads: autoPromote,
    },
    persisted_config: {
      provider: 'anthropic',
      model: 'claude-sonnet-4-5',
      concurrency: 4,
      companies_provider: 'anthropic',
      companies_model: 'claude-sonnet-4-5',
      companies_concurrency: 2,
      auto_promote_high_confidence_leads: autoPromote,
    },
    provider_catalog: [
      {
        key: 'anthropic',
        label: 'Anthropic',
        description: 'Claude runtime',
        fields: [{ key: 'model', label: 'Model', request_key: 'anthropic_model' }],
        secret_request_key: 'anthropic_api_key',
      },
    ],
    runtime_status: {
      jobs: { configured: true, ready: true, requires_test: false },
      companies: { configured: true, ready: true, requires_test: false },
    },
  };
}

describe('Workspace accessibility live regions and focus restoration (Wave 13C)', () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    vi.spyOn(window, 'scrollTo').mockImplementation(() => {});
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('announces Companies empty enrichment notice and EmployerDetailSheet save via aria-live="polite" and restores focus on Escape', async () => {
    const user = userEvent.setup();
    const company = {
      id: 'comp-a11y-1',
      name: 'Harbour Systems Ltd',
      canonical_employer_id: 'ce-harbour-sys',
      canonical_employer_name: 'Harbour Systems Ltd',
      employer_kind: 'direct',
      grouped_sources: ['jobsdb'],
      countries: ['HK'],
      job_count: 3,
      primary_industry_code: 'tech_software',
      primary_industry_label: 'Technology & Software',
    };

    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(
        typeof input === 'string' ? input : input instanceof URL ? input.href : input.url,
        'http://localhost',
      );
      const method = (init?.method ?? 'GET').toUpperCase();

      if (url.pathname === '/api/companies/industries') {
        return jsonResponse({
          industries: [
            {
              code: 'tech_software',
              name_en: 'Technology & Software',
              name_zh_hk: '科技與軟件',
              level: 1,
              children: [
                {
                  code: 'tech_ai_data',
                  name_en: 'AI & Data',
                  name_zh_hk: '人工智能與數據',
                  level: 2,
                  parent_code: 'tech_software',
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
      if (url.pathname === '/api/companies/enrichment-runs' && method === 'POST') {
        return jsonResponse({
          status: 'empty',
          total_items: 0,
          completed_items: 0,
          failed_items: 0,
          skipped_items: 0,
        });
      }
      if (url.pathname === '/api/companies') {
        return jsonResponse({
          items: [company],
          total: 1,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }
      if (url.pathname === `/api/companies/${company.id}/classification` && method === 'PATCH') {
        return jsonResponse({
          ...company,
          employer_kind: 'agency',
          employer_kind_override_by_operator: true,
        });
      }
      return jsonResponse({}, 404);
    });

    renderCompaniesRoute();

    const employerBtn = await screen.findByRole('button', {
      name: 'Harbour Systems Ltd',
    });

    // Empty enrichment notice announces politely
    await user.click(
      screen.getByRole('button', { name: /Enrich Missing Companies/i }),
    );
    const emptyStatus = await screen.findByText(
      'All companies already have descriptions.',
    );
    expect(emptyStatus).toHaveAttribute('role', 'status');
    expect(emptyStatus).toHaveAttribute('aria-live', 'polite');

    // Open EmployerDetailSheet via keyboard Enter, save classification, then dismiss via Escape
    employerBtn.focus();
    await user.keyboard('{Enter}');

    const dialog = await screen.findByRole('dialog', {
      name: 'Harbour Systems Ltd',
    });
    await user.selectOptions(
      within(dialog).getByLabelText('Employer Kind'),
      'agency',
    );
    await user.click(
      within(dialog).getByRole('button', { name: 'Save Classification' }),
    );

    const savedStatus = await within(dialog).findByText('Classification saved');
    expect(savedStatus).toHaveAttribute('role', 'status');
    expect(savedStatus).toHaveAttribute('aria-live', 'polite');

    await user.keyboard('{Escape}');
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
    );
    expect(
      screen.getByRole('button', { name: 'Harbour Systems Ltd' }),
    ).toHaveFocus();
  });

  it('announces Settings LLM profile save and Lead Policy toggle status via aria-live="polite"', async () => {
    const user = userEvent.setup();
    let autoPromote = false;

    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(
        typeof input === 'string' ? input : input instanceof URL ? input.href : input.url,
        'http://localhost',
      );
      const method = (init?.method ?? 'GET').toUpperCase();

      if (url.pathname === '/api/settings/ai' && method === 'GET') {
        return jsonResponse(makeAiSettings(autoPromote));
      }
      if (url.pathname === '/api/settings/ai' && method === 'PUT') {
        const body = init?.body
          ? (JSON.parse(String(init.body)) as { auto_promote_high_confidence_leads?: boolean })
          : {};
        if (typeof body.auto_promote_high_confidence_leads === 'boolean') {
          autoPromote = body.auto_promote_high_confidence_leads;
        }
        return jsonResponse(makeAiSettings(autoPromote));
      }
      if (url.pathname === '/api/capabilities') {
        return jsonResponse({ sources: {}, web_search_available: true });
      }
      return jsonResponse({}, 404);
    });

    renderSettingsRoute('llm');

    const jobsForm = await screen.findByRole('form', {
      name: /Jobs AI Profile Configuration/i,
    });
    await user.click(within(jobsForm).getByRole('button', { name: 'Save' }));
    const llmStatus = await within(jobsForm).findByRole('status');
    expect(llmStatus).toHaveAttribute('aria-live', 'polite');
    expect(llmStatus).toHaveTextContent('Jobs AI Profile settings saved.');

    await user.click(screen.getByRole('tab', { name: /Lead Inbox Policy/i }));
    const toggle = await screen.findByRole('switch', {
      name: /Auto-Promote High-Confidence Leads/i,
    });
    await user.click(toggle);
    const leadStatus = await screen.findByRole('status');
    expect(leadStatus).toHaveAttribute('aria-live', 'polite');
    expect(leadStatus).toHaveTextContent(/Auto-promote enabled/i);
  });
});
