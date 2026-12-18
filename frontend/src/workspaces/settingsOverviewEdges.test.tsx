import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import {
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { ReactNode } from 'react';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { OverviewWorkspace } from './overview/OverviewWorkspace';
import {
  SettingsWorkspace,
  type SettingsWorkspaceProps,
} from './settings/SettingsWorkspace';
import type { SettingsSection } from './settings/types';

vi.mock('recharts', async () => {
  const actual = await vi.importActual<typeof import('recharts')>('recharts');
  return {
    ...actual,
    ResponsiveContainer: ({ children }: { children: ReactNode }) => (
      <div style={{ width: 640, height: 320 }}>{children}</div>
    ),
  };
});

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
});

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(body === null ? 'null' : JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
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

function makeSampleAiSettings() {
  return {
    persisted_config: {
      llm_provider: 'anthropic',
      company_llm_provider: 'gemini',
      ai_enrichment_run_concurrency: 5,
      company_ai_enrichment_run_concurrency: 3,
      auto_promote_high_confidence_leads: false,
      anthropic: {
        model: 'claude-3-5-sonnet-latest',
        base_url: 'https://api.anthropic.com',
        has_api_key: true,
        api_key_preview: 'sk-a••••1234',
        api_key_unreadable: false,
      },
      company_gemini: {
        model: 'gemini-2.5-flash',
        has_api_key: true,
        api_key_preview: 'AIza••••9876',
        api_key_unreadable: false,
      },
    },
    effective_config: {
      llm_provider: 'anthropic',
      company_llm_provider: 'gemini',
      ai_enrichment_run_concurrency: 5,
      company_ai_enrichment_run_concurrency: 3,
      auto_promote_high_confidence_leads: false,
      anthropic: {
        model: 'claude-3-5-sonnet-latest',
        base_url: 'https://api.anthropic.com',
        has_api_key: true,
      },
      company_gemini: {
        model: 'gemini-2.5-flash',
        has_api_key: true,
        api_key_preview: 'AIza••••9876',
      },
    },
    runtime_status: {
      is_ready: true,
      requires_test: false,
      provider: 'anthropic',
      model: 'claude-3-5-sonnet-latest',
    },
    company_runtime_status: {
      is_ready: true,
      requires_test: false,
      provider: 'gemini',
      model: 'gemini-2.5-flash',
      web_search: { available: true, reason: null, last_test_status: 'passed' },
    },
  };
}

function renderSettings(props: SettingsWorkspaceProps = {}) {
  const client = makeTestClient();
  return render(
    <QueryClientProvider client={client}>
      <SettingsWorkspace {...props} />
    </QueryClientProvider>,
  );
}

function renderOverview() {
  const client = makeTestClient();
  return render(
    <QueryClientProvider client={client}>
      <OverviewWorkspace />
    </QueryClientProvider>,
  );
}

describe('SettingsWorkspace and OverviewWorkspace partial-failure, validation, and stale error edges', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('normalizes unknown Settings sections to llm, recovers Search & Proxy errors on Retry, and clears stale LLM errors on edit/provider switch', async () => {
    const user = userEvent.setup();
    let putCalls = 0;
    let capabilitiesCalls = 0;
    let proxyCalls = 0;
    let failCapabilities = true;
    let failProxyOnce = true;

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
        const method = (init?.method ?? 'GET').toUpperCase();

        if (url.pathname === '/api/settings/ai' && method === 'GET') {
          return jsonResponse(makeSampleAiSettings());
        }
        if (url.pathname === '/api/settings/ai' && method === 'PUT') {
          putCalls += 1;
          return jsonResponse({ detail: 'Simulated save rejection' }, 500);
        }
        if (url.pathname === '/api/settings/ai/test' && method === 'POST') {
          return jsonResponse({ detail: 'Simulated connection timeout' }, 502);
        }
        if (url.pathname === '/api/capabilities') {
          capabilitiesCalls += 1;
          if (failCapabilities) {
            return jsonResponse({ detail: 'Capabilities offline' }, 503);
          }
          return jsonResponse({
            web_search_available: true,
            search: {
              lexical: { available: true },
              hybrid: { available: false },
              semantic: { available: false },
            },
            orchestration: { available: true, ui_url: 'http://127.0.0.1:4200' },
          });
        }
        if (url.pathname === '/api/settings/proxy-policy') {
          proxyCalls += 1;
          if (failProxyOnce) {
            failProxyOnce = false;
            return jsonResponse({ detail: 'Proxy store error' }, 503);
          }
          return jsonResponse({
            residential_gateway_configured: true,
            sticky_ttl_minutes: 15,
            quarantine_minutes_challenge: 20,
            quarantine_minutes_network: 5,
            sources: {},
          });
        }
        return jsonResponse({}, 404);
      }),
    );

    renderSettings({
      initialSection: 'unknown-legacy-section' as SettingsSection,
    });

    const llmTab = screen.getByRole('tab', { name: 'LLM Providers' });
    expect(llmTab).toHaveAttribute('aria-selected', 'true');

    const jobsForm = await screen.findByRole('form', {
      name: /Jobs AI Profile Configuration/i,
    });
    const concurrencyInput = within(jobsForm).getByLabelText(/^Concurrency$/i);

    // Concurrency boundary checks (0, 33, 2.5 rejected locally with zero API calls)
    for (const badValue of ['0', '33', '2.5']) {
      await user.clear(concurrencyInput);
      await user.type(concurrencyInput, badValue);
      await user.click(within(jobsForm).getByRole('button', { name: 'Save' }));
      expect(
        within(jobsForm).getByText(
          'Concurrency must be a whole number between 1 and 32.',
        ),
      ).toBeInTheDocument();
    }
    expect(putCalls).toBe(0);

    // Valid save -> 500 error shows alert, cleared immediately when editing concurrency
    await user.clear(concurrencyInput);
    await user.type(concurrencyInput, '32');
    await user.click(within(jobsForm).getByRole('button', { name: 'Save' }));
    expect(
      await within(jobsForm).findByText('Simulated save rejection'),
    ).toBeInTheDocument();
    expect(putCalls).toBe(1);

    await user.type(concurrencyInput, '1');
    expect(
      within(jobsForm).queryByText('Simulated save rejection'),
    ).not.toBeInTheDocument();

    // Test Connection 502 error cleared immediately on provider switch
    await user.click(
      within(jobsForm).getByRole('button', { name: 'Test Connection' }),
    );
    expect(
      await within(jobsForm).findByText('Simulated connection timeout'),
    ).toBeInTheDocument();

    await user.selectOptions(
      within(jobsForm).getByLabelText(/^Provider$/i),
      'gemini',
    );
    expect(
      within(jobsForm).queryByText('Simulated connection timeout'),
    ).not.toBeInTheDocument();

    // Proxy Policy non-404 503 error recovers via Retry without capabilities fallback
    await user.click(screen.getByRole('tab', { name: 'Proxy Policy' }));
    expect(await screen.findByText('Proxy store error')).toBeInTheDocument();
    expect(proxyCalls).toBe(1);
    await user.click(screen.getByRole('button', { name: 'Retry' }));
    await screen.findByText('Residential Gateway');
    expect(proxyCalls).toBe(2);

    // Search & Orchestration 503 error recovers via Retry
    await user.click(
      screen.getByRole('tab', { name: 'Search & Orchestration' }),
    );
    expect(await screen.findByText('Capabilities offline')).toBeInTheDocument();
    const capsBeforeRetry = capabilitiesCalls;
    failCapabilities = false;
    await user.click(screen.getByRole('button', { name: 'Retry' }));
    await screen.findByText('Meilisearch Retrieval');
    expect(capabilitiesCalls).toBeGreaterThan(capsBeforeRetry);
  });

  it('keeps healthy Overview KPIs visible during partial failures, retries only failed queries, uses singular alert grammar, and handles empty charts cleanly', async () => {
    const user = userEvent.setup();
    let statsCalls = 0;
    let skillsCalls = 0;
    let facetsCalls = 0;
    let aiCalls = 0;
    let crawlCalls = 0;
    let leadsCalls = 0;
    let failSkills = true;
    let failFacets = true;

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
        if (url.pathname === '/api/stats/overview') {
          statsCalls += 1;
          return jsonResponse({
            total_jobs: 2450,
            enriched_jobs: 1890,
            pending_enrichment: 560,
          });
        }
        if (url.pathname === '/api/stats/skills') {
          skillsCalls += 1;
          if (failSkills) {
            return jsonResponse({ detail: 'Skills snapshot unavailable' }, 503);
          }
          return jsonResponse({ match_coverage: 72, skills: [] });
        }
        if (url.pathname === '/api/jobs/search/facets') {
          facetsCalls += 1;
          if (failFacets) {
            return jsonResponse({ detail: 'Filters index unavailable' }, 503);
          }
          return jsonResponse({ countries: [], sources: [] });
        }
        if (url.pathname === '/api/ai/overview') {
          aiCalls += 1;
          return jsonResponse({ failed_jobs: 1 });
        }
        if (url.pathname === '/api/crawl-jobs/tasks') {
          crawlCalls += 1;
          return jsonResponse({ total: 1, items: [] });
        }
        if (url.pathname === '/api/leads') {
          leadsCalls += 1;
          return jsonResponse({
            items: [],
            total: 1,
            counts_by_status: { pending_review: 1 },
          });
        }
        return jsonResponse({});
      }),
    );

    renderOverview();

    // Healthy KPI cards and singular actionable alert grammar remain rendered despite skills/facets errors
    expect(await screen.findByText('2,450')).toBeInTheDocument();
    expect(screen.getByText('1,890')).toBeInTheDocument();
    expect(screen.getByText('1 failed AI enrichment job')).toBeInTheDocument();
    expect(
      screen.getByText('1 crawl run needs manual action'),
    ).toBeInTheDocument();
    expect(
      screen.getByText('1 hiring lead pending review'),
    ).toBeInTheDocument();

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent(
      /Skills snapshot unavailable|Filters index unavailable/,
    );

    // Retry refetches ONLY failed skills & facets queries without re-requesting healthy endpoints
    failSkills = false;
    failFacets = false;
    await user.click(within(alert).getByRole('button', { name: 'Retry' }));

    await waitFor(() =>
      expect(screen.queryByRole('alert')).not.toBeInTheDocument(),
    );
    expect(skillsCalls).toBe(2);
    expect(facetsCalls).toBe(2);
    expect(statsCalls).toBe(1);
    expect(aiCalls).toBe(1);
    expect(crawlCalls).toBe(1);
    expect(leadsCalls).toBe(1);

    expect(
      screen.getByText('No skill rankings available yet.'),
    ).toBeInTheDocument();
    expect(
      screen.getByText('No regional distribution available yet.'),
    ).toBeInTheDocument();
    expect(
      screen.getByText('No source distribution available yet.'),
    ).toBeInTheDocument();
  });
});
