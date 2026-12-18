import * as React from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { CrawlRunsPanel } from './CrawlRunsPanel';
import { KeywordsPanel } from './KeywordsPanel';
import { PacingProxyPanel } from './PacingProxyPanel';
import { resolvePrefectUrl } from './types';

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

function renderWithQuery(ui: React.ReactElement) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false, gcTime: 0 },
      mutations: { retry: false },
    },
  });
  return {
    queryClient,
    ...render(
      <QueryClientProvider client={queryClient}>{ui}</QueryClientProvider>,
    ),
  };
}

describe('Collection Pacing, Keywords, and Prefect URL hardening', () => {
  beforeEach(() => {
    vi.stubGlobal('ResizeObserver', MockResizeObserver);
  });

  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it('derives Prefect UI URL from configured base or remote hostname instead of hardcoded 127.0.0.1', async () => {
    expect(
      resolvePrefectUrl(null, 'flow-1', 'https://nas.example.ts.net:8443/'),
    ).toBe('https://nas.example.ts.net:8443/runs/flow-run/flow-1');
    expect(resolvePrefectUrl('javascript:alert(1)', 'flow-2', 'https://prefect.nas:4200')).toBe(
      'https://prefect.nas:4200/runs/flow-run/flow-2',
    );

    vi.stubGlobal('location', {
      ...window.location,
      protocol: 'https:',
      hostname: 'nas.tailnet.ts.net',
    });
    expect(resolvePrefectUrl(null, 'flow-3')).toBe(
      'https://nas.tailnet.ts.net:4200/runs/flow-run/flow-3',
    );

    vi.unstubAllGlobals();

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL) => {
        const url = typeof input === 'string' ? input : input.toString();
        if (url === '/api/capabilities') {
          return jsonResponse({
            orchestration: { ui_url: 'https://prefect.internal.lan:8443' },
          });
        }
        if (url.startsWith('/api/crawl-jobs/tasks?')) {
          return jsonResponse({
            items: [
              {
                crawl_job_id: 'run-remote-1',
                source_site: 'jobsdb',
                crawl_phase: 'listing',
                crawl_mode: 'headless',
                status: 'completed',
                persisted_status: 'completed',
                queued_at: '2026-12-01T00:00:00Z',
                updated_at: '2026-12-01T00:05:00Z',
                prefect_flow_run_id: 'flow-remote-9',
              },
            ],
            total: 1,
            page: 1,
            page_size: 15,
          });
        }
        if (url === '/api/crawl-jobs/tasks/run-remote-1') {
          return jsonResponse({
            run: {
              crawl_job_id: 'run-remote-1',
              source_site: 'jobsdb',
              crawl_phase: 'listing',
              crawl_mode: 'headless',
              status: 'completed',
              persisted_status: 'completed',
            },
            prefect_flow_run_id: 'flow-remote-9',
            prefect_ui_url: null,
            actions: [],
          });
        }
        if (url.includes('/events?')) {
          return jsonResponse({ total: 0, events: [] });
        }
        return jsonResponse({});
      }),
    );

    renderWithQuery(<CrawlRunsPanel />);
    const link = await screen.findByRole('link', { name: /Open in Prefect UI/i });
    expect(link).toHaveAttribute(
      'href',
      'https://prefect.internal.lan:8443/runs/flow-run/flow-remote-9',
    );
  });

  it('hides default pacing cards on initial load error, recovers on Retry, and keeps per-source Save locks independent', async () => {
    const user = userEvent.setup();
    let failPacingOnce = true;
    const putUrls: string[] = [];
    const resolvers = new Map<string, (res: Response) => void>();

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method || 'GET').toUpperCase();
        if (url === '/api/capabilities') {
          return jsonResponse({});
        }
        if (url === '/api/settings/proxy-policy') {
          return jsonResponse({ residential_gateway_configured: false, sources: {} });
        }
        if (url === '/api/settings/scraper-pacing' && method === 'GET') {
          if (failPacingOnce) {
            failPacingOnce = false;
            return jsonResponse({ detail: { message: 'Pacing read failed' } }, 500);
          }
          return jsonResponse({
            global_browser_worker_budget: 6,
            active_browser_workers: 0,
            queued_browser_workers: 0,
            active_detail_task_count: 0,
            items: [],
          });
        }
        if (url.startsWith('/api/settings/scraper-pacing/') && method === 'PUT') {
          putUrls.push(url);
          return new Promise<Response>((resolve) => {
            resolvers.set(url, resolve);
          });
        }
        return jsonResponse({});
      }),
    );

    renderWithQuery(<PacingProxyPanel />);
    expect(await screen.findByText(/Pacing read failed/i)).toBeInTheDocument();
    expect(screen.queryByLabelText('JobsDB pacing settings')).not.toBeInTheDocument();
    expect(
      screen.getByRole('button', { name: /Save Global Browser Worker Budget/i }),
    ).toBeDisabled();
    expect(
      screen.getByRole('button', { name: /Apply Balanced Preset \(All Sources\)/i }),
    ).toBeDisabled();

    // Retry recovers and renders cards
    await user.click(screen.getByRole('button', { name: /^Retry$/i }));
    const jobsdbCard = await screen.findByLabelText('JobsDB pacing settings');
    const linkedinCard = screen.getByLabelText('LinkedIn pacing settings');

    const saveJobsDb = within(jobsdbCard).getByRole('button', {
      name: /Save JobsDB pacing/i,
    });
    const saveLinkedIn = within(linkedinCard).getByRole('button', {
      name: /Save LinkedIn pacing/i,
    });

    // Double-click JobsDB Save -> only 1 PUT; LinkedIn Save remains independently usable
    await user.dblClick(saveJobsDb);
    expect(putUrls.filter((u) => u.endsWith('/jobsdb'))).toHaveLength(1);
    expect(saveJobsDb).toBeDisabled();
    expect(saveLinkedIn).toBeEnabled();

    await user.click(saveLinkedIn);
    expect(putUrls.filter((u) => u.endsWith('/linkedin'))).toHaveLength(1);
    expect(saveJobsDb).toBeDisabled();
    expect(saveLinkedIn).toBeDisabled();

    await act(async () => {
      resolvers.get('/api/settings/scraper-pacing/jobsdb')?.(
        jsonResponse({ source_site: 'jobsdb' }),
      );
      resolvers.get('/api/settings/scraper-pacing/linkedin')?.(
        jsonResponse({ source_site: 'linkedin' }),
      );
    });
    await waitFor(() => expect(saveJobsDb).toBeEnabled());
    expect(saveLinkedIn).toBeEnabled();
  });

  it('suppresses KeywordsPanel empty placeholder on error, clears edit validation error on Cancel, and guards double-submit', async () => {
    const user = userEvent.setup();
    let failKeywordsOnce = true;
    let createCalls = 0;
    let resolveCreate!: (res: Response) => void;

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === 'string' ? input : input.toString();
        const method = (init?.method || 'GET').toUpperCase();
        if (url === '/api/source-classifications/offertoday') {
          return jsonResponse({
            source_site: 'offertoday',
            classifications: [
              { id: 'offertoday:it', label: 'Information Technology', native_id: '1', active: true },
            ],
          });
        }
        if (url === '/api/offertoday-keyword-packs' && method === 'GET') {
          if (failKeywordsOnce) {
            failKeywordsOnce = false;
            return jsonResponse({ detail: { message: 'Keywords endpoint failed' } }, 500);
          }
          return jsonResponse({
            items: [
              {
                id: 'kw-1',
                classification_id: 'offertoday:it',
                classification_label: 'Information Technology',
                keyword: 'cloud engineer',
                normalized_keyword: 'cloud engineer',
                enabled: true,
                notes: '',
                last_run_at: null,
              },
            ],
            enabled_counts: { 'offertoday:it': 1 },
            catalog_fingerprint: 'fp-1',
            catalog_updated_at: '2026-12-01T00:00:00Z',
          });
        }
        if (url === '/api/offertoday-keyword-packs/entries' && method === 'POST') {
          createCalls += 1;
          return new Promise<Response>((resolve) => {
            resolveCreate = resolve;
          });
        }
        return jsonResponse({});
      }),
    );

    renderWithQuery(<KeywordsPanel />);
    expect(await screen.findByText(/Keywords endpoint failed/i)).toBeInTheDocument();
    expect(screen.queryByText('No keywords match the current filter.')).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /^Retry$/i }));
    await screen.findByText('cloud engineer');

    // Cancelling row edit clears validation error
    await user.click(screen.getByRole('button', { name: /Edit cloud engineer/i }));
    await user.clear(screen.getByLabelText(/Edit keyword cloud engineer/i));
    await user.click(screen.getByRole('button', { name: /Save cloud engineer/i }));
    expect(await screen.findByText(/Keyword text cannot be empty/i)).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /^Cancel$/i }));
    expect(screen.queryByText(/Keyword text cannot be empty/i)).not.toBeInTheDocument();

    // Double-clicking Save Keyword fires only 1 POST
    await user.click(screen.getByRole('button', { name: /Add Keyword/i }));
    await user.type(screen.getByLabelText(/New keyword text/i), 'rust engineer');
    await user.dblClick(screen.getByRole('button', { name: /Save Keyword/i }));
    expect(createCalls).toBe(1);
    await act(async () => {
      resolveCreate(jsonResponse({ ok: true }));
    });
    await screen.findByText(/Added keyword "rust engineer"/i);
  });
});
