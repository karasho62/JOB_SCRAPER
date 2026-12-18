import * as React from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { AiLeadsWorkspace } from './aiLeads/AiLeadsWorkspace';
import { AutomationsPanel } from './collection/AutomationsPanel';
import { KeywordsPanel } from './collection/KeywordsPanel';
import { PacingProxyPanel } from './collection/PacingProxyPanel';
import { OverviewWorkspace } from './overview/OverviewWorkspace';
import { SettingsWorkspace } from './settings/SettingsWorkspace';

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

function assertAllColumnHeadersHaveScope(table: HTMLElement) {
  const headers = within(table).getAllByRole('columnheader');
  expect(headers.length).toBeGreaterThan(0);
  for (const th of headers) {
    expect(th).toHaveAttribute('scope', 'col');
  }
}

describe('Accessibility, keyboard Escape/focus-return, table scope, and ARIA parity (Wave 20C)', () => {
  beforeEach(() => {
    vi.stubGlobal('ResizeObserver', MockResizeObserver);
    vi.spyOn(window, 'scrollTo').mockImplementation(() => {});
    Object.defineProperty(window, 'matchMedia', {
      writable: true,
      configurable: true,
      value: vi.fn((query: string) => ({
        matches: false,
        media: query,
        onchange: null,
        addEventListener: vi.fn(),
        removeEventListener: vi.fn(),
        addListener: vi.fn(),
        removeListener: vi.fn(),
        dispatchEvent: vi.fn(() => true),
      })),
    });
  });

  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it('enforces ProxyPolicySection table <th scope="col">, accessible filter label, and Settings tab ArrowRight/ArrowLeft navigation', async () => {
    const user = userEvent.setup({ delay: null });

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/settings/ai') {
        return jsonResponse({
          effective_config: {
            provider: 'anthropic',
            model: 'claude-sonnet-4-5',
            concurrency: 4,
            companies_provider: 'anthropic',
            companies_model: 'claude-sonnet-4-5',
            companies_concurrency: 2,
            auto_promote_high_confidence_leads: false,
          },
          persisted_config: {
            provider: 'anthropic',
            model: 'claude-sonnet-4-5',
            concurrency: 4,
            companies_provider: 'anthropic',
            companies_model: 'claude-sonnet-4-5',
            companies_concurrency: 2,
            auto_promote_high_confidence_leads: false,
          },
          provider_catalog: [],
          runtime_status: {
            jobs: { configured: true, ready: true, requires_test: false },
            companies: { configured: true, ready: true, requires_test: false },
          },
        });
      }
      if (url.pathname === '/api/settings/proxy-policy') {
        return jsonResponse({
          residential_gateway_configured: true,
          sources: {
            jobsdb: {
              mode: 'direct',
              status: 'healthy',
              active_leases: 1,
              quarantined: false,
            },
            hays: {
              mode: 'sticky_session',
              status: 'healthy',
              active_leases: 0,
              quarantined: false,
            },
            linkedin: {
              mode: 'sticky_session',
              status: 'healthy',
              active_leases: 0,
              quarantined: false,
            },
          },
        });
      }
      if (url.pathname === '/api/capabilities') {
        return jsonResponse({
          sources: {},
          web_search_available: true,
          meilisearch_available: true,
        });
      }
      return jsonResponse({});
    });

    renderWithQuery(<SettingsWorkspace initialSection="proxy" />);

    const proxyTable = await screen.findByRole('table');
    assertAllColumnHeadersHaveScope(proxyTable);
    expect(
      screen.getByRole('group', { name: /Filter proxy policy by source group/i }),
    ).toBeInTheDocument();

    const proxyTab = screen.getByRole('tab', { name: /Proxy Policy/i });
    proxyTab.focus();
    await user.keyboard('{ArrowRight}');
    expect(
      screen.getByRole('tab', { name: /Search & Orchestration/i }),
    ).toHaveAttribute('aria-selected', 'true');
    await user.keyboard('{ArrowLeft}');
    expect(proxyTab).toHaveAttribute('aria-selected', 'true');
  });

  it('enforces AutomationsPanel & MultiSourceLaunchDialog table <th scope="col">, Escape focus return, KeywordsPanel table/status ARIA, and PacingProxyPanel live-region parity', async () => {
    const user = userEvent.setup({ delay: null });

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method || 'GET').toUpperCase();

      if (url.pathname === '/api/capabilities') {
        return jsonResponse({});
      }
      if (url.pathname === '/api/task-control-board') {
        return jsonResponse({
          selected_source: 'jobsdb',
          all_clear: false,
          refreshed_at: '2026-12-19T00:00:00Z',
          source_summaries: [
            {
              source_site: 'jobsdb',
              state: 'all_clear',
              active_run_count: 0,
              attention_count: 0,
              upcoming_count: 1,
            },
          ],
          needs_attention: [],
          active_runs: [],
          upcoming: [
            {
              automation_id: 'auto-1',
              name: 'Daily Tech Crawl',
              source_site: 'jobsdb',
              crawl_phase: 'listing',
              crawl_mode: 'headless',
              lifecycle_state: 'active',
              authored_scope: {
                source_site: 'jobsdb',
                mode: 'all',
                classification_ids: [],
              },
              schedule: {
                cron_expression: '0 8 * * *',
                human_summary: 'Daily 08:00',
                timezone: 'Asia/Hong_Kong',
                next_run_at: '2026-12-20T00:00:00Z',
              },
              created_at: '2026-11-01T00:00:00Z',
              updated_at: '2026-12-10T00:00:00Z',
              actions: [{ action: 'edit', enabled: true }],
            },
          ],
          archived_automations: [
            {
              automation_id: 'auto-arch-1',
              name: 'Old Archived Rule',
              source_site: 'jobsdb',
              crawl_phase: 'detail',
              crawl_mode: 'headless',
              lifecycle_state: 'archived',
              authored_scope: {
                source_site: 'jobsdb',
                mode: 'all',
                classification_ids: [],
              },
              schedule: {
                cron_expression: '0 3 * * 0',
                human_summary: 'Weekly',
                timezone: 'Asia/Hong_Kong',
                next_run_at: null,
              },
              created_at: '2026-11-01T00:00:00Z',
              updated_at: '2026-12-10T00:00:00Z',
              actions: [{ action: 'delete_review', enabled: true }],
            },
          ],
        });
      }
      if (url.pathname === '/api/automations/auto-arch-1/delete-reviews' && method === 'POST') {
        return jsonResponse({
          review_token: 'rev-del-1',
          impact: { crawl_job_count: 2, schedule_execution_count: 1 },
        });
      }
      if (url.pathname === '/api/dispatch-plans/multi-source/backlog-summary') {
        return jsonResponse({
          phase: 'detail',
          sources: [
            {
              source_site: 'jobsdb',
              label: 'JobsDB HK',
              market: 'HK',
              group: 'job_boards',
              crawl_mode: 'headless',
              supported_crawl_modes: ['headless', 'headed'],
              eligible_backlog_count: 12,
              detail_cap: 100,
              max_pages: 5,
              browser_slots: 1,
              active_detail_conflict: false,
            },
          ],
        });
      }
      if (url.pathname === '/api/offertoday-keyword-packs') {
        return jsonResponse({
          items: [
            {
              id: 'kw-a11y-1',
              classification_id: 'cls-eng',
              classification_label: 'Engineering',
              keyword: 'rust systems',
              normalized_keyword: 'rust systems',
              enabled: true,
              notes: 'core systems',
              last_run_at: null,
              last_new_job_ids: null,
              last_duplicate_rate: null,
            },
          ],
          enabled_counts: { 'cls-eng': 1 },
        });
      }
      if (url.pathname === '/api/offertoday-keyword-packs/entries/kw-a11y-1' && method === 'DELETE') {
        return jsonResponse({ deleted: true });
      }
      if (url.pathname.startsWith('/api/source-classifications/')) {
        return jsonResponse({
          classifications: [{ id: 'cls-eng', label: 'Engineering', active: true }],
        });
      }
      if (url.pathname === '/api/settings/scraper-pacing') {
        return jsonResponse({
          global_browser_worker_budget: 2,
          active_browser_workers: 0,
          queued_browser_workers: 0,
          active_detail_task_count: 0,
          items: [],
        });
      }
      if (url.pathname === '/api/settings/scraper-pacing/browser-budget' && method === 'PUT') {
        return jsonResponse({
          global_browser_worker_budget: 3,
          active_browser_workers: 0,
          queued_browser_workers: 0,
        });
      }
      if (url.pathname === '/api/settings/proxy') {
        return jsonResponse({ sources: [] });
      }
      return jsonResponse({});
    });

    // 1. AutomationsPanel: table header scope, AutomationSheet Escape focus return, Delete dialog Escape focus return
    const autoView = renderWithQuery(<AutomationsPanel />);
    const autoTable = await screen.findByRole('table');
    assertAllColumnHeadersHaveScope(autoTable);

    const newBtn = screen.getByRole('button', { name: /New Schedule/i });
    newBtn.focus();
    await user.click(newBtn);
    await screen.findByRole('dialog');
    await user.keyboard('{Escape}');
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
    );
    await waitFor(() => expect(newBtn).toHaveFocus());

    // Open Multi-Source Launch dialog, inspect table column scopes, and dismiss via Escape restoring focus
    const multiBtn = screen.getByRole('button', {
      name: /Multi-Source Launch/i,
    });
    multiBtn.focus();
    await user.click(multiBtn);
    const launchDialog = await screen.findByRole('dialog', {
      name: /Multi-Source/i,
    });
    const backlogTable = await within(launchDialog).findByRole('table');
    assertAllColumnHeadersHaveScope(backlogTable);
    expect(
      within(launchDialog).getByLabelText('Launch Phase'),
    ).toBeInTheDocument();
    await user.keyboard('{Escape}');
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
    );
    await waitFor(() => expect(multiBtn).toHaveFocus());

    // Expand Archived Schedules, open Delete dialog, and verify Escape focus return
    await user.click(
      screen.getByRole('button', { name: /Archived Schedules/i }),
    );
    const deleteBtn = screen.getByRole('button', { name: 'Delete' });
    deleteBtn.focus();
    await user.click(deleteBtn);
    await screen.findByRole('dialog', { name: /Delete Archived Schedule/i });
    await user.keyboard('{Escape}');
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
    );
    await waitFor(() => expect(deleteBtn).toHaveFocus());
    autoView.unmount();

    // 2. KeywordsPanel: table header scope + role="status" aria-live="polite" on mutation feedback
    const kwView = renderWithQuery(<KeywordsPanel />);
    const kwTable = await screen.findByRole('table', {
      name: 'Keyword entries',
    });
    assertAllColumnHeadersHaveScope(kwTable);
    await user.click(screen.getByRole('button', { name: 'Delete rust systems' }));
    const kwStatus = await screen.findByText('Deleted keyword "rust systems".');
    expect(kwStatus.closest('[role="status"]')).toHaveAttribute(
      'aria-live',
      'polite',
    );
    kwView.unmount();

    // 3. PacingProxyPanel: budget save status has role="status" + aria-live="polite"
    renderWithQuery(<PacingProxyPanel />);
    const budgetInput = await screen.findByLabelText(
      'Global Browser Worker Budget',
    );
    await user.clear(budgetInput);
    await user.type(budgetInput, '3');
    await user.click(
      screen.getByRole('button', { name: 'Save Global Browser Worker Budget' }),
    );
    const budgetStatus = await screen.findByRole('status');
    expect(budgetStatus).toHaveAttribute('aria-live', 'polite');
  });

  it('enforces AiLeadsWorkspace Job/Employer RunItems table <th scope="col">, Import/Watchlist Escape focus return, and OverviewWorkspace region/alert ARIA', async () => {
    const user = userEvent.setup({ delay: null });

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/ai/overview') {
        return jsonResponse({
          pending_jobs: 5,
          enriched_jobs: 10,
          active_runs: 0,
          failed_jobs: 1,
          failed_items: 1,
        });
      }
      if (url.pathname === '/api/ai/pending/filter-options') {
        return jsonResponse({ sources: [] });
      }
      if (url.pathname === '/api/ai/runs') {
        return jsonResponse({
          runs: [
            {
              id: 'ai-run-a11y',
              status: 'completed',
              execution_mode: 'interactive',
              created_at: '2026-12-10T01:00:00Z',
              total_items: 1,
              completed_items: 1,
              failed_items: 0,
              skipped_items: 0,
            },
          ],
        });
      }
      if (url.pathname === '/api/ai/runs/ai-run-a11y/items') {
        return jsonResponse({
          items: [
            {
              id: 'item-1',
              position: 1,
              job_id: 'job-a11y-1',
              status: 'completed',
              error_code: null,
              error_message: null,
            },
          ],
        });
      }
      if (url.pathname === '/api/companies/enrichment-runs/current') {
        return jsonResponse({
          id: 'comp-run-a11y',
          status: 'completed',
          execution_mode: 'interactive',
          created_at: '2026-12-10T01:00:00Z',
          total_items: 1,
          completed_items: 1,
          failed_items: 0,
          skipped_items: 0,
        });
      }
      if (url.pathname === '/api/companies/enrichment-runs/comp-run-a11y/items') {
        return jsonResponse({
          items: [
            {
              id: 'comp-item-1',
              position: 1,
              company_id: 'comp-a11y-1',
              status: 'completed',
              error_message: null,
            },
          ],
        });
      }
      if (url.pathname === '/api/leads') {
        return jsonResponse({
          items: [],
          total: 0,
          page: 1,
          page_size: 20,
          counts_by_status: { pending_review: 1, promoted: 0, dismissed: 0 },
          auto_promote_high_confidence_leads: false,
        });
      }
      if (url.pathname === '/api/leads/browser-session') {
        return jsonResponse({ status: 'browser_closed', available: false });
      }
      if (url.pathname === '/api/leads/capture-config') {
        return jsonResponse({
          provider: 'linkedin_cdp',
          queries: [],
          date_posted: 'past-week',
          sort_by: 'date_posted',
          include_home_feed: false,
          home_feed_prefilter_mode: 'broad_bilingual',
          max_queries_per_run: 5,
          max_posts_per_query: 20,
          max_home_feed_posts: 30,
          max_new_posts_per_run: 60,
          max_runs_per_day: 4,
          scroll_delay_min_s: 2.5,
          scroll_delay_max_s: 6,
          query_delay_min_s: 6,
          query_delay_max_s: 12,
          schedule_enabled: false,
          cron_expression: null,
          timezone: 'Asia/Hong_Kong',
          runs_today: 0,
          remaining_runs_today: 4,
          watchlist_presets: [],
          prefect_schedule_sync: null,
          updated_at: null,
        });
      }
      if (url.pathname === '/api/leads/capture-runs') {
        return jsonResponse({
          items: [],
          runs_today: 0,
          max_runs_per_day: 4,
          remaining_runs_today: 4,
          pending_posts_count: 0,
          failed_posts_count: 0,
        });
      }
      if (url.pathname === '/api/leads/providers') {
        return jsonResponse({ configured_providers: [], providers: {} });
      }
      if (url.pathname === '/api/settings/ai') {
        return jsonResponse({
          persisted_config: { auto_promote_high_confidence_leads: false },
          effective_config: { auto_promote_high_confidence_leads: false },
        });
      }
      if (url.pathname === '/api/stats') {
        return jsonResponse({
          active_jobs: 10,
          enriched_jobs: 5,
          pending_ai_jobs: 5,
          skill_match_rate: 50,
          failed_ai_jobs: 1,
          manual_action_crawl_runs: 1,
          pending_leads: 1,
        });
      }
      if (url.pathname === '/api/analytics/overview') {
        return jsonResponse({
          top_skills: [{ code: 'ts', name: 'TypeScript', count: 8 }],
          regions: [{ id: 'HK', label: 'Hong Kong', count: 10 }],
          trends: [],
          platform_health: [],
        });
      }
      return jsonResponse({});
    });

    // 1. Job & Employer RunItems tables + ImportPostDialog / WatchlistSettingsSheet Escape focus return
    const aiView = renderWithQuery(<AiLeadsWorkspace initialTab="jobs" />);
    await user.click(await screen.findByRole('button', { name: 'View Items' }));
    const jobItemsTable = await screen.findByRole('table');
    assertAllColumnHeadersHaveScope(jobItemsTable);

    await user.click(
      screen.getByRole('tab', { name: /Canonical Employer AI/i }),
    );
    await user.click(await screen.findByRole('button', { name: 'View Items' }));
    const compItemsTable = await screen.findByRole('table');
    assertAllColumnHeadersHaveScope(compItemsTable);

    await user.click(screen.getByRole('tab', { name: /LinkedIn Lead Inbox/i }));
    const importBtn = await screen.findByRole('button', { name: /Import Post/i });
    importBtn.focus();
    await user.click(importBtn);
    await screen.findByRole('dialog', { name: 'Import LinkedIn Hiring Post' });
    await user.keyboard('{Escape}');
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
    );
    await waitFor(() => expect(importBtn).toHaveFocus());

    const watchlistBtn = screen.getByRole('button', {
      name: /Watchlist & Schedule/i,
    });
    watchlistBtn.focus();
    await user.click(watchlistBtn);
    await screen.findByRole('dialog');
    await user.keyboard('{Escape}');
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
    );
    await waitFor(() => expect(watchlistBtn).toHaveFocus());
    aiView.unmount();

    // 2. OverviewWorkspace Actionable Alerts landmark and drill-down buttons
    const onNavigate = vi.fn();
    renderWithQuery(<OverviewWorkspace onNavigate={onNavigate} />);
    const alertsRegion = await screen.findByRole('region', {
      name: 'Actionable Alerts',
    });
    await user.click(
      within(alertsRegion).getByRole('button', {
        name: /1 failed AI enrichment job/i,
      }),
    );
    expect(onNavigate).toHaveBeenCalledWith('/ai-leads', { tab: 'jobs' });
  });
});
