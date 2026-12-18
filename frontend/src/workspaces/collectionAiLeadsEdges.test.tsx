import * as React from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { AiLeadsWorkspace } from './aiLeads/AiLeadsWorkspace';
import { CollectionWorkspace } from './collection/CollectionWorkspace';
import { CrawlRunsPanel } from './collection/CrawlRunsPanel';
import { KeywordsPanel } from './collection/KeywordsPanel';
import type { CollectionTab } from './collection/types';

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

function makeKeywordEntries(count: number, prefix = 'kw') {
  return Array.from({ length: count }, (_, idx) => {
    const num = idx + 1;
    const isSecondCat = num > 32;
    return {
      id: `${prefix}-${num}`,
      classification_id: isSecondCat ? 'cls-finance' : 'cls-eng',
      classification_label: isSecondCat ? 'Finance' : 'Engineering',
      keyword: `${prefix} term ${String(num).padStart(2, '0')}`,
      normalized_keyword: `${prefix} term ${String(num).padStart(2, '0')}`,
      enabled: true,
      notes: `note-${num}`,
      last_run_at: null,
      last_new_job_ids: null,
      last_duplicate_rate: null,
    };
  });
}

function makeCrawlTasks(count: number, startIdx = 1) {
  return Array.from({ length: count }, (_, i) => {
    const num = startIdx + i;
    return {
      crawl_job_id: `crawl-run-${num}`,
      source_site: 'jobsdb',
      crawl_phase: 'listing',
      crawl_mode: 'headless',
      status: 'completed',
      persisted_status: 'completed',
      queued_at: '2026-12-10T00:00:00Z',
      updated_at: '2026-12-10T00:05:00Z',
      category_name: `Category ${num}`,
    };
  });
}

describe('Collection & AI Leads tab, filter/pagination, and dialog cancel/reset edges (Wave 18A)', () => {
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

  it('clears Add Keyword validation errors on Cancel, resets pagination on filter changes, and resets catalog state on pack switch', async () => {
    const user = userEvent.setup({ delay: null });
    const offerTodayItems = makeKeywordEntries(34, 'ot');
    const linkedinItems = makeKeywordEntries(3, 'li');

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/offertoday-keyword-packs') {
        return jsonResponse({
          items: offerTodayItems,
          enabled_counts: { 'cls-eng': 32, 'cls-finance': 2 },
          catalog_fingerprint: 'fp-ot-1',
          catalog_updated_at: '2026-12-10T00:00:00Z',
        });
      }
      if (url.pathname === '/api/linkedin-keyword-packs') {
        return jsonResponse({
          items: linkedinItems,
          enabled_counts: { 'cls-eng': 3 },
          catalog_fingerprint: 'fp-li-1',
          catalog_updated_at: '2026-12-10T00:00:00Z',
        });
      }
      if (url.pathname.startsWith('/api/source-classifications/')) {
        return jsonResponse({
          classifications: [
            { id: 'cls-eng', label: 'Engineering', active: true },
            { id: 'cls-finance', label: 'Finance', active: true },
          ],
        });
      }
      return jsonResponse({});
    });

    renderWithQuery(<KeywordsPanel />);

    // 1. Add Keyword validation alert clears when cancelled via Cancel or Close button
    await screen.findByText('ot term 01');
    await user.click(screen.getByRole('button', { name: 'Add Keyword' }));
    await user.click(screen.getByRole('button', { name: 'Save Keyword' }));
    expect(
      await screen.findByText('Keyword text is required.'),
    ).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(
      screen.queryByText('Keyword text is required.'),
    ).not.toBeInTheDocument();
    expect(
      screen.queryByRole('form', { name: 'Add Keyword Form' }),
    ).not.toBeInTheDocument();

    // 2. Navigate to Page 2, then filter resets pagination back to Page 1
    await user.click(screen.getByRole('button', { name: /Next/i }));
    await screen.findByText('ot term 31');
    expect(screen.queryByText('ot term 01')).not.toBeInTheDocument();

    await user.selectOptions(
      screen.getByLabelText('Filter keywords by classification'),
      'cls-eng',
    );
    await screen.findByText('ot term 01');

    // Also test search filter resetting page from Page 2 back to Page 1
    await user.selectOptions(
      screen.getByLabelText('Filter keywords by classification'),
      'all',
    );
    await user.click(screen.getByRole('button', { name: /Next/i }));
    await screen.findByText('ot term 31');
    await user.type(screen.getByLabelText('Search keywords'), 'ot term 02');
    await screen.findByText('ot term 02');
    expect(screen.queryByText('ot term 31')).not.toBeInTheDocument();

    // 3. Switching keyword pack to LinkedIn and back resets search & pagination to Page 1
    await user.click(screen.getByRole('button', { name: 'LinkedIn' }));
    await screen.findByText('li term 01');

    await user.click(screen.getByRole('button', { name: 'OfferToday' }));
    await screen.findByText('ot term 01');
    expect(screen.getByLabelText('Search keywords')).toHaveValue('');
  });

  it('auto-recovers CrawlRunsPanel from shrunk out-of-range Page 2 back to Page 1 and resets filters/focused run', async () => {
    const user = userEvent.setup({ delay: null });
    const onClearFocusedRun = vi.fn();
    let totalRuns = 20;
    const requestedTaskQueries: Array<{ page: string; status: string }> = [];

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/capabilities') {
        return jsonResponse({
          orchestration: {},
        });
      }
      if (url.pathname === '/api/crawl-jobs/tasks') {
        const pageParam = url.searchParams.get('page') ?? '1';
        const statusParam = url.searchParams.get('status') ?? 'all';
        requestedTaskQueries.push({ page: pageParam, status: statusParam });
        if (totalRuns === 20) {
          const items =
            pageParam === '2'
              ? makeCrawlTasks(5, 16)
              : makeCrawlTasks(15, 1);
          return jsonResponse({
            items,
            total: 20,
            page: Number(pageParam),
            page_size: 15,
          });
        }
        const items = pageParam === '2' ? [] : makeCrawlTasks(3, 1);
        return jsonResponse({
          items,
          total: 3,
          page: Number(pageParam),
          page_size: 15,
        });
      }
      if (url.pathname.startsWith('/api/crawl-jobs/tasks/')) {
        const id = url.pathname.split('/').pop() ?? 'crawl-run-1';
        return jsonResponse({
          run: {
            crawl_job_id: id,
            source_site: 'jobsdb',
            crawl_phase: 'listing',
            crawl_mode: 'headless',
            status: 'completed',
            persisted_status: 'completed',
          },
          actions: [],
        });
      }
      if (url.pathname.includes('/events')) {
        return jsonResponse({ total: 0, events: [] });
      }
      return jsonResponse({});
    });

    renderWithQuery(
      <CrawlRunsPanel
        focusedRunId="crawl-run-2"
        onClearFocusedRun={onClearFocusedRun}
      />,
    );

    await screen.findByText('Category 15');
    await user.click(screen.getByRole('button', { name: /Next/i }));
    await screen.findByText('Category 16');
    expect(onClearFocusedRun).toHaveBeenCalledTimes(1);

    // Simulate runs shrinking while operator is on Page 2, then trigger Refresh -> recovers to Page 1
    totalRuns = 3;
    await user.click(
      screen.getByRole('button', { name: 'Refresh crawl runs' }),
    );
    await screen.findByText('Category 3');
    expect(
      screen.queryByText('No crawl runs match the current filters.'),
    ).not.toBeInTheDocument();

    // Go back up to 20, paginate to Page 2, then verify status filter resets page to 1
    totalRuns = 20;
    await user.click(
      screen.getByRole('button', { name: 'Refresh crawl runs' }),
    );
    await screen.findByText('Page 1 of 2 (20 runs)');
    await user.click(screen.getByRole('button', { name: /Next/i }));
    await screen.findByText('Category 16');

    await user.selectOptions(
      screen.getByLabelText('Filter runs by status'),
      'failed',
    );
    await waitFor(() =>
      expect(requestedTaskQueries.at(-1)).toEqual({
        page: '1',
        status: 'failed',
      }),
    );
  });

  it('normalizes CollectionWorkspace invalid initialTab and fires onTabChange across transitions', async () => {
    const user = userEvent.setup({ delay: null });
    const onTabChange = vi.fn();

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/capabilities') {
        return jsonResponse({ orchestration: {} });
      }
      if (url.pathname === '/api/task-control-board') {
        return jsonResponse({ schedules: [], sources: [], summary: {} });
      }
      if (url.pathname === '/api/crawl-jobs/tasks') {
        return jsonResponse({ items: [], total: 0, page: 1, page_size: 15 });
      }
      if (url.pathname === '/api/offertoday-keyword-packs') {
        return jsonResponse({ items: [], enabled_counts: {} });
      }
      if (url.pathname === '/api/settings/scraper-pacing') {
        return jsonResponse({ sources: {}, global_browser_workers: 2 });
      }
      if (url.pathname === '/api/settings/proxy') {
        return jsonResponse({ sources: [] });
      }
      return jsonResponse({});
    });

    renderWithQuery(
      <CollectionWorkspace
        initialTab={'bogus-tab' as CollectionTab}
        onTabChange={onTabChange}
      />,
    );

    const automationsTab = screen.getByRole('tab', { name: 'Automations' });
    expect(automationsTab).toHaveAttribute('aria-selected', 'true');

    await user.click(screen.getByRole('tab', { name: 'Crawl Runs' }));
    expect(onTabChange).toHaveBeenCalledWith('runs');
    await screen.findByText('No crawl runs match the current filters.');

    await user.click(screen.getByRole('tab', { name: 'Keywords' }));
    expect(onTabChange).toHaveBeenCalledWith('keywords');
    await screen.findByText('No keywords match the current filter.');
  });

  it('resets cascading JobEnrichmentTab scope filters & stale preview counts, toggles run filters, and enforces LeadInboxTab dialog cancel/reset and pagination resets', async () => {
    const user = userEvent.setup({ delay: null });
    const runListQueries: Array<{ status: string | null; limit: string | null }> = [];
    const leadRequests: Array<{ status: string; page: string }> = [];
    let ingestShouldSkip = true;

    const leadA = {
      id: 'lead-a',
      title: 'Lead A Backend',
      company_name: 'Alpha Labs',
      country_code: 'HK',
      location: 'Central',
      salary_range: 'HKD 60,000',
      description: 'First lead summary',
      confidence: 0.92,
      status: 'pending_review',
      auto_promoted: false,
      hiring_contact_evidence: { application_cta: 'DM Alice' },
    };
    const leadB = {
      id: 'lead-b',
      title: 'Lead B Platform',
      company_name: 'Beta Corp',
      country_code: 'SG',
      location: 'One-North',
      salary_range: 'SGD 9,000',
      description: 'Second lead summary',
      confidence: 0.88,
      status: 'pending_review',
      auto_promoted: false,
      hiring_contact_evidence: { application_cta: 'Email Bob' },
    };

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method || 'GET').toUpperCase();

      if (url.pathname === '/api/ai/overview') {
        return jsonResponse({
          pending_jobs: 25,
          enriched_jobs: 100,
          active_runs: 0,
          failed_jobs: 1,
          failed_items: 1,
        });
      }
      if (url.pathname === '/api/ai/pending/filter-options') {
        return jsonResponse({
          sources: [
            {
              source_site: 'jobsdb',
              classifications: [
                {
                  id: 'cls-it',
                  name: 'Information Technology',
                  subclassification_options: [
                    { id: 'sub-be', name: 'Backend Engineering' },
                  ],
                },
                {
                  id: 'cls-fin',
                  name: 'Banking & Finance',
                  subclassification_options: [],
                },
              ],
            },
          ],
        });
      }
      if (url.pathname === '/api/ai/pending/preview' && method === 'POST') {
        return jsonResponse({
          effective_item_count: 12,
          matching_pending_count: 25,
          excluded_item_count: 0,
        });
      }
      if (url.pathname === '/api/ai/runs') {
        runListQueries.push({
          status: url.searchParams.get('status'),
          limit: url.searchParams.get('limit'),
        });
        return jsonResponse({
          runs: [
            {
              id: 'ai-run-1',
              status: 'completed_with_failures',
              execution_mode: 'interactive',
              created_at: '2026-12-10T01:00:00Z',
              total_items: 2,
              completed_items: 1,
              failed_items: 1,
              skipped_items: 0,
            },
          ],
        });
      }
      if (url.pathname === '/api/ai/runs/ai-run-1/items') {
        const status = url.searchParams.get('status');
        return jsonResponse({
          items:
            status === 'failed'
              ? [
                  {
                    id: 'item-fail',
                    position: 2,
                    job_id: 'job-err-1',
                    status: 'failed',
                    error_code: 'TIMEOUT',
                    error_message: 'Timed out',
                  },
                ]
              : [
                  {
                    id: 'item-ok',
                    position: 1,
                    job_id: 'job-ok-1',
                    status: 'completed',
                    error_code: null,
                    error_message: null,
                  },
                  {
                    id: 'item-fail',
                    position: 2,
                    job_id: 'job-err-1',
                    status: 'failed',
                    error_code: 'TIMEOUT',
                    error_message: 'Timed out',
                  },
                ],
        });
      }
      if (url.pathname === '/api/leads') {
        const status = url.searchParams.get('status') ?? 'pending_review';
        const page = url.searchParams.get('page') ?? '1';
        leadRequests.push({ status, page });
        if (status === 'pending_review') {
          return jsonResponse({
            items: [leadA, leadB],
            total: 25,
            page: Number(page),
            page_size: 20,
            counts_by_status: { pending_review: 25, promoted: 4, dismissed: 0 },
            auto_promote_high_confidence_leads: false,
          });
        }
        return jsonResponse({
          items: [],
          total: 4,
          page: Number(page),
          page_size: 20,
          counts_by_status: { pending_review: 25, promoted: 4, dismissed: 0 },
          auto_promote_high_confidence_leads: false,
        });
      }
      if (url.pathname === '/api/leads/lead-a/promote' && method === 'POST') {
        return jsonResponse(
          { detail: { message: 'Lead promotion failed transiently' } },
          409,
        );
      }
      if (url.pathname === '/api/leads/ingest-posts' && method === 'POST') {
        if (ingestShouldSkip) {
          return jsonResponse({
            ingested_count: 0,
            skipped: [{ url: 'manual://pasted', message: 'Post text could not be fetched' }],
          });
        }
        return jsonResponse({ ingested_count: 1, leads_created: 1, skipped: [] });
      }
      if (url.pathname === '/api/leads/browser-session') {
        return jsonResponse({
          status: 'browser_closed',
          available: false,
          ready_for_capture: false,
        });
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
          scroll_delay_max_s: 6.0,
          query_delay_min_s: 6.0,
          query_delay_max_s: 12.0,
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
      if (url.pathname === '/api/companies') {
        return jsonResponse({ items: [], total: 0 });
      }
      return jsonResponse({});
    });

    renderWithQuery(<AiLeadsWorkspace initialTab="jobs" />);

    // 1. Scope filter cascade & stale preview reset
    await screen.findByRole('option', { name: /JobsDB/i });
    await user.selectOptions(screen.getByLabelText('Source'), 'jobsdb');
    await user.selectOptions(screen.getByLabelText('Source Category'), 'cls-it');
    await user.selectOptions(screen.getByLabelText('Subcategory'), 'sub-be');
    await user.click(screen.getByRole('button', { name: /Preview Scope/i }));

    expect(
      await screen.findByText((_, el) =>
        el?.textContent === 'Preview: 12 eligible of 25 matching',
      ),
    ).toBeInTheDocument();

    // Changing Category clears Subcategory AND clears stale Preview text
    await user.selectOptions(screen.getByLabelText('Source Category'), 'cls-fin');
    expect(screen.getByLabelText('Subcategory')).toHaveValue('');
    expect(
      screen.queryByText(/eligible of 25 matching/i),
    ).not.toBeInTheDocument();

    // Re-preview then verify changing Job Limit clears stale Preview text too
    await user.click(screen.getByRole('button', { name: /Preview Scope/i }));
    await screen.findByText((_, el) =>
      el?.textContent === 'Preview: 12 eligible of 25 matching',
    );
    await user.clear(screen.getByLabelText('Job Limit'));
    await user.type(screen.getByLabelText('Job Limit'), '50');
    expect(
      screen.queryByText(/eligible of 25 matching/i),
    ).not.toBeInTheDocument();

    // 2. Run filter toggle With Failures <-> All Runs & RunItemsPanel Failed/All toggle
    await user.click(screen.getByRole('button', { name: 'With Failures' }));
    await waitFor(() =>
      expect(runListQueries.at(-1)).toEqual({
        status: 'failed,completed_with_failures',
        limit: '50',
      }),
    );
    await user.click(screen.getByRole('button', { name: 'All Runs' }));
    await waitFor(() =>
      expect(runListQueries.at(-1)).toEqual({ status: null, limit: '20' }),
    );

    await user.click(await screen.findByRole('button', { name: 'View Items' }));
    await screen.findByText('job-ok-1');
    await user.click(screen.getByRole('button', { name: 'Failed Items' }));
    await waitFor(() =>
      expect(screen.queryByText('job-ok-1')).not.toBeInTheDocument(),
    );
    expect(screen.getByText('job-err-1')).toBeInTheDocument();

    // 3. Switch to LinkedIn Lead Inbox: status filter resets page 2 -> page 1
    await user.click(screen.getByRole('tab', { name: /LinkedIn Lead Inbox/i }));
    await screen.findByText('Lead A Backend');
    await user.click(screen.getByRole('button', { name: /Next/i }));
    await waitFor(() =>
      expect(leadRequests.at(-1)).toEqual({
        status: 'pending_review',
        page: '2',
      }),
    );
    await user.click(screen.getByRole('button', { name: /Promoted/i }));
    await waitFor(() =>
      expect(leadRequests.at(-1)).toEqual({ status: 'promoted', page: '1' }),
    );

    // Return to Pending Review for dialog/sheet cancel & reset checks
    await user.click(screen.getByRole('button', { name: /Pending Review/i }));
    await screen.findByText('Lead A Backend');

    // 4. ImportPostDialog validation/skipped warning clears on Cancel + reopen, form resets on success
    await user.click(screen.getByRole('button', { name: /Import Post/i }));
    const importDialog = await screen.findByRole('dialog', {
      name: 'Import LinkedIn Hiring Post',
    });
    await user.click(
      within(importDialog).getByRole('button', {
        name: /Import & Extract Leads/i,
      }),
    );
    expect(
      await within(importDialog).findByText(
        'Provide a LinkedIn post URL or paste the hiring post text.',
      ),
    ).toBeInTheDocument();

    await user.type(
      within(importDialog).getByLabelText('Hiring Post Text (optional if URL is public)'),
      'Hiring Staff Engineer in HK',
    );
    await user.click(
      within(importDialog).getByRole('button', { name: 'Cancel' }),
    );
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
    );

    // Reopening clears stale validation error while preserving draft text
    await user.click(screen.getByRole('button', { name: /Import Post/i }));
    const reopenedImport = await screen.findByRole('dialog', {
      name: 'Import LinkedIn Hiring Post',
    });
    expect(
      within(reopenedImport).queryByRole('alert'),
    ).not.toBeInTheDocument();
    expect(
      within(reopenedImport).getByLabelText(
        'Hiring Post Text (optional if URL is public)',
      ),
    ).toHaveValue('Hiring Staff Engineer in HK');

    // Skipped response displays inline warning; successful ingest resets fields cleanly
    await user.click(
      within(reopenedImport).getByRole('button', {
        name: /Import & Extract Leads/i,
      }),
    );
    expect(
      await within(reopenedImport).findByText(
        'Post text could not be fetched',
      ),
    ).toBeInTheDocument();

    ingestShouldSkip = false;
    await user.click(
      within(reopenedImport).getByRole('button', {
        name: /Import & Extract Leads/i,
      }),
    );
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
    );
    await user.click(screen.getByRole('button', { name: /Import Post/i }));
    expect(
      screen.getByLabelText('Hiring Post Text (optional if URL is public)'),
    ).toHaveValue('');
    await user.click(screen.getByRole('button', { name: 'Cancel' }));

    // 5. LeadReviewSheet clears stale error on reopen and resets draft when switching leads
    const reviewButtons = screen.getAllByRole('button', {
      name: /Review & Match/i,
    });
    await user.click(reviewButtons[0]);
    const sheetA = await screen.findByRole('dialog', {
      name: 'Review & Promote Lead',
    });
    await user.clear(within(sheetA).getByLabelText('Role Title'));
    await user.type(
      within(sheetA).getByLabelText('Role Title'),
      'Edited Lead A Title',
    );
    await user.click(
      within(sheetA).getByRole('button', { name: /Promote to Jobs/i }),
    );
    expect(
      await within(sheetA).findByText('Lead promotion failed transiently'),
    ).toBeInTheDocument();

    await user.click(within(sheetA).getByRole('button', { name: 'Cancel' }));
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
    );

    // Reopen Lead A: promote error cleared; switching to Lead B resets draft completely
    await user.click(
      screen.getAllByRole('button', { name: /Review & Match/i })[0],
    );
    const reopenedA = await screen.findByRole('dialog', {
      name: 'Review & Promote Lead',
    });
    expect(within(reopenedA).queryByRole('alert')).not.toBeInTheDocument();
    await user.click(within(reopenedA).getByRole('button', { name: 'Cancel' }));

    await user.click(
      screen.getAllByRole('button', { name: /Review & Match/i })[1],
    );
    const sheetB = await screen.findByRole('dialog', {
      name: 'Review & Promote Lead',
    });
    expect(within(sheetB).getByLabelText('Role Title')).toHaveValue(
      'Lead B Platform',
    );
  });
});
