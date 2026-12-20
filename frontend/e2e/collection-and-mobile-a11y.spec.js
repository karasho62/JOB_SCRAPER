import { expect, test } from './runtimeGuards';

const HOST_HELPER_ORIGIN = 'http://127.0.0.1:47652';

async function installCollectionAndMobileMockApi(page) {
  let browserOpened = false;
  let globalBrowserBudget = 6;

  const pacingBySource = {
    jobsdb: {
      source_site: 'jobsdb',
      interval_min_seconds: 1.5,
      interval_max_seconds: 3.0,
      burst_size: 15,
      burst_pause_seconds: 30,
      listing_interval_min_seconds: 2.0,
      listing_interval_max_seconds: 4.0,
      listing_burst_size: 12,
      listing_burst_pause_seconds: 30,
      listing_concurrency: 2,
      detail_concurrency: 3,
      lightweight_page_mode: true,
    },
    offertoday: {
      source_site: 'offertoday',
      interval_min_seconds: 2.0,
      interval_max_seconds: 4.0,
      burst_size: 10,
      burst_pause_seconds: 30,
      listing_interval_min_seconds: 3.0,
      listing_interval_max_seconds: 5.0,
      listing_burst_size: 8,
      listing_burst_pause_seconds: 35,
      listing_concurrency: 1,
      detail_concurrency: 2,
      lightweight_page_mode: false,
    },
  };

  const industries = [
    {
      code: 'fintech_financial_services',
      name_en: 'FinTech & Financial Services',
      name_zh_hk: '金融科技與金融服務',
      level: 1,
      sort_order: 0,
      parent_code: null,
      children: [
        {
          code: 'fintech_payments',
          name_en: 'Digital Payments & Wallets',
          name_zh_hk: '電子支付與錢包',
          level: 2,
          parent_code: 'fintech_financial_services',
          sort_order: 0,
          children: [],
        },
      ],
    },
    {
      code: 'ai_data_cloud',
      name_en: 'AI, Data & Cloud',
      name_zh_hk: '人工智能、數據與雲端',
      level: 1,
      sort_order: 1,
      parent_code: null,
      children: [
        {
          code: 'ai_generative_ml',
          name_en: 'Artificial Intelligence & Machine Learning',
          name_zh_hk: '人工智能與機器學習',
          level: 2,
          parent_code: 'ai_data_cloud',
          sort_order: 0,
          children: [],
        },
      ],
    },
  ];

  const companies = [
    {
      id: '11111111-1111-4111-8111-111111111111',
      company_id: 'comp-fincore',
      name: 'FinCore Labs',
      canonical_employer_id: 'canon-fincore',
      canonical_employer_name: 'FinCore Labs',
      employer_kind: 'direct',
      employer_kind_override_by_operator: false,
      primary_industry_code: 'fintech_payments',
      primary_industry_label: 'Digital Payments & Wallets',
      primary_industry_label_zh_hk: '電子支付與錢包',
      industry_override_by_operator: false,
      ai_description: 'Mobile-checked financial technology employer in Hong Kong.',
      ai_description_updated_at: '2026-06-15T10:00:00Z',
      website: 'https://fincore.example.com',
      location: 'Central, Hong Kong',
      countries: ['HK'],
      source_site: 'jobsdb',
      grouped_sources: ['jobsdb'],
      job_count: 5,
      created_at: '2026-06-01T00:00:00Z',
      updated_at: '2026-06-15T10:00:00Z',
    },
  ];

  const recorded = {
    multiSourcePreviews: [],
    multiSourceDispatches: [],
    helperCalls: [],
    resumeRequests: [],
    budgetUpdates: [],
    balancedPresetAllCalls: 0,
    politePresetAllCalls: 0,
    classificationPatches: [],
  };

  await page.route(
    (url) =>
      url.origin === HOST_HELPER_ORIGIN ||
      url.pathname === '/api' ||
      url.pathname.startsWith('/api/'),
    async (route) => {
      const request = route.request();
      const url = new URL(request.url());
      const pathname = url.pathname;
      const method = request.method().toUpperCase();

      let body = {};
      const rawBody = request.postData();
      if (rawBody && rawBody.trim().startsWith('{')) {
        try {
          body = JSON.parse(rawBody);
        } catch {
          body = {};
        }
      }

      const fulfillJson = (payload, status = 200) =>
        route.fulfill({
          status,
          contentType: 'application/json',
          headers: { 'X-Request-ID': 'req-e2e-collection-mobile' },
          body: payload === null ? 'null' : JSON.stringify(payload),
        });

      // Local Host Manual Action Helper
      if (url.origin === HOST_HELPER_ORIGIN) {
        if (pathname === '/health' && method === 'GET') {
          return fulfillJson({
            status: 'ok',
            total_sessions: browserOpened ? 1 : 0,
            live_sessions: browserOpened ? 1 : 0,
            stale_sessions: 0,
          });
        }
        if (pathname === '/manual-actions/open-browser' && method === 'POST') {
          recorded.helperCalls.push({ action: 'open-browser', body });
          browserOpened = true;
          return fulfillJson({
            browser_channel: 'msedge',
            browser_profile_path: '/tmp/profile-jobsdb',
            blocked_url: 'https://hk.jobsdb.com/jobs',
            debug_port: 9222,
            status: 'live',
            requested_workers: 1,
            ready_workers: 1,
            sessions: [
              {
                worker_index: 1,
                browser_profile_path: '/tmp/profile-jobsdb',
                debug_port: 9222,
                status: 'live',
              },
            ],
          });
        }
        if (pathname === '/manual-actions/reuse-status' && method === 'POST') {
          recorded.helperCalls.push({ action: 'reuse-status', body });
          return fulfillJson({
            available: browserOpened,
            debug_port: 9222,
            requested_workers: 1,
            ready_workers: browserOpened ? 1 : 0,
            sessions: browserOpened
              ? [
                  {
                    worker_index: 1,
                    browser_profile_path: '/tmp/profile-jobsdb',
                    debug_port: 9222,
                    status: 'live',
                  },
                ]
              : [],
          });
        }
        if (
          pathname === '/manual-actions/close-profile-windows' &&
          method === 'POST'
        ) {
          recorded.helperCalls.push({ action: 'close-profile-windows', body });
          browserOpened = false;
          return fulfillJson({
            matched_processes: 1,
            closed_processes: 1,
          });
        }
      }

      if (pathname === '/api/capabilities' && method === 'GET') {
        return fulfillJson({
          search: {
            lexical: { available: true, reason: null },
            semantic: { available: true, reason: null },
            hybrid: { available: true, reason: null },
          },
          ai: {
            jobs: { available: true, is_ready: true },
            companies: {
              available: true,
              is_ready: true,
              web_search: { available: true, reason: null },
            },
          },
          orchestration: {
            enabled: true,
            available: true,
            running: true,
            status: 'healthy',
            ui_url: 'http://127.0.0.1:4200',
          },
        });
      }

      // Automations & Task Control Board
      if (pathname === '/api/task-control-board' && method === 'GET') {
        const selectedSource = url.searchParams.get('source_site') || 'jobsdb';
        return fulfillJson({
          selected_source: selectedSource,
          all_clear: false,
          refreshed_at: '2026-12-18T08:20:00Z',
          source_summaries: [
            {
              source_site: 'jobsdb',
              state: 'running',
              active_run_count: 1,
              attention_count: 1,
              upcoming_count: 1,
            },
            {
              source_site: 'offertoday',
              state: 'all_clear',
              active_run_count: 0,
              attention_count: 0,
              upcoming_count: 0,
            },
          ],
          needs_attention: [],
          active_runs: [],
          upcoming: [
            {
              automation_id: 'auto-1',
              name: 'Morning HK JobsDB Sweep',
              source_site: selectedSource,
              crawl_phase: 'listing',
              crawl_mode: 'headless',
              lifecycle_state: 'active',
              authored_scope: {
                source_site: selectedSource,
                mode: 'all',
                classification_ids: [],
              },
              resolved_scope_summary: {
                selected_classification_count: 2,
                query_target_count: 2,
              },
              schedule: {
                cron_expression: '0 4 * * *',
                human_summary: 'Every day at 04:00',
                timezone: 'Asia/Hong_Kong',
                next_run_at: '2026-12-19T04:00:00+08:00',
              },
              created_at: '2026-12-01T00:00:00Z',
              updated_at: '2026-12-18T00:00:00Z',
              actions: [
                { action: 'run_now', enabled: true },
                { action: 'pause', enabled: true },
              ],
            },
          ],
          archived_automations: [],
        });
      }

      if (pathname.startsWith('/api/source-classifications/') && method === 'GET') {
        const src = decodeURIComponent(pathname.split('/')[3] || 'jobsdb');
        return fulfillJson({
          source_site: src,
          classifications: [
            { id: `${src}:it`, label: 'Information Technology', native_id: 'it', active: true },
          ],
        });
      }

      // Multi-Source Launch
      if (
        pathname === '/api/dispatch-plans/multi-source/backlog-summary' &&
        method === 'GET'
      ) {
        return fulfillJson({
          global_browser_worker_budget: globalBrowserBudget,
          active_browser_workers: 2,
          queued_browser_workers: 0,
          sources: [
            {
              source_site: 'jobsdb',
              label: 'JobsDB',
              pending_detail_count: 120,
              has_active_detail_conflict: false,
              active_detail_crawl_job_id: null,
              active_run_count: 0,
              default_crawl_mode: 'headless',
              supported_crawl_modes: ['headless', 'headed'],
              default_max_pages: 3,
              listing_concurrency: 2,
              detail_concurrency: 3,
              lightweight_page_mode: true,
              is_browser_backed: true,
            },
            {
              source_site: 'offertoday',
              label: 'OfferToday',
              pending_detail_count: 30,
              has_active_detail_conflict: false,
              active_detail_crawl_job_id: null,
              active_run_count: 0,
              default_crawl_mode: 'headless',
              supported_crawl_modes: ['headless', 'headed'],
              default_max_pages: 3,
              listing_concurrency: 1,
              detail_concurrency: 2,
              lightweight_page_mode: false,
              is_browser_backed: true,
            },
          ],
        });
      }

      if (
        pathname === '/api/dispatch-plans/multi-source/preview' &&
        method === 'POST'
      ) {
        recorded.multiSourcePreviews.push(body);
        const rows = (body.sources || []).map((spec) => {
          const isJobsDb = spec.source_site === 'jobsdb';
          return {
            source_site: spec.source_site,
            crawl_phase: 'detail',
            crawl_mode: spec.crawl_mode || 'headless',
            status: 'ready',
            reason: null,
            backlog_eligible_count: isJobsDb ? 120 : 30,
            selected_target_count: isJobsDb ? 120 : 30,
            detail_run_cap: spec.detail_run_cap ?? null,
            max_pages: null,
            listing_concurrency: isJobsDb ? 2 : 1,
            detail_concurrency: isJobsDb ? 3 : 2,
            lightweight_page_mode: isJobsDb,
            is_browser_backed: true,
            browser_slots_requested: isJobsDb ? 3 : 2,
            plan_id: `ms-plan-${spec.source_site}`,
            plan_fingerprint: `ms-fp-${spec.source_site}`,
            confirmation_token: `ms-token-${spec.source_site}`,
            expires_at: new Date(Date.now() + 900_000).toISOString(),
          };
        });
        return fulfillJson({
          phase: body.phase || 'detail',
          global_browser_worker_budget: globalBrowserBudget,
          active_browser_workers: 2,
          queued_browser_workers: 0,
          total_browser_slots_requested: rows.reduce(
            (sum, row) => sum + row.browser_slots_requested,
            0,
          ),
          ready_count: rows.length,
          skipped_count: 0,
          rows,
        });
      }

      if (
        pathname === '/api/dispatch-plans/multi-source/dispatch' &&
        method === 'POST'
      ) {
        recorded.multiSourceDispatches.push(body);
        const results = (body.items || []).map((item) => ({
          source_site: item.source_site,
          plan_id: item.plan_id,
          status: 'dispatched',
          crawl_job_id: item.source_site === 'jobsdb' ? 'run-manual-1' : 'run-ot-1',
          reason: null,
        }));
        return fulfillJson({
          dispatched_count: results.length,
          unconfirmed_count: 0,
          skipped_count: 0,
          failed_count: 0,
          results,
        });
      }

      // Crawl Runs & Manual Action Inspector
      const manualTaskSummary = {
        crawl_job_id: 'run-manual-1',
        source_site: 'jobsdb',
        crawl_phase: 'detail',
        crawl_mode: 'headed',
        status: 'manual_action_required',
        persisted_status: 'manual_action_required',
        updated_at: '2026-12-18T08:15:00Z',
        queued_at: '2026-12-18T08:05:00Z',
        dispatch_plan_id: 'dp-jobsdb-002',
        dispatch_plan_fingerprint: 'fp-jobsdb-002',
        prefect_flow_run_id: 'flow-run-manual-999',
        listing_completed: false,
        listing_partial: false,
        listing_condition_count: 0,
        listing_natural_condition_count: 0,
        listing_capped_condition_count: 0,
      };

      if (pathname === '/api/crawl-jobs/tasks' && method === 'GET') {
        const statusFilter = url.searchParams.get('status');
        const items =
          statusFilter && statusFilter !== 'manual_action_required'
            ? []
            : [manualTaskSummary];
        return fulfillJson({
          items,
          total: items.length,
          page: 1,
          page_size: 15,
          time_range: 'all',
          refreshed_at: '2026-12-18T08:20:00Z',
        });
      }

      if (pathname === '/api/crawl-jobs/run-manual-1/resume' && method === 'POST') {
        recorded.resumeRequests.push(body);
        return fulfillJson({ ...manualTaskSummary, status: 'queued', persisted_status: 'queued' });
      }

      if (pathname === '/api/crawl-jobs/tasks/run-manual-1' && method === 'GET') {
        return fulfillJson({
          persisted_status: 'manual_action_required',
          queued_at: '2026-12-18T08:05:00Z',
          started_at: '2026-12-18T08:06:00Z',
          updated_at: '2026-12-18T08:15:00Z',
          detail_concurrency: 1,
          lightweight_page_mode: false,
          manual_action_guidance: {
            source_site: 'jobsdb',
            source_hold_owner: 'run-manual-1',
            event_sequence: 13,
            deferred_schedules: 2,
            pause_kind: 'verification',
            message: 'Complete Cloudflare verification in browser window.',
            instructions: [
              'Open the active browser window and clear verification.',
              'Click Resume once the job listing page renders.',
            ],
            resume_supported: true,
            resume_strategies: ['fresh_profile', 'reuse_open_browser'],
            reset_supported: true,
            profile_scope: 'fresh',
            worker_count: 1,
          },
          actions: [
            { action: 'cancel', enabled: true },
            { action: 'resume_manual_action', enabled: true },
            { action: 'reset_browser_profile', enabled: true },
          ],
          run: {
            ...manualTaskSummary,
            trigger_kind: 'one_off',
            authority: {
              authority_kind: 'dispatch_plan',
              dispatch_plan_id: 'dp-jobsdb-002',
              dispatch_plan_fingerprint: 'fp-jobsdb-002',
              plan_state: 'consumed',
              authored_scope: {
                source_site: 'jobsdb',
                mode: 'all',
                classification_ids: [],
              },
              readiness: {
                status: 'ready',
                checked_at: '2026-12-18T08:05:00Z',
              },
              resolved_scope: {
                source_site: 'jobsdb',
                authored_scope: {
                  source_site: 'jobsdb',
                  mode: 'all',
                  classification_ids: [],
                },
                classification_expansion_hash: 'eh2',
                query_target_count: 5,
                query_targets: [],
                selected_classifications: [],
              },
            },
          },
          latest_event_sequence: 1,
        });
      }

      if (pathname === '/api/crawl-jobs/run-manual-1/events' && method === 'GET') {
        return fulfillJson({
          crawl_job_id: 'run-manual-1',
          events: [],
          latest_sequence: 1,
        });
      }

      if (pathname === '/api/crawl-jobs/run-manual-1' && method === 'GET') {
        return fulfillJson({
          crawl_job_id: 'run-manual-1',
          events: [],
          latest_sequence: 1,
        });
      }

      // Scraper Pacing & Worker Budget
      if (pathname === '/api/settings/scraper-pacing' && method === 'GET') {
        return fulfillJson({
          items: Object.values(pacingBySource),
          global_browser_worker_budget: globalBrowserBudget,
          active_browser_workers: 2,
          queued_browser_workers: 0,
          active_detail_task_count: 1,
        });
      }

      if (
        pathname === '/api/settings/scraper-pacing/browser-budget' &&
        method === 'PUT'
      ) {
        recorded.budgetUpdates.push(body);
        globalBrowserBudget = Number(body.global_browser_worker_budget) || 6;
        return fulfillJson({
          global_browser_worker_budget: globalBrowserBudget,
          active_browser_workers: 2,
          queued_browser_workers: 0,
        });
      }

      if (
        pathname === '/api/settings/scraper-pacing/balanced-preset' &&
        method === 'POST'
      ) {
        recorded.balancedPresetAllCalls += 1;
        return fulfillJson({
          items: Object.values(pacingBySource),
          global_browser_worker_budget: globalBrowserBudget,
        });
      }

      if (
        pathname === '/api/settings/scraper-pacing/polite-preset' &&
        method === 'POST'
      ) {
        recorded.politePresetAllCalls += 1;
        return fulfillJson({
          items: Object.values(pacingBySource),
          global_browser_worker_budget: globalBrowserBudget,
        });
      }

      if (pathname === '/api/settings/proxy-policy' && method === 'GET') {
        return fulfillJson({
          residential_gateway_configured: true,
          sticky_ttl_minutes: 25,
          quarantine_minutes_challenge: 30,
          quarantine_minutes_network: 10,
          sources: {},
        });
      }

      // Overview endpoints for Mobile 375x812 check
      if (pathname === '/api/stats/overview' && method === 'GET') {
        return fulfillJson({
          total_jobs: 1420,
          active_jobs: 1420,
          total_companies: 260,
          jobs_last_24h: 35,
          jobs_last_7d: 180,
          by_source: [
            { source_site: 'jobsdb', count: 820 },
            { source_site: 'jobstreet_sg', count: 400 },
            { source_site: 'ctgoodjobs', count: 200 },
          ],
        });
      }

      if (pathname === '/api/ai/overview' && method === 'GET') {
        return fulfillJson({
          total_jobs: 1420,
          pending_jobs: 170,
          enriched_jobs: 1250,
          running_runs: 0,
          active_runs: 0,
          failed_jobs: 0,
          failed_items: 0,
        });
      }

      if (pathname === '/api/stats/skills' && method === 'GET') {
        return fulfillJson({
          skills: [
            { code: 'python', label: 'Python', count: 510 },
            { code: 'typescript', label: 'TypeScript', count: 420 },
            { code: 'distributed_systems', label: 'Distributed Systems Architecture & SRE', count: 290 },
          ],
        });
      }

      if (pathname === '/api/jobs/search/facets' && method === 'POST') {
        return fulfillJson({
          sources: [
            { id: 'jobsdb', label: 'JobsDB', count: 820, is_selectable: true, order: 0 },
            { id: 'jobstreet_sg', label: 'JobStreet SG', count: 400, is_selectable: true, order: 1 },
          ],
          countries: [
            { id: 'HK', label: 'Hong Kong', count: 1020, is_selectable: true, order: 0 },
            { id: 'SG', label: 'Singapore', count: 400, is_selectable: true, order: 1 },
          ],
        });
      }

      if (pathname === '/api/leads' && method === 'GET') {
        return fulfillJson({
          items: [],
          total: 0,
          page: 1,
          page_size: 20,
          counts_by_status: { pending_review: 0, promoted: 0, dismissed: 0 },
          auto_promote_high_confidence_leads: false,
        });
      }

      // Companies endpoints for Mobile 375x812 EmployerDetailSheet check
      if (pathname === '/api/companies/industries' && method === 'GET') {
        return fulfillJson({ industries });
      }

      if (pathname === '/api/companies/enrichment-runs/current' && method === 'GET') {
        return fulfillJson(null);
      }

      if (pathname === '/api/companies' && method === 'GET') {
        return fulfillJson({
          items: companies,
          total: companies.length,
          page: 1,
          page_size: 25,
          total_pages: 1,
        });
      }

      const companyDetailMatch = pathname.match(/^\/api\/companies\/([^/]+)$/);
      if (companyDetailMatch && method === 'GET') {
        const found = companies.find(
          (c) => c.id === decodeURIComponent(companyDetailMatch[1]),
        );
        return found ? fulfillJson(found) : fulfillJson({ detail: 'Not found' }, 404);
      }

      const classificationMatch = pathname.match(
        /^\/api\/companies\/([^/]+)\/classification$/,
      );
      if (classificationMatch && method === 'PATCH') {
        const id = decodeURIComponent(classificationMatch[1]);
        recorded.classificationPatches.push({ id, body });
        const found = companies.find((c) => c.id === id);
        if (!found) return fulfillJson({ detail: 'Not found' }, 404);
        if (body.primary_industry_code !== undefined) {
          found.primary_industry_code = body.primary_industry_code;
          found.primary_industry_label = 'Artificial Intelligence & Machine Learning';
          found.primary_industry_label_zh_hk = '人工智能與機器學習';
          found.industry_override_by_operator = true;
        }
        found.updated_at = '2026-06-18T10:30:00Z';
        return fulfillJson(found);
      }

      return fulfillJson(
        { detail: `Unhandled mocked API route: ${method} ${pathname}` },
        404,
      );
    },
  );

  return { recorded };
}

test.describe('Collection Launch/Helper/Pacing & Mobile 375x812 A11y E2E', () => {
  test('Collection: Multi-Source Launch preview/dispatch, Host Helper verification controls, and Pacing worker budget & presets', async ({
    page,
  }) => {
    const { recorded } = await installCollectionAndMobileMockApi(page);
    await page.goto('/#/collection');

    // 1. Multi-Source Launch: open dialog, select JobsDB + OfferToday, preview, dispatch
    await page.getByRole('button', { name: 'Multi-Source Launch' }).click();
    const launchDialog = page.getByRole('dialog', { name: 'Multi-Source Launch' });
    await expect(launchDialog).toBeVisible();

    await launchDialog.getByLabel('Select JobsDB').check();
    await launchDialog.getByLabel('Select OfferToday').check();
    await launchDialog.getByRole('button', { name: 'Preview Launch Plans' }).click();

    await expect.poll(() => recorded.multiSourcePreviews.length).toBe(1);
    const previewRegion = launchDialog.getByRole('region', {
      name: 'Multi-Source Launch Preview Results',
    });
    await expect(previewRegion).toBeVisible();
    await expect(previewRegion.getByText('Ready', { exact: true })).toHaveCount(
      2,
    );

    await launchDialog.getByRole('button', { name: 'Dispatch Ready Plans' }).click();
    await expect.poll(() => recorded.multiSourceDispatches.length).toBe(1);
    await expect(
      launchDialog.getByText('Multi-Source Launch Dispatch Summary'),
    ).toBeVisible();
    await expect(launchDialog.getByText('Dispatched: 2')).toBeVisible();

    await launchDialog.getByRole('button', { name: 'Close' }).first().click();

    // 2. Crawl Runs & Host Helper Verification Controls
    await page.getByRole('tab', { name: 'Crawl Runs' }).click();
    await page.getByRole('button', { name: /JobsDB.*Manual Action/i }).click();

    await expect(
      page.getByRole('button', { name: 'Open Verification Browser' }),
    ).toBeEnabled();
    await page.getByRole('button', { name: 'Open Verification Browser' }).click();
    await expect
      .poll(() => recorded.helperCalls.some((c) => c.action === 'open-browser'))
      .toBe(true);
    await expect(
      page.getByText(
        'Verification browser opened — complete verification in the browser window, then click Resume.',
      ),
    ).toBeVisible();

    await page.getByRole('button', { name: 'Verify Browser Ready' }).click();
    await expect
      .poll(() => recorded.helperCalls.some((c) => c.action === 'reuse-status'))
      .toBe(true);
    await expect(
      page.getByText(
        'Verification browser session is live and ready to reuse (port 9222).',
      ),
    ).toBeVisible();

    await page.getByRole('button', { name: 'Close Browser Windows' }).click();
    await expect
      .poll(() =>
        recorded.helperCalls.some((c) => c.action === 'close-profile-windows'),
      )
      .toBe(true);
    await expect(
      page.getByText(/Closed 1 automation browser/i),
    ).toBeVisible();

    // 3. Pacing & Proxy: Global Browser Worker Budget + Balanced / Polite Presets
    await page.getByRole('tab', { name: 'Pacing & Proxy' }).click();
    const budgetInput = page.getByLabel('Global Browser Worker Budget', {
      exact: true,
    });
    await budgetInput.fill('8');
    await page
      .getByRole('button', { name: 'Save Global Browser Worker Budget' })
      .click();
    await expect.poll(() => recorded.budgetUpdates.length).toBe(1);
    expect(recorded.budgetUpdates[0]).toEqual({ global_browser_worker_budget: 8 });
    await expect(
      page.getByText(
        'Global Browser Worker Budget saved (8 max concurrent browser workers).',
      ),
    ).toBeVisible();
    await expect(page.getByText('Active: 2 / 8')).toBeVisible();

    await page
      .getByRole('button', { name: 'Apply Balanced Preset (All Sources)' })
      .click();
    await expect.poll(() => recorded.balancedPresetAllCalls).toBe(1);
    await expect(
      page.getByText('Balanced throughput preset applied.'),
    ).toBeVisible();

    await page
      .getByRole('button', { name: 'Apply Polite Preset (All Sources)' })
      .click();
    await expect.poll(() => recorded.politePresetAllCalls).toBe(1);
    await expect(
      page.getByText('Polite anti-rate-limit preset applied.'),
    ).toBeVisible();
  });

  test('Mobile 375x812: Overview, AppSidebar drawer Escape/navigation, and Companies EmployerDetailSheet fit cleanly', async ({
    page,
  }) => {
    await page.setViewportSize({ width: 375, height: 812 });
    const { recorded } = await installCollectionAndMobileMockApi(page);
    await page.goto('/#/overview');

    // 1. Overview mobile fit without horizontal overflow
    await expect(page.getByText('Published Jobs')).toBeVisible();
    await expect(page.getByText('Top Skills')).toBeVisible();
    await expect(page.getByText('Jobs by Source')).toBeVisible();
    const overviewOverflow = await page.evaluate(
      () => document.documentElement.scrollWidth - document.documentElement.clientWidth,
    );
    expect(overviewOverflow).toBeLessThanOrEqual(1);

    // 2. AppSidebar mobile drawer open -> Escape close -> reopen & navigate to Companies
    const openMenuBtn = page.getByRole('button', {
      name: 'Open navigation menu',
    });
    await openMenuBtn.click();
    const navDialog = page.getByRole('dialog', { name: 'Navigation menu' });
    await expect(navDialog).toBeVisible();
    await page.keyboard.press('Escape');
    await expect(navDialog).toBeHidden();

    await openMenuBtn.click();
    await expect(navDialog).toBeVisible();
    await navDialog.getByRole('link', { name: 'Companies' }).click();
    await expect(page).toHaveURL(/#\/companies/);
    await expect(navDialog).toBeHidden();

    // 3. Companies mobile viewport + EmployerDetailSheet fit & save
    const companiesOverflow = await page.evaluate(
      () => document.documentElement.scrollWidth - document.documentElement.clientWidth,
    );
    expect(companiesOverflow).toBeLessThanOrEqual(1);

    await page.getByRole('button', { name: 'FinCore Labs' }).click();
    const detailDialog = page.getByRole('dialog', { name: 'FinCore Labs' });
    await expect(detailDialog).toBeVisible();
    await expect(
      detailDialog.getByText('Mobile-checked financial technology employer in Hong Kong.'),
    ).toBeVisible();

    const dialogBounds = await detailDialog.boundingBox();
    expect(dialogBounds).not.toBeNull();
    expect(dialogBounds.width).toBeLessThanOrEqual(375);

    await detailDialog
      .locator('#employer-detail-industry-l1')
      .selectOption('ai_data_cloud');
    await detailDialog
      .locator('#employer-detail-industry-l2')
      .selectOption('ai_generative_ml');
    await detailDialog.getByRole('button', { name: 'Save Classification' }).click();

    await expect.poll(() => recorded.classificationPatches.length).toBe(1);
    await expect(detailDialog.getByText('Classification saved')).toBeVisible();
  });
});

test('A double click resumes the original source hold once with its event and verified browser', async ({ page }) => {
  const { recorded } = await installCollectionAndMobileMockApi(page);
  await page.goto('/#/collection');
  await page.getByRole('tab', { name: 'Crawl Runs' }).click();
  await page.getByRole('button', { name: /JobsDB.*Manual Action/i }).click();
  await expect(page.getByText(/Checkpoints do not expire.*once each: 2/)).toBeVisible();
  await page.getByRole('button', { name: 'Open Verification Browser' }).click();
  await expect(page.getByLabel('Resume Strategy')).toHaveValue('reuse_open_browser');
  await page.getByRole('button', { name: 'Verify Browser Ready' }).click();
  await expect(page.getByText(/session is live and ready to reuse/)).toBeVisible();
  const resume = page.getByRole('button', { name: 'Resume with Strategy' });
  await expect(resume).toBeEnabled();
  await resume.evaluate((button) => {
    button.click();
    button.click();
  });
  await expect(page.getByText('Run resume requested.')).toBeVisible();
  expect(recorded.resumeRequests).toEqual([{ strategy: 'reuse_open_browser', expected_event_sequence: 13 }]);
  expect(recorded.helperCalls.filter((call) => call.action === 'open-browser')).toHaveLength(1);
});
