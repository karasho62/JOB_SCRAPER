import { expect, test } from './runtimeGuards';

async function installWave8gMockApi(page, options = {}) {
  let remainingSettingsFailures = options.failSettingsGetCount ?? 0;
  let remainingOverviewFailures = options.failOverviewGetCount ?? 0;
  let failNextCancel = Boolean(options.failFirstCancel);
  let failNextAiTest = Boolean(options.failFirstAiTest);
  let proxyPolicyNotFound = Boolean(options.proxyPolicyNotFound);
  let alertState = options.alertState ?? 'clean';

  let aiConfig = {
    llm_provider: 'anthropic',
    company_llm_provider: 'gemini',
    ai_enrichment_run_concurrency: 5,
    company_ai_enrichment_run_concurrency: 3,
    auto_promote_high_confidence_leads: false,
    anthropic: {
      model: 'claude-sonnet-4-5',
      base_url: 'https://api.anthropic.com',
      has_api_key: true,
      api_key_preview: 'sk-a••••1234',
      api_key_unreadable: false,
    },
    custom: {
      model: '',
      base_url: '',
      api_format: 'openai_chat_completions',
      has_api_key: false,
      api_key_preview: null,
      api_key_unreadable: false,
    },
    company_gemini: {
      model: 'gemini-2.5-flash',
      has_api_key: true,
      api_key_preview: 'AIza••••9876',
      api_key_unreadable: false,
    },
  };

  let crawlTasks = [
    {
      crawl_job_id: 'run-jobsdb-active-1',
      source_site: 'jobsdb',
      crawl_phase: 'detail',
      crawl_mode: 'headed',
      status: 'running',
      persisted_status: 'running',
      updated_at: '2026-06-18T09:00:00Z',
      listing_completed: true,
      listing_partial: false,
      listing_condition_count: 1,
      listing_natural_condition_count: 1,
      listing_capped_condition_count: 0,
      actions: [{ action: 'cancel', enabled: true }],
      authority: {
        authority_kind: 'dispatch_plan',
        dispatch_plan_id: 'dp-run-1',
        dispatch_plan_fingerprint: 'fp-run-1',
        plan_state: 'consumed',
        authored_scope: {
          source_site: 'jobsdb',
          mode: 'all',
          classification_ids: [],
        },
        readiness: {
          status: 'ready',
          checked_at: '2026-06-18T09:00:00Z',
        },
        resolved_scope: {
          source_site: 'jobsdb',
          authored_scope: {
            source_site: 'jobsdb',
            mode: 'all',
            classification_ids: [],
          },
          classification_expansion_hash: 'eh-run-1',
          query_target_count: 1,
          query_targets: [],
          selected_classifications: [],
        },
      },
    },
    {
      crawl_job_id: 'run-mp-done-2',
      source_site: 'michael_page',
      crawl_phase: 'listing',
      crawl_mode: 'http',
      status: 'completed',
      persisted_status: 'completed',
      updated_at: '2026-06-18T08:30:00Z',
      listing_completed: true,
      listing_partial: false,
      listing_condition_count: 1,
      listing_natural_condition_count: 1,
      listing_capped_condition_count: 0,
      actions: [],
      authority: {
        authority_kind: 'dispatch_plan',
        dispatch_plan_id: 'dp-run-2',
        dispatch_plan_fingerprint: 'fp-run-2',
        plan_state: 'consumed',
        authored_scope: {
          source_site: 'michael_page',
          mode: 'all',
          classification_ids: [],
        },
        readiness: {
          status: 'ready',
          checked_at: '2026-06-18T08:30:00Z',
        },
        resolved_scope: {
          source_site: 'michael_page',
          authored_scope: {
            source_site: 'michael_page',
            mode: 'all',
            classification_ids: [],
          },
          classification_expansion_hash: 'eh-run-2',
          query_target_count: 1,
          query_targets: [],
          selected_classifications: [],
        },
      },
    },
  ];

  let keywords = [
    {
      id: 'kw-1',
      classification_id: 'offertoday:it',
      classification_label: 'Information Technology',
      keyword: 'cloud engineer',
      normalized_keyword: 'cloud engineer',
      enabled: true,
      notes: 'Primary infra search',
      last_new_job_ids: 14,
      last_duplicate_rate: 0.15,
      last_run_at: '2026-06-18T07:00:00Z',
      updated_at: '2026-06-18T07:00:00Z',
    },
  ];

  const proxyPolicy = {
    residential_gateway_configured: true,
    sticky_ttl_minutes: 25,
    quarantine_minutes_challenge: 30,
    quarantine_minutes_network: 10,
    sources: {
      jobsdb: {
        source_site: 'jobsdb',
        mode: 'sticky_session',
        allowed_modes: ['direct', 'sticky_session'],
        configured: true,
        endpoint: 'http://gw.proxy.local:8080',
        active_lease_count: 2,
        quarantined_lease_count: 0,
        quarantined_total: 1,
      },
      offertoday: {
        source_site: 'offertoday',
        mode: 'direct_or_static_only',
        allowed_modes: ['direct', 'direct_or_static_only'],
        configured: false,
        rotating_pool_forbidden: true,
        endpoint: null,
        active_lease_count: 0,
        quarantined_lease_count: 0,
        quarantined_total: 0,
      },
      cyberport: {
        source_site: 'cyberport',
        mode: 'rotating_request',
        allowed_modes: ['direct', 'rotating_request'],
        configured: true,
        endpoint: 'http://gw.proxy.local:8080',
        active_lease_count: 3,
        quarantined_lease_count: 0,
        quarantined_total: 0,
      },
    },
  };

  const recorded = {
    settingsPuts: [],
    cancelCalls: [],
    keywordPosts: [],
    keywordPatches: [],
    keywordDeletes: [],
  };

  const buildAiSettingsResponse = () => ({
    persisted_config: aiConfig,
    effective_config: aiConfig,
    runtime_status: {
      is_ready: true,
      requires_test: false,
      provider: aiConfig.llm_provider,
      model: aiConfig[aiConfig.llm_provider]?.model || aiConfig.anthropic.model,
    },
    company_runtime_status: {
      is_ready: true,
      requires_test: false,
      provider: aiConfig.company_llm_provider,
      model: aiConfig.company_gemini.model,
      web_search: { available: true, reason: null, last_test_status: 'passed' },
    },
  });

  await page.route(
    (url) => url.pathname === '/api' || url.pathname.startsWith('/api/'),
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

      const fulfillJson = (payload, status = 200, extraHeaders = {}) =>
        route.fulfill({
          status,
          contentType: 'application/json',
          headers: {
            'X-Request-ID': 'req-e2e-wave8g',
            ...extraHeaders,
          },
          body: payload === null ? 'null' : JSON.stringify(payload),
        });

      if (pathname === '/api/capabilities' && method === 'GET') {
        return fulfillJson({
          search: {
            lexical: { available: true, reason: null },
            semantic: { available: true, reason: null },
            hybrid: { available: true, reason: null },
            meilisearch: {
              enabled: true,
              available: true,
              status: 'healthy',
            },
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
            ui_url: 'http://127.0.0.1:4200/',
            work_pools: [
              { name: 'default-pool', status: 'ready' },
              { name: 'crawler-pool', status: 'ready' },
            ],
          },
          proxy_policy: proxyPolicy,
        });
      }

      // Settings endpoints
      if (pathname === '/api/settings/ai' && method === 'GET') {
        if (remainingSettingsFailures > 0) {
          remainingSettingsFailures -= 1;
          return fulfillJson(
            { detail: 'Settings service temporarily unavailable' },
            503,
            { 'X-Request-ID': 'req-settings-503' },
          );
        }
        return fulfillJson(buildAiSettingsResponse());
      }

      if (pathname === '/api/settings/ai' && method === 'PUT') {
        recorded.settingsPuts.push(body);
        if (typeof body.llm_provider === 'string') {
          aiConfig = {
            ...aiConfig,
            llm_provider: body.llm_provider,
            ai_enrichment_run_concurrency:
              body.ai_enrichment_run_concurrency ??
              aiConfig.ai_enrichment_run_concurrency,
            custom: {
              ...aiConfig.custom,
              model: body.custom_model ?? aiConfig.custom.model,
              base_url: body.custom_base_url ?? aiConfig.custom.base_url,
              api_format: body.custom_api_format ?? aiConfig.custom.api_format,
              has_api_key: Boolean(body.custom_api_key || aiConfig.custom.has_api_key),
              api_key_preview: body.custom_api_key
                ? 'sk-c••••9999'
                : aiConfig.custom.api_key_preview,
            },
          };
        }
        return fulfillJson(buildAiSettingsResponse());
      }

      if (pathname === '/api/settings/ai/test' && method === 'POST') {
        if (failNextAiTest) {
          failNextAiTest = false;
          return fulfillJson(
            { detail: 'Invalid custom_base_url for custom provider' },
            422,
          );
        }
        return fulfillJson({
          ok: true,
          scope: body.scope || 'jobs',
          provider: body.profile?.llm_provider || 'custom',
          model: body.profile?.custom_model || 'gpt-4o-mini',
          latency_ms: 41,
        });
      }

      if (pathname === '/api/settings/proxy-policy' && method === 'GET') {
        if (proxyPolicyNotFound) {
          return fulfillJson({ detail: 'Not Found' }, 404);
        }
        return fulfillJson(proxyPolicy);
      }

      // Overview endpoints
      if (pathname === '/api/stats/overview' && method === 'GET') {
        if (remainingOverviewFailures > 0) {
          remainingOverviewFailures -= 1;
          return fulfillJson(
            { detail: 'Overview metrics service temporarily unavailable' },
            503,
          );
        }
        return fulfillJson({
          total_jobs: 1420,
          enriched_jobs: 1180,
          eligible_enriched_jobs: 1180,
          ai_eligible_jobs: 1420,
          ineligible_jobs: 0,
          pending_enrichment: 240,
        });
      }

      if (pathname === '/api/ai/overview' && method === 'GET') {
        return fulfillJson({
          total_jobs: 1420,
          enriched_jobs: 1180,
          eligible_enriched_jobs: 1180,
          ai_eligible_jobs: 1420,
          ineligible_jobs: 0,
          pending_jobs: 240,
          manual_pending_jobs: 0,
          needs_job_description: 0,
          running_runs: 0,
          active_runs: 0,
          failed_jobs: 0,
          failed_items: 0,
          last_completed_run: null,
        });
      }

      if (pathname === '/api/stats/skills' && method === 'GET') {
        return fulfillJson({
          processed_total: 1420,
          matched_job_total: 1164,
          match_coverage: 82,
          skills: [
            {
              code: 'python',
              name: 'Python',
              category: 'Languages',
              count: 540,
              prevalence: 46.4,
            },
          ],
        });
      }

      if (pathname === '/api/jobs/search/facets' && method === 'POST') {
        return fulfillJson({
          sources: [
            { id: 'jobsdb', label: 'JobsDB', count: 2, is_selectable: true, order: 0 },
          ],
          countries: [
            { id: 'HK', label: 'Hong Kong', count: 2, is_selectable: true, order: 0 },
          ],
          employer_kinds: [],
          company_industries: [],
          employment_types: [],
          source_classifications: [],
        });
      }

      if (pathname === '/api/leads' && method === 'GET') {
        const pending = alertState === 'alerted' ? 2 : 0;
        return fulfillJson({
          items: [],
          total: pending,
          page: 1,
          page_size: 5,
          counts_by_status: { pending_review: pending, promoted: 0, dismissed: 0 },
          auto_promote_high_confidence_leads: false,
        });
      }

      if (pathname === '/api/leads/discovery/status' && method === 'GET') {
        return fulfillJson({ providers: [], browser_ready: false });
      }

      if (pathname === '/api/leads/providers' && method === 'GET') {
        return fulfillJson({ providers: [] });
      }

      if (pathname === '/api/leads/browser-session' && method === 'GET') {
        return fulfillJson({
          active: false,
          status: 'idle',
          connected: false,
          profile_dir: '',
        });
      }

      if (pathname === '/api/leads/capture-config' && method === 'GET') {
        return fulfillJson({
          configured: false,
          enabled: false,
          sources: [],
          watchlists: [],
        });
      }

      if (pathname === '/api/leads/capture-runs' && method === 'GET') {
        return fulfillJson({ runs: [] });
      }

      if (pathname === '/api/ai/pending/filter-options' && method === 'GET') {
        return fulfillJson({ sources: [] });
      }

      if (pathname === '/api/ai/runs' && method === 'GET') {
        return fulfillJson({ runs: [] });
      }

      // Collection endpoints
      if (pathname === '/api/crawl-jobs/tasks' && method === 'GET') {
        if (url.searchParams.get('status') === 'manual_action_required') {
          const items =
            alertState === 'alerted'
              ? [
                  {
                    ...crawlTasks[0],
                    crawl_job_id: 'run-manual-alert-1',
                    status: 'manual_action_required',
                    persisted_status: 'manual_action_required',
                  },
                ]
              : [];
          return fulfillJson({
            items,
            total: items.length,
            page: 1,
            page_size: 5,
            time_range: 'all',
            refreshed_at: '2026-06-18T09:05:00Z',
          });
        }

        const sourceFilter = url.searchParams.get('source_site');
        const filtered = sourceFilter
          ? crawlTasks.filter((t) => t.source_site === sourceFilter)
          : crawlTasks;
        return fulfillJson({
          items: filtered,
          total: filtered.length,
          page: 1,
          page_size: 20,
          time_range: url.searchParams.get('time_range') || '7d',
          refreshed_at: '2026-06-18T09:05:00Z',
        });
      }

      const taskDetailMatch = pathname.match(/^\/api\/crawl-jobs\/tasks\/([^/]+)$/);
      if (taskDetailMatch && method === 'GET') {
        const crawlJobId = decodeURIComponent(taskDetailMatch[1]);
        const task = crawlTasks.find((t) => t.crawl_job_id === crawlJobId);
        if (!task) {
          return fulfillJson({ detail: 'Crawl task not found' }, 404);
        }
        return fulfillJson({
          persisted_status: task.persisted_status,
          queued_at: '2026-06-18T08:55:00Z',
          started_at: '2026-06-18T08:56:00Z',
          updated_at: task.updated_at,
          detail_concurrency: 1,
          lightweight_page_mode: false,
          prefect_flow_run_id: `pf-${crawlJobId}`,
          prefect_ui_url: `http://127.0.0.1:4200/flow-runs/flow-run/pf-${crawlJobId}`,
          actions: task.actions,
          run: {
            ...task,
            trigger_kind: 'one_off',
          },
          latest_event_sequence: 1,
        });
      }

      const jobEventsMatch = pathname.match(/^\/api\/crawl-jobs\/([^/]+)\/events$/);
      if (jobEventsMatch && method === 'GET') {
        const crawlJobId = decodeURIComponent(jobEventsMatch[1]);
        return fulfillJson({
          crawl_job_id: crawlJobId,
          events: [],
          latest_sequence: 1,
        });
      }

      const jobMetaMatch = pathname.match(/^\/api\/crawl-jobs\/([^/]+)$/);
      if (jobMetaMatch && method === 'GET') {
        const crawlJobId = decodeURIComponent(jobMetaMatch[1]);
        const task = crawlTasks.find((t) => t.crawl_job_id === crawlJobId);
        return fulfillJson({
          crawl_job_id: crawlJobId,
          prefect_flow_run_id: `pf-${crawlJobId}`,
          prefect_ui_url: `http://127.0.0.1:4200/flow-runs/flow-run/pf-${crawlJobId}`,
          status: task?.status ?? 'running',
          events: [],
          latest_sequence: 1,
        });
      }

      const cancelMatch = pathname.match(/^\/api\/crawl-jobs\/([^/]+)\/cancel$/);
      if (cancelMatch && method === 'POST') {
        const crawlJobId = decodeURIComponent(cancelMatch[1]);
        recorded.cancelCalls.push(crawlJobId);
        if (failNextCancel) {
          failNextCancel = false;
          return fulfillJson({ detail: 'Run cancellation temporarily locked' }, 409);
        }
        crawlTasks = crawlTasks.map((t) =>
          t.crawl_job_id === crawlJobId
            ? {
                ...t,
                status: 'cancelled',
                persisted_status: 'cancelled',
                actions: [],
              }
            : t,
        );
        return fulfillJson({
          crawl_job_id: crawlJobId,
          status: 'cancelled',
          persisted_status: 'cancelled',
          cancelled: true,
        });
      }

      if (pathname === '/api/automations' && method === 'GET') {
        return fulfillJson({ items: [] });
      }

      if (pathname === '/api/scraper-pacing' && method === 'GET') {
        return fulfillJson({
          global_browser_worker_budget: 2,
          active_browser_workers: 0,
          sources: {},
        });
      }

      const clsSiteMatch = pathname.match(/^\/api\/source-classifications\/([^/]+)$/);
      if (clsSiteMatch && method === 'GET') {
        const sourceSite = decodeURIComponent(clsSiteMatch[1]);
        return fulfillJson({
          source_site: sourceSite,
          classifications: [
            {
              id: `${sourceSite}:it`,
              label: 'Information Technology',
              native_id: 'it',
              active: true,
            },
          ],
        });
      }

      if (pathname === '/api/offertoday-keyword-packs' && method === 'GET') {
        return fulfillJson({
          items: keywords,
          enabled_counts: {
            'offertoday:it': keywords.filter((k) => k.enabled).length,
          },
          catalog_fingerprint: 'fp-kw-1',
          catalog_updated_at: '2026-06-18T08:00:00Z',
        });
      }

      if (pathname === '/api/offertoday-keyword-packs/entries' && method === 'POST') {
        recorded.keywordPosts.push(body);
        const entry = {
          id: `kw-${keywords.length + 1}`,
          classification_id: body.classification_id || 'offertoday:it',
          classification_label: 'Information Technology',
          keyword: body.keyword,
          normalized_keyword: String(body.keyword || '').toLowerCase(),
          enabled: body.enabled ?? true,
          notes: body.notes ?? '',
          last_new_job_ids: 0,
          last_duplicate_rate: null,
          last_run_at: null,
          updated_at: '2026-06-18T09:10:00Z',
        };
        keywords = [...keywords, entry];
        return fulfillJson(
          {
            action: 'add',
            entry,
            mutation_hash: 'mh-1',
            enabled_counts: {
              'offertoday:it': keywords.filter((k) => k.enabled).length,
            },
            catalog_fingerprint: 'fp-kw-2',
          },
          201,
        );
      }

      const kwEntryMatch = pathname.match(
        /^\/api\/offertoday-keyword-packs\/entries\/([^/]+)$/,
      );
      if (kwEntryMatch && method === 'PATCH') {
        const entryId = decodeURIComponent(kwEntryMatch[1]);
        recorded.keywordPatches.push({ entryId, body });
        keywords = keywords.map((k) =>
          k.id === entryId
            ? {
                ...k,
                ...(typeof body.enabled === 'boolean' ? { enabled: body.enabled } : {}),
                ...(typeof body.keyword === 'string' ? { keyword: body.keyword } : {}),
                ...(typeof body.notes === 'string' ? { notes: body.notes } : {}),
              }
            : k,
        );
        const updated = keywords.find((k) => k.id === entryId) ?? null;
        return fulfillJson({
          action: 'update',
          entry: updated,
          mutation_hash: 'mh-2',
          enabled_counts: {
            'offertoday:it': keywords.filter((k) => k.enabled).length,
          },
          catalog_fingerprint: 'fp-kw-3',
        });
      }

      if (kwEntryMatch && method === 'DELETE') {
        const entryId = decodeURIComponent(kwEntryMatch[1]);
        recorded.keywordDeletes.push(entryId);
        const removed = keywords.find((k) => k.id === entryId) ?? null;
        keywords = keywords.filter((k) => k.id !== entryId);
        return fulfillJson({
          action: 'delete',
          entry: removed,
          mutation_hash: 'mh-3',
          enabled_counts: {
            'offertoday:it': keywords.filter((k) => k.enabled).length,
          },
          catalog_fingerprint: 'fp-kw-4',
        });
      }

      return fulfillJson(
        { detail: `Unhandled mocked API route: ${method} ${pathname}` },
        404,
      );
    },
  );

  return {
    recorded,
    setAlertState: (next) => {
      alertState = next;
    },
    setFailOverviewCount: (count) => {
      remainingOverviewFailures = count;
    },
  };
}

test.describe('Settings, Overview & Collection Recovery / Deep-Link / CRUD E2E', () => {
  test('Settings: 503 Retry recovery, Test Connection 422 preservation, Proxy Policy /api/capabilities fallback, and section redirects', async ({
    page,
  }) => {
    const { recorded } = await installWave8gMockApi(page, {
      failSettingsGetCount: 2,
      failFirstAiTest: true,
      proxyPolicyNotFound: true,
    });

    await page.goto('/#/settings');
    const errorAlert = page.getByRole('alert');
    await expect(errorAlert).toContainText(
      'Settings service temporarily unavailable',
    );
    await errorAlert.getByRole('button', { name: 'Retry' }).click();

    const jobsForm = page.getByRole('form', {
      name: 'Jobs AI Profile Configuration',
    });
    await expect(jobsForm).toBeVisible();

    await jobsForm.locator('#jobs-provider').selectOption('custom');
    await jobsForm.locator('#jobs-concurrency').fill('6');
    await jobsForm.locator('#jobs-model').fill('gpt-4o-mini');
    await jobsForm.locator('#jobs-base-url').fill('https://bad.invalid');
    await jobsForm.locator('#jobs-api-key').fill('sk-custom-secret');

    await jobsForm.getByRole('button', { name: 'Test Connection' }).click();
    await expect(
      jobsForm.getByRole('alert'),
    ).toContainText('Invalid custom_base_url for custom provider');
    await expect(jobsForm.locator('#jobs-model')).toHaveValue('gpt-4o-mini');
    await expect(jobsForm.locator('#jobs-api-key')).toHaveValue(
      'sk-custom-secret',
    );

    await jobsForm.locator('#jobs-base-url').fill('https://llm.internal/v1');
    await jobsForm.getByRole('button', { name: 'Save' }).click();
    await expect.poll(() => recorded.settingsPuts.length).toBe(1);
    await expect(
      jobsForm.getByText('Jobs AI Profile settings saved.'),
    ).toBeVisible();
    await expect(jobsForm.locator('#jobs-api-key')).toHaveValue('');
    await expect(jobsForm.locator('#jobs-model')).toHaveValue('gpt-4o-mini');

    // Proxy Policy 404 falls back cleanly onto /api/capabilities proxy_policy
    await page.getByRole('tab', { name: 'Proxy Policy' }).click();
    await expect(page.getByText('25 min')).toBeVisible();
    await expect(page.getByText('Sticky Session', { exact: true })).toBeVisible();
    await expect(page.getByText('JobsDB', { exact: true })).toBeVisible();

    // Deep-link section and legacy scraper-pacing redirect
    await page.goto('/#/settings?section=leads');
    await expect(
      page.getByRole('switch', { name: 'Auto-Promote High-Confidence Leads' }),
    ).toBeVisible();

    await page.goto('/#/settings?section=scraper-pacing');
    await expect(page).toHaveURL(/#\/collection\?tab=pacing/);
  });

  test('Overview: clean state hides alerts, 503 Retry recovery, singular/plural drill-downs, and 375x812 viewport fit', async ({
    page,
  }) => {
    const controller = await installWave8gMockApi(page, {
      alertState: 'clean',
    });

    await page.goto('/#/overview');
    await expect(page.getByText('1,420')).toBeVisible();
    await expect(page.getByText('1,180')).toBeVisible();
    await expect(page.getByText('82%')).toBeVisible();
    await expect(
      page.getByRole('region', { name: 'Actionable Alerts' }),
    ).toHaveCount(0);

    // Simulate 503 on stats/overview + active alerts, then recover via Retry
    controller.setAlertState('alerted');
    controller.setFailOverviewCount(2);
    await page.goto('about:blank');
    await page.goto('/#/overview');

    const alertBanner = page.getByRole('alert');
    await expect(alertBanner).toContainText(
      'Overview metrics service temporarily unavailable',
    );
    await alertBanner.getByRole('button', { name: 'Retry' }).click();

    await expect(page.getByText('1,420')).toBeVisible();
    const alertsRegion = page.getByRole('region', { name: 'Actionable Alerts' });
    await expect(alertsRegion).toBeVisible();
    await expect(
      alertsRegion.getByRole('button', {
        name: /1 crawl run needs manual action/i,
      }),
    ).toBeVisible();
    await expect(
      alertsRegion.getByRole('button', {
        name: /2 hiring leads pending review/i,
      }),
    ).toBeVisible();

    await alertsRegion
      .getByRole('button', { name: /1 crawl run needs manual action/i })
      .click();
    await expect(page).toHaveURL(/#\/collection\?tab=runs/);

    await page.goto('/#/overview');
    await page
      .getByRole('button', { name: /2 hiring leads pending review/i })
      .click();
    await expect(page).toHaveURL(/#\/ai-leads\?tab=leads/);

    await page.setViewportSize({ width: 375, height: 812 });
    await page.goto('/#/overview');
    await expect(page.getByText('1,420')).toBeVisible();
    const overflow = await page.evaluate(
      () =>
        document.documentElement.scrollWidth -
        document.documentElement.clientWidth,
    );
    expect(overflow).toBeLessThanOrEqual(1);
  });

  test('Collection: Crawl Runs filtering/Prefect URL/Cancel 409 retry and Keyword Packs add/toggle/delete', async ({
    page,
  }) => {
    const { recorded } = await installWave8gMockApi(page, {
      failFirstCancel: true,
    });

    await page.goto('/#/collection?tab=runs');
    await expect(
      page.getByRole('link', { name: /Open in Prefect UI/i }),
    ).toHaveAttribute(
      'href',
      'http://127.0.0.1:4200/flow-runs/flow-run/pf-run-jobsdb-active-1',
    );

    const sourceSelect = page.getByLabel('Filter runs by source');
    await sourceSelect.selectOption('michael_page');
    await expect(
      page.getByRole('heading', { name: /Michael Page HK/i }),
    ).toBeVisible();
    await expect(
      page.getByRole('heading', { name: /JobsDB/i }),
    ).toHaveCount(0);

    await sourceSelect.selectOption('all');
    await expect(page.getByRole('heading', { name: /JobsDB/i })).toBeVisible();

    // First Cancel returns 409 error; Retry cancels cleanly
    await page.getByRole('button', { name: 'Cancel Run' }).click();
    await expect.poll(() => recorded.cancelCalls.length).toBe(1);
    await expect(page.getByText('Run cancellation temporarily locked')).toBeVisible();

    await page.getByRole('button', { name: 'Cancel Run' }).click();
    await expect.poll(() => recorded.cancelCalls.length).toBe(2);
    await expect(page.getByRole('button', { name: 'Cancel Run' })).toHaveCount(0);

    // Switch to Keywords tab: Add, Toggle, and Delete entry
    await page.getByRole('tab', { name: 'Keywords' }).click();
    await expect(page.getByText('cloud engineer')).toBeVisible();

    await page.getByRole('button', { name: 'Add Keyword' }).click();
    const addForm = page.getByRole('form', { name: 'Add Keyword Form' });
    await addForm.getByLabel('New keyword text').fill('Platform Architect');
    await addForm
      .getByLabel('New keyword notes')
      .fill('Senior infra track');
    await addForm.getByRole('button', { name: 'Save Keyword' }).click();

    await expect.poll(() => recorded.keywordPosts.length).toBe(1);
    expect(recorded.keywordPosts[0]).toMatchObject({
      classification_id: 'offertoday:it',
      keyword: 'Platform Architect',
      enabled: true,
    });
    await expect(
      page.getByText('Platform Architect', { exact: true }),
    ).toBeVisible();

    await page.getByLabel('Toggle Platform Architect').click();
    await expect.poll(() => recorded.keywordPatches.length).toBe(1);
    expect(recorded.keywordPatches[0].body).toMatchObject({ enabled: false });

    await page.getByLabel('Delete Platform Architect').click();
    await expect.poll(() => recorded.keywordDeletes.length).toBe(1);
    await expect(
      page.getByText('Platform Architect', { exact: true }),
    ).toHaveCount(0);
  });
});
