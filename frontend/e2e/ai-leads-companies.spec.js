import { disabledJobAutomation } from './jobAutomationFixture';
import { expect, test } from './runtimeGuards';

async function installAiLeadsAndCompaniesMockApi(page) {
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
    {
      code: 'professional_services',
      name_en: 'Professional Services',
      name_zh_hk: '專業服務',
      level: 1,
      sort_order: 2,
      parent_code: null,
      children: [
        {
          code: 'prof_recruitment_hr',
          name_en: 'Recruitment & Staffing Agencies',
          name_zh_hk: '獵頭及招聘代理',
          level: 2,
          parent_code: 'professional_services',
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
      ai_description: 'Initial AI overview for FinCore Labs.',
      ai_description_updated_at: '2026-06-15T10:00:00Z',
      website: 'https://fincore.example.com',
      location: 'Central, Hong Kong',
      countries: ['HK'],
      source_site: 'jobsdb',
      grouped_sources: ['jobsdb'],
      job_count: 4,
      created_at: '2026-06-01T00:00:00Z',
      updated_at: '2026-06-15T10:00:00Z',
    },
    {
      id: '22222222-2222-4222-8222-222222222222',
      company_id: 'comp-harbour-talent',
      name: 'Harbour Talent Partners',
      canonical_employer_id: 'canon-harbour',
      canonical_employer_name: 'Harbour Talent Partners',
      employer_kind: 'agency',
      employer_kind_override_by_operator: false,
      primary_industry_code: 'prof_recruitment_hr',
      primary_industry_label: 'Recruitment & Staffing Agencies',
      primary_industry_label_zh_hk: '獵頭及招聘代理',
      industry_override_by_operator: false,
      ai_description: 'Specialist technology recruiting agency in HK & SG.',
      ai_description_updated_at: '2026-06-14T10:00:00Z',
      website: 'https://harbourtalent.example.com',
      location: 'Singapore',
      countries: ['SG'],
      source_site: 'michael_page',
      grouped_sources: ['michael_page'],
      job_count: 7,
      created_at: '2026-06-01T00:00:00Z',
      updated_at: '2026-06-14T10:00:00Z',
    },
  ];

  const aiRuns = [
    {
      id: 'run-existing-1',
      source_type: 'manual_batch',
      status: 'completed',
      execution_mode: 'interactive',
      total_items: 2,
      pending_items: 0,
      completed_items: 2,
      failed_items: 0,
      cancelled_items: 0,
      excluded_items: 0,
      excluded_details: [],
      created_at: '2026-06-18T08:00:00Z',
      completed_at: '2026-06-18T08:02:00Z',
    },
  ];

  const runItemsByRunId = {
    'run-existing-1': [
      {
        id: 'item-existing-1',
        run_id: 'run-existing-1',
        job_id: 'jobsdb:7001',
        position: 1,
        status: 'completed',
        attempt_count: 1,
        error_message: null,
        error_code: null,
        created_at: '2026-06-18T08:00:00Z',
        started_at: '2026-06-18T08:00:01Z',
        completed_at: '2026-06-18T08:01:00Z',
      },
    ],
  };

  let captureConfig = {
    provider: 'linkedin_cdp',
    queries: ['"We are hiring" "Hong Kong" engineer'],
    watchlist_presets: [
      '"We are hiring" "Hong Kong" engineer',
      '"Hiring" "Singapore" platform OR backend',
    ],
    date_posted: 'past-week',
    sort_by: 'date_posted',
    include_home_feed: true,
    home_feed_prefilter_mode: 'broad_bilingual',
    max_queries_per_run: 5,
    max_posts_per_query: 20,
    max_home_feed_posts: 15,
    max_new_posts_per_run: 60,
    max_runs_per_day: 4,
    runs_today: 1,
    remaining_runs_today: 3,
    scroll_delay_min_s: 2,
    scroll_delay_max_s: 4,
    query_delay_min_s: 3,
    query_delay_max_s: 6,
    schedule_enabled: false,
    cron_expression: '0 10,18 * * 1-5',
    timezone: 'Asia/Hong_Kong',
    updated_at: '2026-06-18T08:00:00Z',
  };

  const leads = [
    {
      id: 'lead-1',
      post_id: 'post-900001',
      activity_urn: 'urn:li:activity:900001',
      provider: 'linkedin_posts',
      role_index: 0,
      status: 'pending_review',
      title: 'Principal Distributed Systems Engineer',
      company_name: 'FinCore Labs',
      matched_company_id: '11111111-1111-4111-8111-111111111111',
      matched_canonical_employer_id: 'canon-fincore',
      matched_employer_name: 'FinCore Labs',
      matched_employer_kind: 'direct',
      country_code: 'HK',
      location: 'Central, Hong Kong',
      salary_range: 'HKD 85,000 - 110,000/mo',
      employment_type_codes: ['full_time'],
      confidence: 0.94,
      auto_promoted: false,
      description: 'Lead low-latency payment core engineering in HK.',
      operator_edited_fields: [],
      outbound_job_matches: [],
      promoted_job_id: null,
      hiring_contact_evidence: {
        author_name: 'Grace Wong',
        author_headline: 'VP Engineering at FinCore Labs',
        author_profile_url: 'https://www.linkedin.com/in/grace-wong-example',
        post_url: 'https://www.linkedin.com/feed/update/urn:li:activity:900001/',
        application_cta: 'DM or email careers@fincore.example.com',
      },
      created_at: '2026-06-18T09:00:00Z',
      updated_at: '2026-06-18T09:00:00Z',
    },
    {
      id: 'lead-2',
      post_id: 'post-900002',
      activity_urn: 'urn:li:activity:900002',
      provider: 'linkedin_posts',
      role_index: 0,
      status: 'pending_review',
      title: 'Contract QA Automation Lead',
      company_name: 'Harbour Talent Partners',
      matched_company_id: '22222222-2222-4222-8222-222222222222',
      matched_canonical_employer_id: 'canon-harbour',
      matched_employer_name: 'Harbour Talent Partners',
      matched_employer_kind: 'agency',
      country_code: 'SG',
      location: 'Singapore',
      salary_range: 'SGD 9,000/mo',
      employment_type_codes: ['contract'],
      confidence: 0.72,
      auto_promoted: false,
      description: '6-month agency contract role in Singapore.',
      operator_edited_fields: [],
      outbound_job_matches: [],
      promoted_job_id: null,
      hiring_contact_evidence: {
        author_name: 'Marcus Tan',
        author_headline: 'Tech Recruiter',
        post_url: 'https://www.linkedin.com/feed/update/urn:li:activity:900002/',
      },
      created_at: '2026-06-18T09:30:00Z',
      updated_at: '2026-06-18T09:30:00Z',
    },
  ];

  const schedule = disabledJobAutomation();
  const recorded = {
    scheduleWrites: [],
    aiPreviewPayloads: [],
    aiRunLaunchPayloads: [],
    captureConfigPuts: [],
    promotedLeadIds: [],
    dismissedLeadIds: [],
    companyQueries: [],
    classificationPatches: [],
    enrichDescriptionCalls: [],
  };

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

      const fulfillJson = (payload, status = 200) =>
        route.fulfill({
          status,
          contentType: 'application/json',
          headers: { 'X-Request-ID': 'req-e2e-ai-leads-companies' },
          body: payload === null ? 'null' : JSON.stringify(payload),
        });

      if (pathname === '/api/capabilities') {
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
          },
        });
      }

      if (pathname === '/api/ai/automation' && method === 'GET') {
        return fulfillJson(schedule);
      }
      if (pathname === '/api/ai/automation' && method === 'PUT') {
        recorded.scheduleWrites.push(body);
        Object.assign(schedule, body, { remaining: body.daily_limit - schedule.reserved });
        return fulfillJson(schedule);
      }
      if (['/api/ai/automation/pause', '/api/ai/automation/resume'].includes(pathname) && method === 'POST') {
        recorded.scheduleWrites.push(pathname.split('/').at(-1));
        schedule.paused = pathname.endsWith('/pause');
        return fulfillJson(schedule);
      }

      if (pathname === '/api/ai/overview' && method === 'GET') {
        return fulfillJson({
          total_jobs: 223,
          pending_jobs: 42,
          enriched_jobs: 180,
          running_runs: 0,
          active_runs: 0,
          failed_jobs: 1,
          failed_items: 1,
        });
      }

      if (pathname === '/api/ai/pending/filter-options' && method === 'GET') {
        return fulfillJson({
          sources: [
            {
              source_site: 'jobsdb',
              classifications: [
                {
                  id: 'cls-eng',
                  source_site: 'jobsdb',
                  name: 'Engineering',
                  subclassifications: ['Backend & Platform'],
                  subclassification_options: [
                    {
                      id: 'sub-backend',
                      source_site: 'jobsdb',
                      name: 'Backend & Platform',
                      breadcrumb: 'Engineering > Backend & Platform',
                    },
                  ],
                },
              ],
            },
          ],
        });
      }

      if (pathname === '/api/ai/pending/preview' && method === 'POST') {
        recorded.aiPreviewPayloads.push(body);
        return fulfillJson({
          matching_pending_count: 12,
          selected_item_count: 12,
          effective_item_count: 12,
          excluded_item_count: 0,
          excluded_items: [],
        });
      }

      if (pathname === '/api/ai/runs' && method === 'GET') {
        return fulfillJson({ runs: aiRuns });
      }

      if (pathname === '/api/ai/runs' && method === 'POST') {
        recorded.aiRunLaunchPayloads.push(body);
        const newRunId = `run-launched-${aiRuns.length + 1}`;
        const createdRun = {
          id: newRunId,
          source_type: 'manual_batch',
          status: 'completed',
          execution_mode: body.execution_mode || 'interactive',
          total_items: 1,
          pending_items: 0,
          completed_items: 1,
          failed_items: 0,
          cancelled_items: 0,
          excluded_items: 0,
          excluded_details: [],
          created_at: '2026-06-18T10:00:00Z',
          completed_at: '2026-06-18T10:00:05Z',
        };
        aiRuns.unshift(createdRun);
        runItemsByRunId[newRunId] = [
          {
            id: `item-${newRunId}-1`,
            run_id: newRunId,
            job_id: 'jobsdb:8888',
            position: 1,
            status: 'completed',
            attempt_count: 1,
            error_message: null,
            error_code: null,
            created_at: '2026-06-18T10:00:00Z',
            started_at: '2026-06-18T10:00:01Z',
            completed_at: '2026-06-18T10:00:04Z',
          },
        ];
        return fulfillJson({
          ...createdRun,
          execution_dispatched: true,
          execution_result: { status: 'completed' },
        });
      }

      const runItemsMatch = pathname.match(/^\/api\/ai\/runs\/([^/]+)\/items$/);
      if (runItemsMatch && method === 'GET') {
        const runId = decodeURIComponent(runItemsMatch[1]);
        const items = runItemsByRunId[runId] ?? [];
        return fulfillJson({
          items,
          total: items.length,
          page: 1,
          page_size: 25,
        });
      }

      if (pathname === '/api/leads/browser-session' && method === 'GET') {
        return fulfillJson({
          available: true,
          ready_for_capture: true,
          status: 'logged_in_ready',
          browser_profile_path: '/tmp/linkedin-social-browser-profile',
          browser_channel: 'chrome',
          message: 'LinkedIn social browser session is ready.',
        });
      }

      if (pathname === '/api/leads/capture-config' && method === 'GET') {
        return fulfillJson(captureConfig);
      }

      if (pathname === '/api/leads/capture-config' && method === 'PUT') {
        recorded.captureConfigPuts.push(body);
        captureConfig = {
          ...captureConfig,
          ...body,
          updated_at: '2026-06-18T10:15:00Z',
        };
        return fulfillJson(captureConfig);
      }

      if (pathname === '/api/leads/capture-runs' && method === 'GET') {
        return fulfillJson({
          items: [],
          runs_today: captureConfig.runs_today,
          max_runs_per_day: captureConfig.max_runs_per_day,
          remaining_runs_today: captureConfig.remaining_runs_today,
          pending_posts_count: 0,
          failed_posts_count: 0,
        });
      }

      if (pathname === '/api/leads/providers' && method === 'GET') {
        return fulfillJson({
          configured_providers: ['linkedin_cdp', 'serper'],
          providers: {
            linkedin_cdp: { configured: true },
            serper: { configured: true },
          },
          linkedin_live_browser: { available: true },
        });
      }

      if (pathname === '/api/leads' && method === 'GET') {
        const statusParam = url.searchParams.get('status') || 'pending_review';
        const filtered = leads.filter((item) => item.status === statusParam);
        const countsByStatus = {
          pending_review: leads.filter((l) => l.status === 'pending_review').length,
          promoted: leads.filter((l) => l.status === 'promoted').length,
          dismissed: leads.filter((l) => l.status === 'dismissed').length,
        };
        return fulfillJson({
          items: filtered,
          total: filtered.length,
          page: 1,
          page_size: 20,
          counts_by_status: countsByStatus,
          auto_promote_high_confidence_leads: false,
        });
      }

      const promoteMatch = pathname.match(/^\/api\/leads\/([^/]+)\/promote$/);
      if (promoteMatch && method === 'POST') {
        const leadId = decodeURIComponent(promoteMatch[1]);
        recorded.promotedLeadIds.push(leadId);
        const lead = leads.find((item) => item.id === leadId);
        if (!lead) return fulfillJson({ detail: 'Not found' }, 404);
        lead.status = 'promoted';
        lead.promoted_job_id = '99999999-9999-4999-8999-999999999999';
        return fulfillJson({
          already_promoted: false,
          operator_authored_fields: Object.keys(body || {}),
          lead,
          job: {
            id: lead.promoted_job_id,
            job_id: `social_post:${lead.activity_urn}`,
            title: lead.title,
            company_id: lead.matched_company_id,
            company_name: lead.company_name,
            location: lead.location,
            country_code: lead.country_code,
            source_site: 'social_post',
            origin: 'social_post',
            employer_kind: lead.matched_employer_kind,
            skills: [],
            employment_types: [],
            alternate_sources: [],
            description: lead.description,
            created_at: lead.created_at,
            updated_at: lead.updated_at,
          },
        });
      }

      const dismissMatch = pathname.match(/^\/api\/leads\/([^/]+)\/dismiss$/);
      if (dismissMatch && method === 'POST') {
        const leadId = decodeURIComponent(dismissMatch[1]);
        recorded.dismissedLeadIds.push(leadId);
        const lead = leads.find((item) => item.id === leadId);
        if (!lead) return fulfillJson({ detail: 'Not found' }, 404);
        lead.status = 'dismissed';
        return fulfillJson({ lead });
      }

      if (pathname === '/api/companies/industries' && method === 'GET') {
        return fulfillJson({ industries });
      }

      if (pathname === '/api/companies/enrichment-runs/current' && method === 'GET') {
        return fulfillJson(null);
      }

      if (pathname === '/api/companies' && method === 'GET') {
        const kindParam = url.searchParams.get('employer_kind') || 'all';
        const qParam = (url.searchParams.get('q') || '').trim().toLowerCase();
        recorded.companyQueries.push({
          employer_kind: kindParam,
          q: qParam,
        });
        const filtered = companies.filter((item) => {
          if (kindParam !== 'all' && item.employer_kind !== kindParam) {
            return false;
          }
          if (qParam && !item.name.toLowerCase().includes(qParam)) {
            return false;
          }
          return true;
        });
        const pageSize = 25;
        return fulfillJson({
          items: filtered,
          total: filtered.length,
          page: 1,
          page_size: pageSize,
          total_pages: filtered.length === 0 ? 0 : Math.ceil(filtered.length / pageSize),
        });
      }

      const companyDetailMatch = pathname.match(/^\/api\/companies\/([^/]+)$/);
      if (companyDetailMatch && method === 'GET') {
        const id = decodeURIComponent(companyDetailMatch[1]);
        const found = companies.find((c) => c.id === id);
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
        if (body.employer_kind) {
          found.employer_kind = body.employer_kind;
          found.employer_kind_override_by_operator = true;
        }
        if (body.primary_industry_code !== undefined) {
          found.primary_industry_code = body.primary_industry_code;
          if (body.primary_industry_code === 'ai_generative_ml') {
            found.primary_industry_label =
              'Artificial Intelligence & Machine Learning';
            found.primary_industry_label_zh_hk = '人工智能與機器學習';
          }
          found.industry_override_by_operator = true;
        }
        found.updated_at = '2026-06-18T10:30:00Z';
        return fulfillJson(found);
      }

      const enrichDescMatch = pathname.match(
        /^\/api\/companies\/([^/]+)\/enrich-description$/,
      );
      if (enrichDescMatch && method === 'POST') {
        const id = decodeURIComponent(enrichDescMatch[1]);
        const force = url.searchParams.get('force') === 'true';
        recorded.enrichDescriptionCalls.push({ id, force });
        const found = companies.find((c) => c.id === id);
        if (!found) return fulfillJson({ detail: 'Not found' }, 404);
        found.ai_description =
          'Regenerated AI overview: FinCore Labs builds AI-native cross-border settlement rails in HK.';
        found.ai_description_updated_at = '2026-06-18T11:00:00Z';
        return fulfillJson({
          company_id: found.id,
          ai_description: found.ai_description,
          ai_description_updated_at: found.ai_description_updated_at,
        });
      }

      if (pathname === '/api/settings/ai' && method === 'GET') {
        return fulfillJson({
          persisted_config: {
            llm_provider: 'anthropic',
            company_llm_provider: 'gemini',
            ai_enrichment_run_concurrency: 5,
            company_ai_enrichment_run_concurrency: 3,
            auto_promote_high_confidence_leads: false,
          },
          effective_config: {
            llm_provider: 'anthropic',
            company_llm_provider: 'gemini',
            ai_enrichment_run_concurrency: 5,
            company_ai_enrichment_run_concurrency: 3,
            auto_promote_high_confidence_leads: false,
          },
          runtime_status: {
            is_ready: true,
            requires_test: false,
            provider: 'anthropic',
            model: 'claude-sonnet-4-5',
          },
          company_runtime_status: {
            is_ready: true,
            requires_test: false,
            provider: 'gemini',
            model: 'gemini-2.5-flash',
            web_search: { available: true, reason: null },
          },
        });
      }

      if (pathname === '/api/companies/enrichment-runs/current' && method === 'GET') {
        return fulfillJson(null);
      }

      return fulfillJson(
        { detail: `Unhandled mocked API route: ${method} ${pathname}` },
        404,
      );
    },
  );

  return { recorded };
}

test.describe('AI & Leads and Companies Workspaces E2E', () => {
  test('AI & Leads: Job Enrichment run launch/items drawer, Lead Inbox promote/dismiss, and Watchlist Settings sheet', async ({
    page,
  }) => {
    const { recorded } = await installAiLeadsAndCompaniesMockApi(page);
    await page.goto('/#/ai-leads');

    // 1. Job AI Enrichment: Preview Scope -> Launch Run -> Auto-expanded Run Items drawer -> Hide/View toggle
    await expect(page.getByText('Pending AI')).toBeVisible();
    await page.locator('#ai-scope-source').selectOption('jobsdb');
    await expect(page.locator('#ai-scope-category')).toBeEnabled();
    await page.locator('#ai-scope-category').selectOption('cls-eng');
    await page.locator('#ai-run-limit').fill('25');

    await page.getByRole('button', { name: 'Preview Scope' }).click();
    await expect.poll(() => recorded.aiPreviewPayloads.length).toBe(1);
    await expect(page.getByText(/12 eligible of 12 matching/)).toBeVisible();

    await page.getByRole('button', { name: 'Launch Run' }).click();
    await expect.poll(() => recorded.aiRunLaunchPayloads.length).toBe(1);
    expect(recorded.aiRunLaunchPayloads[0]).toMatchObject({
      limit: 25,
      execution_mode: 'interactive',
      filters: {
        source_sites: ['jobsdb'],
        source_classification_ids: ['cls-eng'],
      },
    });

    // Newly launched run auto-expands its Run Items table
    await expect(page.getByText('jobsdb:8888')).toBeVisible();
    await page.getByRole('button', { name: 'Hide Items' }).click();
    await expect(page.getByText('jobsdb:8888')).toHaveCount(0);
    await page.getByRole('button', { name: 'View Items' }).first().click();
    await expect(page.getByText('jobsdb:8888')).toBeVisible();

    // 2. Switch to LinkedIn Lead Inbox tab
    await page.getByRole('tab', { name: /LinkedIn Lead Inbox/i }).click();

    // 3. Watchlist Settings sheet: edit watchlist queries + enable schedule + Save Watchlist
    await page.getByRole('button', { name: 'Watchlist & Schedule' }).click();
    await expect(
      page.getByRole('heading', { name: 'Watchlist, Safety Caps & Schedule' }),
    ).toBeVisible();

    await page
      .locator('#capture-watchlist-queries')
      .fill('"We are hiring" "Hong Kong" engineer\n"Hiring" "Singapore" backend');
    await page.locator('#capture-schedule-enabled').click();
    await page.locator('#capture-cron').fill('0 9 * * 1-5');
    await page.getByRole('button', { name: 'Save Watchlist' }).click();

    await expect.poll(() => recorded.captureConfigPuts.length).toBe(1);
    expect(recorded.captureConfigPuts[0]).toMatchObject({
      schedule_enabled: true,
      cron_expression: '0 9 * * 1-5',
      queries: [
        '"We are hiring" "Hong Kong" engineer',
        '"Hiring" "Singapore" backend',
      ],
    });
    await expect(
      page.getByText(
        /Saved watchlist \(2 queries.*Schedule active \(0 9 \* \* 1-5\)\)/,
      ),
    ).toBeVisible();

    // 4. Lead Inbox Promote & Dismiss workflows
    const statusFilter = page.getByRole('group', { name: 'Lead Status Filter' });
    await expect(
      page.getByRole('heading', { name: 'Principal Distributed Systems Engineer' }),
    ).toBeVisible();

    const firstLeadCard = page
      .locator('article')
      .filter({ hasText: 'Principal Distributed Systems Engineer' });
    await firstLeadCard.getByRole('button', { name: 'Promote' }).click();
    await expect.poll(() => recorded.promotedLeadIds).toEqual(['lead-1']);
    await expect(
      page.getByRole('heading', { name: 'Principal Distributed Systems Engineer' }),
    ).toHaveCount(0);

    const secondLeadCard = page
      .locator('article')
      .filter({ hasText: 'Contract QA Automation Lead' });
    await secondLeadCard.getByRole('button', { name: 'Dismiss' }).click();
    await expect.poll(() => recorded.dismissedLeadIds).toEqual(['lead-2']);
    await expect(page.getByText('No leads in Pending Review.')).toBeVisible();

    // Verify Promoted & Dismissed filter tabs show the updated leads
    await statusFilter.getByRole('button', { name: /Promoted/i }).click();
    await expect(
      page.getByRole('heading', { name: 'Principal Distributed Systems Engineer' }),
    ).toBeVisible();
    await expect(
      page.getByRole('link', { name: 'View Promoted Job' }),
    ).toHaveAttribute(
      'href',
      '#/jobs?job_id=99999999-9999-4999-8999-999999999999',
    );

    await statusFilter.getByRole('button', { name: /Dismissed/i }).click();
    await expect(
      page.getByRole('heading', { name: 'Contract QA Automation Lead' }),
    ).toBeVisible();
  });

  test('Companies: Direct Employer / Recruitment Agency filtering and EmployerDetailSheet edit & regenerate', async ({
    page,
  }) => {
    const { recorded } = await installAiLeadsAndCompaniesMockApi(page);
    await page.goto('/#/companies');

    // 1. Both employers visible initially; filter by Direct Employer -> Recruitment Agency -> All
    await expect(page.getByRole('button', { name: 'FinCore Labs' })).toBeVisible();
    await expect(
      page.getByRole('button', { name: 'Harbour Talent Partners' }),
    ).toBeVisible();

    const kindSelect = page.getByLabel('Filter by employer kind');
    await kindSelect.selectOption('direct');
    await expect(page.getByRole('button', { name: 'FinCore Labs' })).toBeVisible();
    await expect(
      page.getByRole('button', { name: 'Harbour Talent Partners' }),
    ).toHaveCount(0);

    await kindSelect.selectOption('agency');
    await expect(
      page.getByRole('button', { name: 'Harbour Talent Partners' }),
    ).toBeVisible();
    await expect(page.getByRole('button', { name: 'FinCore Labs' })).toHaveCount(0);

    await kindSelect.selectOption('all');
    await expect(page.getByRole('button', { name: 'FinCore Labs' })).toBeVisible();

    // 2. Open EmployerDetailSheet for FinCore Labs, edit classification, and save
    await page.getByRole('button', { name: 'FinCore Labs' }).click();
    const sheet = page.getByRole('dialog', { name: 'FinCore Labs' });
    await expect(sheet).toBeVisible();
    await expect(
      sheet.getByText('Initial AI overview for FinCore Labs.'),
    ).toBeVisible();

    await sheet.locator('#employer-detail-industry-l1').selectOption('ai_data_cloud');
    await sheet
      .locator('#employer-detail-industry-l2')
      .selectOption('ai_generative_ml');
    await sheet.getByRole('button', { name: 'Save Classification' }).click();

    await expect.poll(() => recorded.classificationPatches.length).toBe(1);
    expect(recorded.classificationPatches[0]).toEqual({
      id: '11111111-1111-4111-8111-111111111111',
      body: { primary_industry_code: 'ai_generative_ml' },
    });
    await expect(sheet.getByText('Classification saved')).toBeVisible();

    // 3. Regenerate Description inside EmployerDetailSheet
    await sheet.getByRole('button', { name: 'Regenerate Description' }).click();
    await expect.poll(() => recorded.enrichDescriptionCalls.length).toBe(1);
    expect(recorded.enrichDescriptionCalls[0]).toEqual({
      id: '11111111-1111-4111-8111-111111111111',
      force: true,
    });
    await expect(
      sheet.getByText(
        'Regenerated AI overview: FinCore Labs builds AI-native cross-border settlement rails in HK.',
      ),
    ).toBeVisible();
  });
});

test('Automatic jobs use an explicit cap and scope, keep the cap after pause and never launch a manual job', async ({ page }) => {
  const { recorded } = await installAiLeadsAndCompaniesMockApi(page);
  await page.goto('/#/ai-leads');
  const panel = page.getByRole('region', { name: 'Automatic job enrichment' });
  await expect(panel.getByText('Off', { exact: true })).toBeVisible();
  await panel.getByRole('button', { name: 'Schedule settings' }).click();
  await panel.getByLabel('Enable automatic job enrichment').check();
  await panel.getByLabel('Daily job limit').fill('112');
  await panel.getByLabel('Jobs per batch').fill('100');
  await panel.getByLabel('Concurrent jobs').fill('2');
  await panel.getByLabel('All collection sources').uncheck();
  const enable = panel.getByRole('button', { name: 'Enable and save' });
  await expect(enable).toBeDisabled();
  await panel.getByRole('checkbox', { name: 'JobsDB' }).check();
  await enable.click();
  await expect(panel.getByText(/0 of 112 reserved/)).toBeVisible();
  await panel.getByRole('button', { name: 'Pause schedule' }).click();
  await expect(panel.getByText('Paused', { exact: true })).toBeVisible();
  await page.reload();
  await expect(panel.getByText(/0 of 112 reserved/)).toBeVisible();
  await panel.getByRole('button', { name: 'Resume schedule' }).click();
  await expect(panel.getByText('On', { exact: true })).toBeVisible();
  expect(recorded.scheduleWrites).toEqual([
    { enabled: true, daily_limit: 112, batch_size: 100, concurrency: 2, source_sites: ['jobsdb'] },
    'pause',
    'resume',
  ]);
  expect(recorded.aiRunLaunchPayloads).toEqual([]);
  expect(recorded.enrichDescriptionCalls).toEqual([]);
});
