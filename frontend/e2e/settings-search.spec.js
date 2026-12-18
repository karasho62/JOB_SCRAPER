import { expect, test } from '@playwright/test';

async function installSettingsAndJobsMockApi(page) {
  let autoPromote = false;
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

  const recorded = {
    aiSettingsPuts: [],
    aiSettingsTests: [],
    jobSearchPayloads: [],
  };

  const buildAiSettingsResponse = () => ({
    persisted_config: {
      ...aiConfig,
      auto_promote_high_confidence_leads: autoPromote,
    },
    effective_config: {
      ...aiConfig,
      auto_promote_high_confidence_leads: autoPromote,
    },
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
      cyberport: {
        source_site: 'cyberport',
        mode: 'rotating_request',
        allowed_modes: ['direct', 'rotating_request'],
        configured: true,
        endpoint: 'http://gw.proxy.local:8080',
        active_lease_count: 4,
        quarantined_lease_count: 1,
        quarantined_total: 3,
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
    },
  };

  const jobs = [
    {
      id: '11111111-1111-4111-8111-111111111111',
      job_id: 'jobsdb:8001',
      title: 'Staff Python Platform Engineer',
      company_id: 'aaaa1111-1111-4111-8111-111111111111',
      company_name: 'FinCore Labs',
      location: 'Central, Hong Kong',
      country_code: 'HK',
      source_site: 'jobsdb',
      origin: 'source',
      employer_kind: 'direct',
      effective_salary_currency: 'HKD',
      currency_inferred: false,
      normalized_monthly_salary_min: 70000,
      normalized_monthly_salary_max: 90000,
      posted_date: '2026-06-15T00:00:00Z',
      skills: ['Python'],
      employment_types: [],
      alternate_sources: [],
      description: '<p>Build Python platform infrastructure.</p>',
      created_at: '2026-06-15T00:00:00Z',
      updated_at: '2026-06-16T00:00:00Z',
    },
    {
      id: '22222222-2222-4222-8222-222222222222',
      job_id: 'jobstreet_sg:8002',
      title: 'Senior Platform Architect',
      company_id: 'bbbb2222-2222-4222-8222-222222222222',
      company_name: 'Harbour Cloud',
      location: 'Singapore',
      country_code: 'SG',
      source_site: 'jobstreet_sg',
      origin: 'source',
      employer_kind: 'direct',
      effective_salary_currency: 'SGD',
      currency_inferred: false,
      normalized_monthly_salary_min: 12000,
      normalized_monthly_salary_max: 15000,
      posted_date: '2026-06-18T00:00:00Z',
      skills: ['TypeScript'],
      employment_types: [],
      alternate_sources: [],
      description: '<p>Scale multi-region platform services.</p>',
      created_at: '2026-06-18T00:00:00Z',
      updated_at: '2026-06-18T00:00:00Z',
    },
  ];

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
          headers: { 'X-Request-ID': 'req-e2e-settings-search' },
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
            api_url: 'http://prefect-server:4200/api',
            ui_url: 'http://127.0.0.1:4200',
          },
          crawl_workers: {
            default: { name: 'default-pool', available: true },
            crawler: { name: 'crawler-pool', available: true },
          },
          proxy_policy: proxyPolicy,
        });
      }

      if (pathname === '/api/settings/ai' && method === 'GET') {
        return fulfillJson(buildAiSettingsResponse());
      }

      if (pathname === '/api/settings/ai' && method === 'PUT') {
        recorded.aiSettingsPuts.push(body);
        if (typeof body.auto_promote_high_confidence_leads === 'boolean') {
          autoPromote = body.auto_promote_high_confidence_leads;
        }
        if (body.llm_provider) aiConfig.llm_provider = body.llm_provider;
        if (typeof body.ai_enrichment_run_concurrency === 'number') {
          aiConfig.ai_enrichment_run_concurrency = body.ai_enrichment_run_concurrency;
        }
        if (typeof body.company_ai_enrichment_run_concurrency === 'number') {
          aiConfig.company_ai_enrichment_run_concurrency = body.company_ai_enrichment_run_concurrency;
        }
        if (body.llm_provider === 'custom') {
          aiConfig.custom = {
            ...aiConfig.custom,
            model: body.custom_model ?? aiConfig.custom.model,
            base_url: body.custom_base_url ?? aiConfig.custom.base_url,
            api_format: body.custom_api_format ?? aiConfig.custom.api_format,
            has_api_key: Boolean(body.custom_api_key) || aiConfig.custom.has_api_key,
            api_key_preview: body.custom_api_key ? 'sk-t••••-123' : aiConfig.custom.api_key_preview,
          };
        }
        return fulfillJson(buildAiSettingsResponse());
      }

      if (pathname === '/api/settings/ai/test' && method === 'POST') {
        recorded.aiSettingsTests.push(body);
        const isCompanies = body.scope === 'companies';
        return fulfillJson({
          ok: true,
          provider: body.profile?.llm_provider || (isCompanies ? 'gemini' : 'custom'),
          model: isCompanies
            ? body.profile?.gemini_model || 'gemini-2.5-flash'
            : body.profile?.custom_model || body.profile?.anthropic_model || 'gpt-4o-mini',
          latency_ms: isCompanies ? 35 : 42,
          web_search_check: isCompanies ? { ok: true, supported: true } : null,
        });
      }

      if (pathname === '/api/settings/proxy-policy' && method === 'GET') {
        return fulfillJson(proxyPolicy);
      }

      if (pathname === '/api/jobs/search/facets' && method === 'POST') {
        return fulfillJson({
          sources: [
            { id: 'jobsdb', label: 'JobsDB', count: 1, is_selectable: true, order: 0 },
            { id: 'jobstreet_sg', label: 'JobStreet SG', count: 1, is_selectable: true, order: 1 },
          ],
          countries: [
            { id: 'HK', label: 'Hong Kong', count: 1, is_selectable: true, order: 0 },
            { id: 'SG', label: 'Singapore', count: 1, is_selectable: true, order: 1 },
          ],
          employer_kinds: [
            { id: 'direct', label: 'Direct Employers', count: 2, is_selectable: true, order: 0 },
          ],
        });
      }

      if (pathname === '/api/jobs/search' && method === 'POST') {
        recorded.jobSearchPayloads.push(body);
        const primaryLayer = body.scope?.layers?.[0] || {};
        const structured = primaryLayer.structured_filters || {};
        const q = String(primaryLayer.text_expression || '').trim().toLowerCase();
        const country = structured.country_code ? String(structured.country_code).toUpperCase() : null;
        const filtered = jobs.filter((job) => {
          if (q && !`${job.title} ${job.company_name} ${job.description}`.toLowerCase().includes(q)) {
            return false;
          }
          if (country && job.country_code !== country) {
            return false;
          }
          return true;
        });
        return fulfillJson({
          jobs: filtered,
          total: filtered.length,
          page: 1,
          page_size: 25,
          total_pages: 1,
          result_kind: 'exhaustive',
          export_max_rows: 10000,
          facets: {
            sources: [
              { id: 'jobsdb', label: 'JobsDB', count: 1, is_selectable: true, order: 0 },
              { id: 'jobstreet_sg', label: 'JobStreet SG', count: 1, is_selectable: true, order: 1 },
            ],
            countries: [
              { id: 'HK', label: 'HK', count: 1, is_selectable: true, order: 0 },
              { id: 'SG', label: 'SG', count: 1, is_selectable: true, order: 1 },
            ],
          },
        });
      }

      if (pathname === '/api/jobs/filters') {
        return fulfillJson({
          locations: ['Central, Hong Kong', 'Singapore'],
          regions: ['HK', 'SG'],
          location_hierarchy: [],
          employment_types: [{ code: 'full_time', label: 'Full-time', order: 1 }],
          source_classifications: [],
          industries: [],
        });
      }

      if (pathname === '/api/job-intelligence/skills/tree') {
        return fulfillJson({
          taxonomy: 'skill',
          nodes: [
            { code: 'python', parent_code: null, level: 'skill', is_assignable: true, order: 0, labels: { en: 'Python' } },
            { code: 'typescript', parent_code: null, level: 'skill', is_assignable: true, order: 1, labels: { en: 'TypeScript' } },
          ],
        });
      }

      if (pathname === '/api/companies/industries') {
        return fulfillJson({ industries: [] });
      }

      if (/^\/api\/jobs\/[^/]+\/similar$/.test(pathname)) {
        return fulfillJson({
          recommendations: [],
          result_source: 'similarity',
          source_job_id: decodeURIComponent(pathname.split('/')[3]),
        });
      }

      const jobDetailMatch = pathname.match(/^\/api\/jobs\/([^/]+)$/);
      if (jobDetailMatch && method === 'GET') {
        const found = jobs.find((item) => item.id === decodeURIComponent(jobDetailMatch[1]));
        return found ? fulfillJson(found) : fulfillJson({ detail: 'Not found' }, 404);
      }

      return fulfillJson({});
    },
  );

  return { recorded };
}

test.describe('Settings Workspace & Jobs Search Modes / Saved Searches E2E', () => {
  test('Settings: LLM provider config & Test Connection, Proxy Policy filtering, Search & Orchestration, and Lead Policy toggle', async ({
    page,
  }) => {
    const { recorded } = await installSettingsAndJobsMockApi(page);
    await page.goto('/#/settings');

    // 1. Jobs AI Profile: switch to Custom OpenAI-compatible, toggle API key visibility, Test Connection, and Save
    const jobsForm = page.getByRole('form', { name: 'Jobs AI Profile Configuration' });
    await expect(jobsForm).toBeVisible();
    await jobsForm.locator('#jobs-provider').selectOption('custom');
    await expect(jobsForm.locator('#jobs-api-format')).toBeVisible();
    await jobsForm.locator('#jobs-concurrency').fill('8');
    await jobsForm.locator('#jobs-model').fill('gpt-4o-mini');
    await jobsForm.locator('#jobs-base-url').fill('https://llm.internal/v1');

    const apiKeyInput = jobsForm.locator('#jobs-api-key');
    await apiKeyInput.fill('sk-test-secret-123');
    await expect(apiKeyInput).toHaveAttribute('type', 'password');
    await jobsForm.getByRole('button', { name: 'Show API key' }).click();
    await expect(apiKeyInput).toHaveAttribute('type', 'text');
    await jobsForm.getByRole('button', { name: 'Hide API key' }).click();
    await expect(apiKeyInput).toHaveAttribute('type', 'password');

    await jobsForm.getByRole('button', { name: 'Test Connection' }).click();
    await expect.poll(() => recorded.aiSettingsTests.length).toBe(1);
    expect(recorded.aiSettingsTests[0]).toMatchObject({
      scope: 'jobs',
      profile: {
        llm_provider: 'custom',
        custom_model: 'gpt-4o-mini',
        custom_base_url: 'https://llm.internal/v1',
        custom_api_format: 'openai_chat_completions',
        custom_api_key: 'sk-test-secret-123',
      },
    });
    await expect(
      jobsForm.getByText('Connection verified (gpt-4o-mini, 42 ms)'),
    ).toBeVisible();

    await jobsForm.getByRole('button', { name: 'Save' }).click();
    await expect.poll(() => recorded.aiSettingsPuts.length).toBe(1);
    expect(recorded.aiSettingsPuts[0]).toMatchObject({
      llm_provider: 'custom',
      ai_enrichment_run_concurrency: 8,
      custom_model: 'gpt-4o-mini',
      custom_base_url: 'https://llm.internal/v1',
      custom_api_format: 'openai_chat_completions',
      custom_api_key: 'sk-test-secret-123',
    });
    await expect(jobsForm.getByText('Jobs AI Profile settings saved.')).toBeVisible();

    // 2. Companies AI Profile: Web Search Grounding verified + Test Connection + Save
    const companiesForm = page.getByRole('form', {
      name: 'Companies AI Profile Configuration',
    });
    await expect(companiesForm.getByText('Verified', { exact: true })).toBeVisible();
    await companiesForm.locator('#companies-concurrency').fill('4');
    await companiesForm.getByRole('button', { name: 'Test Connection' }).click();
    await expect.poll(() => recorded.aiSettingsTests.length).toBe(2);
    await expect(
      companiesForm.getByText(
        'Connection verified (gemini-2.5-flash, 35 ms) • Web Search verified',
      ),
    ).toBeVisible();

    await companiesForm.getByRole('button', { name: 'Save' }).click();
    await expect.poll(() => recorded.aiSettingsPuts.length).toBe(2);
    expect(recorded.aiSettingsPuts[1]).toMatchObject({
      company_llm_provider: 'gemini',
      company_ai_enrichment_run_concurrency: 4,
    });
    await expect(
      companiesForm.getByText('Companies AI Profile settings saved.'),
    ).toBeVisible();

    // 3. Proxy Policy: global summary, source group filter, and Technical Details endpoints
    await page.getByRole('tab', { name: 'Proxy Policy' }).click();
    await expect(page.getByText('25 min')).toBeVisible();
    await expect(page.getByText('Sticky Session', { exact: true })).toBeVisible();
    await expect(page.getByText('Rotating Request', { exact: true })).toBeVisible();
    await expect(page.getByText('Direct / Static Only', { exact: true })).toBeVisible();

    const groupFilter = page.getByRole('group', {
      name: 'Filter proxy policy by source group',
    });
    await groupFilter.getByRole('button', { name: /Ecosystems/i }).click();
    await expect(page.getByText('Cyberport Careers', { exact: true })).toBeVisible();
    await expect(page.getByText('JobsDB', { exact: true })).toHaveCount(0);
    await groupFilter.getByRole('button', { name: /^All/i }).click();
    await expect(page.getByText('JobsDB', { exact: true })).toBeVisible();

    await page.getByRole('button', { name: 'Technical Details' }).click();
    await expect(page.getByText('http://gw.proxy.local:8080').first()).toBeVisible();

    // 4. Search & Orchestration: Meilisearch modes + Prefect pools + UI link
    await page.getByRole('tab', { name: /Search & Orchestration/i }).click();
    await expect(page.getByText('Lexical Search')).toBeVisible();
    await expect(page.getByText('Hybrid Vector Search')).toBeVisible();
    await expect(page.getByText('Semantic Retrieval')).toBeVisible();
    await expect(page.getByText('Default Work Pool')).toBeVisible();
    await expect(page.getByText('Crawler Work Pool')).toBeVisible();
    await expect(page.getByRole('link', { name: /Open Prefect Web UI/i })).toHaveAttribute(
      'href',
      'http://127.0.0.1:4200/',
    );
    await page.getByRole('button', { name: 'Technical Details' }).click();
    await expect(page.getByText('http://prefect-server:4200/api')).toBeVisible();

    // 5. Lead Inbox Policy: toggle Auto-Promote on and off
    await page.getByRole('tab', { name: 'Lead Inbox Policy' }).click();
    await expect(page.getByText('Manual Review Default')).toBeVisible();
    const autoPromoteSwitch = page.getByRole('switch', {
      name: 'Auto-Promote High-Confidence Leads',
    });
    await autoPromoteSwitch.click();
    await expect(page.getByText('Auto-Promote On')).toBeVisible();
    await expect(
      page.getByText('Auto-promote enabled for high-confidence direct employer leads.'),
    ).toBeVisible();

    await autoPromoteSwitch.click();
    await expect(page.getByText('Manual Review Default')).toBeVisible();
    await expect(
      page.getByText(
        'Auto-promote disabled. All LinkedIn hiring leads will wait for manual review.',
      ),
    ).toBeVisible();
  });

  test('Jobs: Hybrid/Semantic/Lexical retrieval mode toggle and Saved/Recent Searches persistence', async ({
    page,
  }) => {
    const { recorded } = await installSettingsAndJobsMockApi(page);
    await page.goto('/#/jobs');

    const detailPane = page.getByLabel('Job detail preview');
    await expect(
      detailPane.getByRole('heading', { name: 'Staff Python Platform Engineer' }),
    ).toBeVisible();

    // 1. Toggle Retrieval Mode: hybrid -> semantic -> lexical -> hybrid
    const retrievalSelect = page.getByRole('combobox', { name: 'Retrieval mode' });
    await expect(retrievalSelect).toHaveValue('hybrid');

    await retrievalSelect.selectOption('semantic');
    await expect(page).toHaveURL(/retrieval_mode=semantic/);
    await expect
      .poll(() =>
        recorded.jobSearchPayloads.some((p) => p.retrieval_mode === 'semantic'),
      )
      .toBe(true);

    await retrievalSelect.selectOption('lexical');
    await expect(page).toHaveURL(/retrieval_mode=lexical/);
    await expect
      .poll(() =>
        recorded.jobSearchPayloads.some((p) => p.retrieval_mode === 'lexical'),
      )
      .toBe(true);

    await retrievalSelect.selectOption('hybrid');
    await expect(retrievalSelect).toHaveValue('hybrid');
    await expect(page).not.toHaveURL(/retrieval_mode=(semantic|lexical)/);

    // 2. Execute search to populate Recent Searches (and confirm new search request uses hybrid), then Save a named search
    const searchInput = page.getByRole('textbox', { name: 'Search jobs' });
    await searchInput.fill('Platform');
    await searchInput.press('Enter');
    await expect
      .poll(
        () =>
          recorded.jobSearchPayloads.at(-1)?.retrieval_mode === 'hybrid' &&
          recorded.jobSearchPayloads.at(-1)?.scope?.layers?.[0]?.text_expression ===
            'Platform',
      )
      .toBe(true);

    const filterRail = page.getByRole('complementary', { name: 'Job filters' });
    await expect(
      filterRail.getByRole('button', { name: '“Platform”', exact: true }),
    ).toBeVisible();

    await filterRail.getByRole('group', { name: 'Country' }).getByRole('button', { name: /^SG\b/ }).click();
    await filterRail.getByLabel('Saved search name').fill('SG Platform Hybrid');
    await filterRail.getByRole('button', { name: 'Save', exact: true }).click();
    await expect(
      filterRail.getByRole('button', { name: 'SG Platform Hybrid', exact: true }),
    ).toBeVisible();

    // 3. Reset filters, then execute Saved Search and verify filter + results update
    await filterRail.getByRole('button', { name: 'Reset filters' }).click();
    await expect(searchInput).toHaveValue('');

    const countBeforeSaved = recorded.jobSearchPayloads.length;
    await filterRail.getByRole('button', { name: 'SG Platform Hybrid', exact: true }).click();
    await expect
      .poll(() => recorded.jobSearchPayloads.length)
      .toBeGreaterThan(countBeforeSaved);
    expect(recorded.jobSearchPayloads.at(-1)?.scope?.layers?.[0]).toMatchObject({
      text_expression: 'Platform',
      structured_filters: { country_code: 'SG' },
    });
    await expect(
      detailPane.getByRole('heading', { name: 'Senior Platform Architect' }),
    ).toBeVisible();

    // 4. Reset and replay Recent Search (restores query & results from cache or fresh search)
    await page.getByLabel('Active filters').getByRole('button', { name: 'Reset filters' }).click();
    await expect(searchInput).toHaveValue('');
    await filterRail.getByRole('button', { name: '“Platform”', exact: true }).click();
    await expect(searchInput).toHaveValue('Platform');
    await expect(page).toHaveURL(/q=Platform/);
    await expect(page).not.toHaveURL(/country=SG/);
    await expect(
      detailPane.getByRole('heading', { name: 'Staff Python Platform Engineer' }),
    ).toBeVisible();

    // 5. Delete Saved Search and confirm removal persists across reload
    await filterRail
      .getByRole('button', { name: 'Remove saved search SG Platform Hybrid' })
      .click();
    await expect(
      filterRail.getByRole('button', { name: 'SG Platform Hybrid', exact: true }),
    ).toHaveCount(0);

    await page.reload();
    await expect(
      filterRail.getByRole('button', { name: 'SG Platform Hybrid', exact: true }),
    ).toHaveCount(0);
  });
});
