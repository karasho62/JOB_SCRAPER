import { expect, test } from './runtimeGuards';
import { expectWorkspaceToFit, installMockApi } from './mockApi.js';

test.describe('Job Intelligence 5-Workspace E2E Workflows', () => {
  test('a) Dual-zone 5-workspace navigation and all legacy hash redirects', async ({ page }) => {
    await installMockApi(page);
    await page.goto('/#dashboard');

    // Legacy #dashboard redirects to #/overview with modern branding
    await expect(page.getByRole('heading', { level: 1, name: 'Overview' })).toBeVisible();
    await expect(page).toHaveURL(/#\/overview$/);
    await expect(page.getByText('Job Intelligence')).toBeVisible();
    await expect(page.getByText('HK & SG Workstation')).toBeVisible();
    await expect(page.getByText(/JobsDB Ops/i)).toHaveCount(0);
    await expect(page.getByText(/Operational overview: Current/i)).toHaveCount(0);
    await expect(page.getByText(/Diagnostic ID/i)).toHaveCount(0);
    await expect(page.getByRole('region', { name: 'Actionable Alerts' })).toHaveCount(0);

    const nav = page.getByRole('navigation', { name: 'Main navigation' });
    await expect(nav.getByRole('link', { name: 'Overview' })).toHaveAttribute('aria-current', 'page');

    // Navigate across all 5 workspaces + Settings footer
    await nav.getByRole('link', { name: 'Jobs' }).click();
    await expect(page).toHaveURL(/#\/jobs/);
    await expect(page.getByText('Staff Python Platform Engineer').first()).toBeVisible();

    await nav.getByRole('link', { name: 'Companies' }).click();
    await expect(page).toHaveURL(/#\/companies/);
    await expect(page.getByRole('heading', { level: 1, name: 'Companies' })).toBeVisible();

    await nav.getByRole('link', { name: 'Collection' }).click();
    await expect(page).toHaveURL(/#\/collection/);
    await expect(page.getByRole('heading', { level: 1, name: 'Collection' })).toBeVisible();

    await nav.getByRole('link', { name: 'AI & Leads' }).click();
    await expect(page).toHaveURL(/#\/ai-leads/);
    await expect(page.getByRole('heading', { level: 1, name: 'AI & Leads' })).toBeVisible();

    await nav.getByRole('link', { name: 'Settings' }).click();
    await expect(page).toHaveURL(/#\/settings/);
    await expect(page.getByRole('heading', { level: 1, name: 'Settings' })).toBeVisible();

    // Verify all legacy hash redirects
    await page.goto('/#crawl-tasks');
    await expect(page).toHaveURL(/#\/collection\?tab=runs/);
    await expect(page.getByRole('tab', { name: 'Crawl Runs' })).toHaveAttribute('aria-selected', 'true');

    await page.goto('/#offertoday-keywords');
    await expect(page).toHaveURL(/#\/collection\?tab=keywords/);
    await expect(page.getByRole('tab', { name: 'Keywords' })).toHaveAttribute('aria-selected', 'true');

    await page.goto('/#settings?section=scraper-pacing');
    await expect(page).toHaveURL(/#\/collection\?tab=pacing/);
    await expect(page.getByRole('tab', { name: /Pacing & Proxy/i })).toHaveAttribute('aria-selected', 'true');

    await page.goto('/#ai?run=run-active-batch');
    await expect(page).toHaveURL(/#\/ai-leads\?tab=jobs&run=run-active-batch/);
    await expect(page.getByRole('tab', { name: 'Job AI Enrichment' })).toHaveAttribute('aria-selected', 'true');

    await page.goto('/#add-job');
    await expect(page).toHaveURL(/#\/jobs\?intake=1/);
    await expect(page.getByRole('dialog')).toBeVisible();
    await expect(page.getByRole('heading', { name: 'Add Job' })).toBeVisible();
  });

  test('b) Jobs Explorer: Meilisearch search, HK/SG & Direct Employers filters, Master-Detail J/K stepping, and + Add Job drawer', async ({
    page,
  }) => {
    const state = await installMockApi(page);
    await page.goto('/#/jobs');

    // Initial Master-Detail split preview displays Job 1
    const detailPane = page.getByLabel('Job detail preview');
    await expect(detailPane.getByRole('heading', { name: 'Staff Python Platform Engineer' })).toBeVisible();

    // J / K keyboard stepping moves selection to Job 2 (with Hiring Contact Evidence) and back
    await page.keyboard.press('j');
    await expect(detailPane.getByRole('heading', { name: 'Founding AI Engineer (Hiring Direct)' })).toBeVisible();
    await expect(detailPane.getByLabel('Hiring Contact Evidence')).toBeVisible();
    await expect(detailPane.getByText('Alex Chan')).toBeVisible();

    await page.keyboard.press('k');
    await expect(detailPane.getByRole('heading', { name: 'Staff Python Platform Engineer' })).toBeVisible();

    // Country SG filter + Direct Employers Only switch + Meilisearch query
    const countryGroup = page.getByRole('group', { name: 'Country' });
    const applyFilters = page.getByRole('button', { name: /Apply Filters/i });
    const initialRequestCount = state.recorded.jobSearchPayloads.length;
    await countryGroup.getByRole('button', { name: /^SG\b/ }).click();
    await expect(applyFilters).toBeEnabled();
    expect(state.recorded.jobSearchPayloads).toHaveLength(initialRequestCount);
    await applyFilters.click();
    await expect(detailPane.getByRole('heading', { name: 'Founding AI Engineer (Hiring Direct)' })).toBeVisible();

    await page.getByRole('switch', { name: 'Direct Employers Only' }).click();
    await applyFilters.click();
    await expect
      .poll(() =>
        state.recorded.jobSearchPayloads.some((payload) => {
          const sf = payload.scope?.layers?.[0]?.structured_filters || {};
          return sf.country_code === 'SG' && sf.employer_kind === 'direct';
        }),
      )
      .toBe(true);

    // Search via sticky search input
    await countryGroup.getByRole('button', { name: /^All\b/ }).click();
    const searchInput = page.getByRole('textbox', { name: 'Search jobs' });
    await searchInput.fill('Python');
    await searchInput.press('Enter');
    await expect
      .poll(() =>
        state.recorded.jobSearchPayloads.some(
          (payload) => payload.scope?.layers?.[0]?.text_expression === 'Python',
        ),
      )
      .toBe(true);

    // + Add Job slide-over drawer submits manual job with Idempotency-Key
    await page.getByRole('button', { name: /Add Job/i }).click();
    const dialog = page.getByRole('dialog');
    await expect(dialog).toBeVisible();
    await dialog.getByLabel(/Job Title/i).fill('Principal Rust Engineer');
    await dialog.getByLabel(/Company Name/i).fill('Harbour Systems');
    await dialog.getByLabel(/^Description/i).fill('Build high-throughput low-latency trading engines.');
    await dialog.getByRole('button', { name: /Save Job/i }).click();

    await expect.poll(() => state.recorded.manualJobPayloads.length).toBe(1);
    expect(state.recorded.manualJobPayloads[0].idempotencyKey).toBeTruthy();
    expect(state.recorded.manualJobPayloads[0].body).toMatchObject({
      title: 'Principal Rust Engineer',
      company: { mode: 'new', name: 'Harbour Systems' },
    });
    await expect(dialog).toBeHidden();
  });

  test('c) Companies Directory: Canonical Employer list and inline 2-level industry + employer_kind override', async ({
    page,
  }) => {
    const state = await installMockApi(page);
    await page.goto('/#/companies');

    await expect(page.getByRole('heading', { level: 1, name: 'Companies' })).toBeVisible();
    const acmeButton = page.getByRole('button', { name: 'Acme Cloud' });
    await expect(acmeButton).toBeVisible();
    const acmeCard = acmeButton.locator('xpath=ancestor::article');
    await expect(acmeCard.getByText('Direct Employer')).toBeVisible();

    // Open Classification / Detail Sheet
    await acmeCard.getByRole('button', { name: /Edit Classification/i }).click();
    const dialog = page.getByRole('dialog');
    await expect(dialog).toBeVisible();
    await expect(dialog.getByText('Acme Cloud HK')).toBeVisible();
    await expect(dialog.getByText('Acme Cloud SG')).toBeVisible();

    // Technical Details collapsed by default
    await expect(dialog.getByText('ce-acme-cloud')).toHaveCount(0);
    await dialog.getByRole('button', { name: 'Technical Details' }).click();
    await expect(dialog.getByText('ce-acme-cloud')).toBeVisible();

    // Apply 2-level industry + employer_kind override
    await dialog.getByLabel('Employer Kind').selectOption('agency');
    await dialog.getByLabel('Industry Sector').selectOption('fintech_financial_services');
    await dialog.getByLabel('Sub-Industry').selectOption('fintech_payments');
    await dialog.getByRole('button', { name: /Save Classification/i }).click();

    await expect.poll(() => state.recorded.companyClassificationPatches.length).toBe(1);
    expect(state.recorded.companyClassificationPatches[0].body).toEqual({
      employer_kind: 'agency',
      primary_industry_code: 'fintech_payments',
    });
    await expect(dialog.getByText('Classification saved')).toBeVisible();

    // Close sheet and confirm card reflects updated classification
    await dialog.getByRole('button', { name: 'Close' }).click();
    await expect(acmeCard.getByText('Recruitment Agency')).toBeVisible();
    await expect(acmeCard.getByText('FinTech & Financial Services › Digital Payments & Wallets')).toBeVisible();
  });

  test('d) Collection Control Plane: Automations, Crawl Runs with Prefect UI & Technical Details, inline Keywords toggle/add, and Pacing & Proxy', async ({
    page,
  }) => {
    const state = await installMockApi(page);
    await page.goto('/#/collection');

    // Tab 1: Automations
    await expect(page.getByRole('heading', { level: 1, name: 'Collection' })).toBeVisible();
    await expect(page.getByText('Morning jobsdb sweep')).toBeVisible();

    // Tab 2: Crawl Runs (Prefect UI link + collapsible Technical Details)
    await page.getByRole('tab', { name: 'Crawl Runs' }).click();
    await expect(page.getByRole('link', { name: /Open in Prefect UI/i })).toHaveAttribute(
      'href',
      'http://127.0.0.1:4200/runs/flow-run/flow-run-abc-123',
    );
    await expect(page.getByText('dp-linkedin-001')).toHaveCount(0);
    await page.getByRole('button', { name: 'Technical Details' }).first().click();
    await expect(page.getByText('dp-linkedin-001')).toBeVisible();

    // Tab 3: Keywords (inline switch toggle + inline Add Keyword)
    await page.getByRole('tab', { name: 'Keywords' }).click();
    await expect(page.getByText('cloud engineer')).toBeVisible();
    await page.getByRole('switch', { name: /Toggle cloud engineer/i }).click();
    await expect.poll(() => state.recorded.keywordPatches.length).toBe(1);
    expect(state.recorded.keywordPatches[0].body).toEqual({ enabled: false });

    await page.getByRole('button', { name: /Add Keyword/i }).click();
    await page.getByLabel(/New keyword text/i).fill('site reliability engineer');
    await page.getByLabel(/New keyword notes/i).fill('HK SRE coverage');
    await page.getByRole('button', { name: /Save Keyword/i }).click();
    await expect.poll(() => state.recorded.keywordPosts.length).toBe(1);
    await expect(page.getByText('site reliability engineer', { exact: true })).toBeVisible();

    // Tab 4: Pacing & Proxy
    await page.getByRole('tab', { name: /Pacing & Proxy/i }).click();
    await expect(page.getByText(/Residential Gateway/i)).toBeVisible();
    await expect(page.getByText(/Sticky Session/i).first()).toBeVisible();
    await page.getByRole('button', { name: /Apply Polite Preset \(All Sources\)/i }).click();
    await expect.poll(() => state.recorded.politePresetPosts.length).toBe(1);
    await expect(page.getByText('Polite anti-rate-limit preset applied.')).toBeVisible();
    await expect(page.getByLabel('JobsDB Min Interval')).toHaveValue('4');
    await expect(page.getByLabel('LinkedIn Min Interval')).toHaveValue('5');
  });

  test('e) AI & Leads (Batch API without lockout + Lead Inbox triage), Overview exception-first KPIs, and Settings', async ({
    page,
  }) => {
    const state = await installMockApi(page, { alertsEnabled: true });

    // 1. Overview KPIs + Exception-First alert strip
    await page.goto('/#/overview');
    await expect(page.getByText(/^(Active|Published) Jobs$/)).toBeVisible();
    await expect(page.getByText('1,420')).toBeVisible();
    await expect(page.getByText('88%')).toBeVisible();
    const alertRegion = page.getByRole('region', { name: 'Actionable Alerts' });
    await expect(alertRegion).toBeVisible();
    await expect(alertRegion.getByText(/3 failed AI enrichment jobs/i)).toBeVisible();
    await expect(alertRegion.getByText(/2 hiring leads pending review/i)).toBeVisible();

    // 2. AI & Leads: Launch Batch API run with ZERO lockout wall
    await page.getByRole('link', { name: 'AI & Leads' }).click();
    await expect(page.getByRole('heading', { level: 1, name: 'AI & Leads' })).toBeVisible();
    await expect(page.getByText(/I have reviewed current runs/i)).toHaveCount(0);

    await page.getByRole('button', { name: /Batch API \(50% Cost\)/i }).click();
    await page.getByRole('button', { name: /Launch Run/i }).click();
    await expect.poll(() => state.recorded.aiRunPosts.length).toBe(1);
    expect(state.recorded.aiRunPosts[0].execution_mode).toBe('batch');

    // Switch to LinkedIn Lead Inbox: Promote lead-1 and Dismiss lead-2
    await page.getByRole('tab', { name: /LinkedIn Lead Inbox/i }).click();
    await expect(page.getByText('Senior Backend Engineer')).toBeVisible();
    await expect(page.getByText('Cloud Architect')).toBeVisible();

    const firstLeadCard = page.getByText('Senior Backend Engineer').locator('xpath=ancestor::article');
    await firstLeadCard.getByRole('button', { name: 'Promote', exact: true }).click();
    await expect.poll(() => state.recorded.leadPromotes.length).toBe(1);
    expect(state.recorded.leadPromotes[0].leadId).toBe('lead-1');

    const secondLeadCard = page.getByText('Cloud Architect').locator('xpath=ancestor::article');
    await secondLeadCard.getByRole('button', { name: 'Dismiss', exact: true }).click();
    await expect.poll(() => state.recorded.leadDismisses.length).toBe(1);
    expect(state.recorded.leadDismisses[0].leadId).toBe('lead-2');

    // 3. Settings: LLM Providers, Proxy Policy, Search & Orchestration, Lead Inbox Auto-Promote toggle
    await page.getByRole('link', { name: 'Settings' }).click();
    await expect(page.getByRole('heading', { level: 1, name: 'Settings' })).toBeVisible();
    await expect(page.getByRole('tab', { name: 'LLM Providers' })).toHaveAttribute('aria-selected', 'true');

    await page.getByRole('tab', { name: 'Proxy Policy' }).click();
    await expect(page.getByText(/Direct \/ Static Only/i)).toBeVisible();

    await page.getByRole('tab', { name: /Search & Orchestration/i }).click();
    await expect(page.getByText(/Prefect 3/i).first()).toBeVisible();

    await page.getByRole('tab', { name: 'Lead Inbox Policy' }).click();
    const autoPromoteSwitch = page.getByRole('switch', { name: 'Auto-Promote High-Confidence Leads' });
    await expect(autoPromoteSwitch).toHaveAttribute('aria-checked', 'false');
    await autoPromoteSwitch.click();
    await expect.poll(() => state.recorded.aiSettingsPuts.length).toBe(1);
    expect(state.recorded.aiSettingsPuts[0]).toEqual({
      auto_promote_high_confidence_leads: true,
    });
    await expect(autoPromoteSwitch).toHaveAttribute('aria-checked', 'true');
  });
});


test('Mobile jobs keeps filters staged, opens one job at a time and restores the list', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const state = await installMockApi(page);
  const detailReads = [];
  page.on('request', (request) => {
    if (/\/api\/jobs\/[0-9a-f-]{36}(?:\/similar)?$/.test(new URL(request.url()).pathname)) {
      detailReads.push(request.url());
    }
  });
  await page.goto('/#/jobs');
  const first = page.getByRole('option', { name: /Staff Python Platform Engineer/ });
  await expect(first).toBeInViewport();
  await expect(page.getByLabel('Job detail preview')).toHaveCount(0);
  await expect(page.getByRole('complementary', { name: 'Job filters' })).toHaveCount(0);
  expect(detailReads).toHaveLength(0);
  await first.click();
  const dialog = page.getByRole('dialog', { name: 'Job details' });
  await expect(dialog.getByRole('heading', { name: 'Staff Python Platform Engineer' })).toBeVisible();
  await expect.poll(() => detailReads.length).toBeGreaterThan(0);
  await expect(page).toHaveURL(/job_id=11111111/);
  await page.goBack();
  await expect(dialog).toHaveCount(0);
  await expect(first).toBeFocused();

  const requests = state.recorded.jobSearchPayloads.length;
  await page.getByRole('button', { name: 'Expand filters' }).click();
  const filters = page.getByRole('dialog', { name: 'Job filters' });
  await filters.getByRole('group', { name: 'Country' }).getByRole('button', { name: /^SG\b/ }).click();
  await page.keyboard.press('Escape');
  await expect(filters).toHaveCount(0);
  expect(state.recorded.jobSearchPayloads).toHaveLength(requests);
  await page.getByRole('button', { name: 'Expand filters' }).click();
  await filters.getByRole('button', { name: /Apply Filters/ }).click();
  await expect(filters).toHaveCount(0);
  const next = page.getByRole('option', { name: /Founding AI Engineer/ });
  await expect(next).toBeInViewport();
  await expect(first).toHaveCount(0);
  await next.click();
  await expect(dialog.getByRole('heading', { name: /Founding AI Engineer/ })).toBeVisible();
  await page.reload();
  await expect(dialog.getByRole('heading', { name: /Founding AI Engineer/ })).toBeVisible();
  await dialog.getByRole('button', { name: 'Close', exact: true }).click();
  await expect(dialog).toHaveCount(0);
  await expect(next).toBeInViewport();
  await page.setViewportSize({ width: 1440, height: 900 });
  await expect(page.getByRole('complementary', { name: 'Job filters' })).toBeVisible();
  await expect(page.getByLabel('Job detail preview')).toBeVisible();
});


test('Mobile crawl runs loads only the chosen inspector and recovers from an event error', async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 780 });
  await installMockApi(page);
  const reads = [];
  page.on('request', (request) => {
    const path = new URL(request.url()).pathname;
    if (path.endsWith('/tasks/run-1') || path.endsWith('/run-1/events')) reads.push(path);
  });
  await page.route('**/api/crawl-jobs/run-1/events?*', (route) =>
    route.fulfill({ status: 503, json: { detail: 'Temporary event outage' } }), { times: 1 });
  await page.goto('/#/collection');
  await page.getByRole('tab', { name: 'Crawl Runs' }).click();
  const row = page.getByRole('button', { name: /LinkedIn.*Listing.*Completed/i });
  await expect(row).toBeInViewport();
  await expect(row).toHaveAttribute('aria-haspopup', 'dialog');
  await expect(page.getByRole('dialog')).toHaveCount(0);
  expect(reads).toHaveLength(0);
  await row.click();
  const inspector = page.getByRole('dialog', { name: 'Crawl run details' });
  await expect(inspector).toBeInViewport();
  await expect(inspector.getByRole('alert')).toContainText(/Temporary event outage/);
  await expect(inspector.getByText('No events recorded yet.')).toHaveCount(0);
  await inspector.getByRole('button', { name: 'Retry' }).click();
  await expect(inspector.getByRole('alert')).toHaveCount(0);
  await expect(inspector.getByRole('link', { name: /Open in Prefect UI/ })).toBeVisible();
  await inspector.getByRole('button', { name: 'Technical Details' }).first().click();
  await expect(inspector.getByText('dp-linkedin-001')).toBeVisible();
  expect(await inspector.evaluate((el) => el.scrollWidth - el.clientWidth)).toBeLessThanOrEqual(1);
  expect(reads.filter((path) => path.endsWith('/tasks/run-1'))).toHaveLength(1);
  expect(reads.filter((path) => path.endsWith('/run-1/events'))).toHaveLength(2);
  await page.keyboard.press('Escape');
  await expect(inspector).toHaveCount(0);
  await expect(row).toBeFocused();
  await page.getByRole('combobox', { name: 'Filter runs by status' }).selectOption('manual_action_required');
  await expect(page.getByText('No crawl runs match the current filters.')).toBeVisible();
  await expect(page.getByRole('dialog')).toHaveCount(0);
  await expect(page.getByText('dp-linkedin-001')).toHaveCount(0);
});


test('Run inspector counts retries separately and keeps its selection on refresh', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 860 });
  await installMockApi(page);
  const failed = {
    crawl_job_id: 'run-offertoday',
    source_site: 'offertoday',
    crawl_phase: 'listing',
    crawl_mode: 'headless',
    status: 'failed',
    persisted_status: 'failed',
    queued_at: '2026-11-29T07:00:00Z',
    updated_at: '2026-11-29T07:10:00Z',
    listing_workload: {
      pages_requested: 1, page_attempts: 3, pages_succeeded: 0,
      estimated_max_pages: 8, run_page_cap: 4, query_target_count: 2, page_depth: 4,
    },
  };
  let addNewer = false;
  await page.route('**/api/crawl-jobs/tasks?*', (route) => {
    const items = addNewer ? [{ ...failed, crawl_job_id: 'new-id', source_site: 'linkedin' }, failed] : [failed];
    return route.fulfill({ json: { items, page: 1, page_size: 20, total: items.length, refreshed_at: '2026-11-29T07:30:00Z' } });
  });
  await page.route('**/api/crawl-jobs/tasks/run-offertoday', (route) =>
    route.fulfill({ json: { run: failed, persisted_status: 'failed', queued_at: failed.queued_at, updated_at: failed.updated_at, actions: [] } }));
  await page.route('**/api/crawl-jobs/run-offertoday', (route) =>
    route.fulfill({ json: { ...failed, events: [] } }));
  await page.route('**/api/crawl-jobs/run-offertoday/events?*', (route) => {
    const summary = new URL(route.request().url()).searchParams.get('view') === 'summary';
    return route.fulfill({
      status: summary ? 200 : 400,
      json: {
        events: [{
          id: 5, sequence_no: 5, event_type: 'crawl.listing_page_attempt',
          crawl_job_id: failed.crawl_job_id, created_at: failed.updated_at, emitted_by: 'offertoday',
          payload: { page: 1, attempt: 3, classification: 'invalid_payload', api_code: 4321 },
        }],
        total: 5,
      },
    });
  });
  await page.goto('/#/collection?tab=runs');
  const metrics = page.getByLabel('Listing workload');
  for (const [label, value] of [['Pages Requested', '1 / 4'], ['Successful Pages', '0'], ['Retries', '2'], ['Total Attempts', '3']]) {
    await expect(metrics.locator('div').filter({ hasText: label }).locator('dd')).toHaveText(value);
  }
  await expect(page.getByText(/Page 1 · Attempt 3/)).toBeVisible();
  await expect(page.getByText('Invalid Payload · API 4321')).toBeVisible();
  addNewer = true;
  await page.getByRole('button', { name: 'Refresh crawl runs' }).click();
  await expect(page.getByRole('button', { name: /LinkedIn.*Listing.*Failed/i })).toBeVisible();
  await expect(page.getByRole('button', { name: /OfferToday.*Listing.*Failed/i })).toHaveAttribute('aria-current', 'true');
  await expect(page.getByText(/Page 1 · Attempt 3/)).toBeVisible();
});

test('Narrow workspace navigation keeps every tab and active form in view', async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 740 });
  await installMockApi(page, { alertsEnabled: true });
  const main = page.getByRole('main');
  await page.goto('/#/settings');
  for (const name of ['LLM Providers', 'Proxy Policy', 'Search & Orchestration', 'Lead Inbox Policy']) {
    const tab = page.getByRole('tab', { name });
    await tab.click();
    await expect(tab).toHaveAttribute('aria-selected', 'true');
    await expectWorkspaceToFit(main, name);
  }

  await page.goto('/#/ai-leads');
  for (const name of ['Job AI Enrichment', 'Canonical Employer AI', 'LinkedIn Lead Inbox']) {
    const tab = page.getByRole('tab', { name: new RegExp(name) });
    await tab.click();
    await expect(tab).toHaveAttribute('aria-selected', 'true');
    if (name === 'LinkedIn Lead Inbox') await expect(page.getByText('Senior Backend Engineer')).toBeVisible();
    await expectWorkspaceToFit(main, name);
  }
  await page.setViewportSize({ width: 768, height: 920 });
  const query = page.getByLabel('Discovery Query');
  await expect(query).toBeVisible();
  expect(await query.evaluate((node) => node.clientWidth)).toBeGreaterThan(200);
  await expectWorkspaceToFit(main, 'Lead discovery next to the sidebar');
  await page.setViewportSize({ width: 320, height: 740 });

  await page.goto('/#/companies');
  await expect(page.getByRole('button', { name: 'Acme Cloud' })).toBeVisible();
  await expectWorkspaceToFit(main, 'Company cards and filters');
  await page.getByRole('button', { name: 'Edit Classification' }).first().click();
  const dialog = page.getByRole('dialog');
  await expect(dialog.getByText('Acme Cloud HK')).toBeVisible();
  await expectWorkspaceToFit(dialog, 'Employer classification');
  await page.keyboard.press('Escape');
  await expect(dialog).toBeHidden();
});

test('Narrow collection dialogs and keyword controls stay within the viewport', async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 740 });
  await installMockApi(page);
  await page.goto('/#/collection');
  await expect(page.getByText('Morning jobsdb sweep')).toBeVisible();
  const main = page.getByRole('main');
  await expectWorkspaceToFit(main, 'Scheduled crawls');
  for (const name of ['Run Once', 'New Schedule', 'Multi-Source Launch']) {
    await page.getByRole('button', { name, exact: true }).first().click();
    const dialog = page.getByRole('dialog');
    await expect(dialog).toBeVisible();
    await expectWorkspaceToFit(dialog, name);
    await page.keyboard.press('Escape');
    await expect(dialog).toBeHidden();
  }

  await page.getByRole('tab', { name: 'Keywords' }).click();
  await expect(page.getByText('cloud engineer')).toBeVisible();
  await page.getByRole('button', { name: 'Add Keyword' }).click();
  await expect(page.getByLabel(/New keyword text/i)).toBeVisible();
  await expectWorkspaceToFit(main, 'Keywords');
  await page.getByRole('tab', { name: 'Pacing & Proxy' }).click();
  await expect(page.getByText(/Residential Gateway/i)).toBeVisible();
  await expectWorkspaceToFit(main, 'Pacing');
});

test('Multi-source plans and pending receipts fit on phones and open the correct run', async ({ page }) => {
  await installMockApi(page);
  const sources = [
    ['jobsdb', 'JobsDB', 120],
    ['ctgoodjobs', 'CTgoodjobs', 0],
    ['offertoday', 'OfferToday', 19],
    ['linkedin', 'LinkedIn Jobs', 6],
  ].map(([site, label, backlog]) => ({
    source_site: site, label, pending_detail_count: backlog, active_run_count: 0,
    has_active_detail_conflict: false, active_detail_crawl_job_id: null,
    default_crawl_mode: 'headless', default_max_pages: 3,
    supported_crawl_modes: site === 'linkedin' ? ['headless'] : ['headless', 'headed'],
    is_browser_backed: site !== 'linkedin', lightweight_page_mode: site === 'jobsdb',
    listing_concurrency: 2, detail_concurrency: 3,
  }));
  const budget = { global_browser_worker_budget: 6, active_browser_workers: 2, queued_browser_workers: 1 };
  const submissions = [];
  await page.route('**/api/dispatch-plans/multi-source/backlog-summary', (route) =>
    route.fulfill({ json: { ...budget, sources } }));
  await page.route('**/api/dispatch-plans/multi-source/preview', (route) => {
    const body = route.request().postDataJSON();
    const rows = body.sources.map((spec) => {
      const source = sources.find((item) => item.source_site === spec.source_site);
      const ready = source.pending_detail_count > 0;
      return {
        ...spec, crawl_phase: body.phase, status: ready ? 'ready' : 'skipped_empty',
        reason: ready ? null : 'No eligible detail targets found in backlog.',
        backlog_eligible_count: source.pending_detail_count,
        selected_target_count: Math.min(source.pending_detail_count, spec.detail_run_cap ?? Infinity),
        listing_concurrency: 2, detail_concurrency: 3, is_browser_backed: source.is_browser_backed,
        lightweight_page_mode: source.lightweight_page_mode, max_pages: null,
        browser_slots_requested: ready && source.is_browser_backed ? 3 : 0,
        plan_id: ready ? `plan-${spec.source_site}` : null,
        plan_fingerprint: ready ? `fp-${spec.source_site}` : null,
        confirmation_token: ready ? `confirm-${spec.source_site}` : null,
        expires_at: ready ? new Date(Date.now() + 900_000).toISOString() : null,
      };
    });
    return route.fulfill({ json: { ...budget, phase: body.phase, ready_count: 3, skipped_count: 1,
      total_browser_slots_requested: 6, rows } });
  });
  await page.route('**/api/dispatch-plans/multi-source/dispatch', (route) => {
    submissions.push(route.request().postDataJSON());
    return route.fulfill({ status: 202, json: {
      dispatched_count: 1, skipped_count: 1, unconfirmed_count: 1, failed_count: 0,
      results: [
        { source_site: 'jobsdb', plan_id: 'plan-jobsdb', status: 'dispatched', crawl_job_id: 'run-jobsdb', reason: null },
        { source_site: 'offertoday', plan_id: 'plan-offertoday', status: 'skipped_conflict', crawl_job_id: null,
          reason: `Active run ${'x'.repeat(180)}` },
        { source_site: 'linkedin', plan_id: 'plan-linkedin', status: 'unconfirmed', crawl_job_id: 'run-1', reason: null },
      ],
    } });
  });
  await page.setViewportSize({ width: 320, height: 740 });
  await page.goto('/#/collection');
  await page.getByRole('button', { name: 'Multi-Source Launch', exact: true }).click();
  const dialog = page.getByRole('dialog');
  async function checkTables(step) {
    for (const width of [768, 1280, 320]) {
      await page.setViewportSize({ width, height: 740 });
      await expectWorkspaceToFit(dialog, step);
      const extra = await dialog.locator('table').evaluateAll((tables) =>
        tables.map(({ parentElement: box }) => box.scrollWidth - box.clientWidth));
      expect(extra.length).toBeGreaterThan(0);
      expect(Math.max(...extra), `${step} at ${width}px`).toBeLessThanOrEqual(1);
    }
  }
  await dialog.getByRole('button', { name: 'Select All Backlogged Sources' }).click();
  await dialog.getByLabel('Select CTgoodjobs', { exact: true }).check();
  await dialog.getByLabel('JobsDB Detail Cap', { exact: true }).fill('7');
  await checkTables('Source selection');
  await dialog.getByRole('button', { name: 'Preview Launch Plans' }).click();
  const preview = dialog.getByLabel('Multi-Source Launch Preview Results');
  await expect(preview).toBeFocused();
  await expect(preview.getByText('3 ready')).toBeInViewport();
  await expect(preview.getByText('7 / 120 eligible', { exact: false })).toBeVisible();
  await checkTables('Prepared plans');
  await dialog.getByRole('button', { name: 'Dispatch Ready Plans' }).click();
  const result = dialog.getByLabel('Multi-Source Launch Dispatch Summary');
  await expect(result).toBeFocused();
  await expect(result.getByText('Unconfirmed: 1')).toBeInViewport();
  await expect(result.getByText(/Check this run before/)).toBeVisible();
  expect(submissions).toHaveLength(1);
  expect(submissions[0].items.map((item) => item.source_site)).toEqual(['jobsdb', 'offertoday', 'linkedin']);
  await checkTables('Dispatch outcomes');
  await result.getByRole('button', { name: /Inspect Run for LinkedIn/ }).click();
  const inspector = page.getByRole('dialog', { name: 'Crawl run details' });
  await expect(inspector).toBeInViewport();
  await inspector.getByRole('button', { name: 'Technical Details' }).first().click();
  await expect(inspector.getByText('dp-linkedin-001')).toBeVisible();
});

test('Keyword packs page across all terms and keep mobile row actions in reach', async ({ page }) => {
  const state = await installMockApi(page);
  const seed = state.offerTodayKeywords[0];
  state.offerTodayKeywords = Array.from({ length: 127 }, (_, index) => ({
    ...seed,
    id: `qa-term-${index}`,
    keyword: `Platform ${index}`,
    normalized_keyword: `platform ${index}`,
    notes: index === 126 ? 'Last review term' : index === 0 ? 'x'.repeat(240) : '',
  }));
  await page.setViewportSize({ width: 320, height: 800 });
  await page.goto('/#/collection');
  await page.getByRole('tab', { name: 'Keywords' }).click();
  const main = page.getByRole('main');
  const table = page.getByRole('table', { name: 'Keyword entries' });
  const pagePicker = page.getByLabel('Keywords page', { exact: true });
  await expect(table.locator('tbody tr')).toHaveCount(30);
  await expectWorkspaceToFit(main, 'Keyword pack with long notes');
  await page.getByRole('button', { name: 'Next Keywords page' }).click();
  await expect(table.getByText('Platform 30', { exact: true })).toBeVisible();
  await pagePicker.selectOption('5');
  await expect(table.locator('tbody tr')).toHaveCount(7);
  await page.getByRole('button', { name: 'Edit Platform 126', exact: true }).click();
  await expect(page.getByLabel('Edit notes for Platform 126')).toHaveValue('Last review term');
  await expectWorkspaceToFit(main, 'Mobile keyword editing');
  await page.getByRole('button', { name: 'Cancel', exact: true }).click();
  await page.getByLabel('Search keywords').fill('Last review');
  await expect(table.locator('tbody tr')).toHaveCount(1);
  await expect(table.getByText('Platform 126', { exact: true })).toBeVisible();
  await page.getByLabel('Search keywords').clear();
  await expect(pagePicker).toHaveValue('1');
  for (const width of [768, 1024, 1280]) {
    await page.setViewportSize({ width, height: 800 });
    await expectWorkspaceToFit(main, `Keyword pack at ${width}px`);
  }
});
