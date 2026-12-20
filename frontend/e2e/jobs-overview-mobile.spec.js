import { disabledJobAutomation } from './jobAutomationFixture';
import { expect, test } from './runtimeGuards';

async function installJobsOverviewMobileMockApi(page) {
  let failNextExport = true;

  const jobs = [
    {
      id: '11111111-1111-4111-8111-111111111111',
      job_id: 'jobsdb:9001',
      title: 'Staff Python Platform Engineer',
      company_id: 'aaaa1111-1111-4111-8111-111111111111',
      company_name: 'FinCore Labs',
      company_industry_code: 'fintech_payments',
      location: 'Central, Hong Kong',
      country_code: 'HK',
      source_site: 'jobsdb',
      origin: 'source',
      employer_kind: 'direct',
      salary_currency: 'HKD',
      effective_salary_currency: 'HKD',
      currency_inferred: false,
      salary_min: 70000,
      salary_max: 90000,
      normalized_monthly_salary_min: 70000,
      normalized_monthly_salary_max: 90000,
      experience_min_years: 6,
      experience_max_years: 8,
      posted_date: '2026-06-15T00:00:00Z',
      skills: ['Python', 'PostgreSQL'],
      employment_types: [{ code: 'full_time', label: 'Full-time', order: 1 }],
      source_classification_paths: [
        {
          id: 'jobsdb:it',
          label: 'Information Technology',
          path: 'Information Technology',
          is_primary: true,
        },
      ],
      alternate_sources: [],
      description: '<p>Build resilient Python platform infrastructure in HK.</p>',
      original_job_url: 'https://hk.jobsdb.com/job/9001',
      created_at: '2026-06-15T00:00:00Z',
      updated_at: '2026-06-16T00:00:00Z',
    },
    {
      id: '22222222-2222-4222-8222-222222222222',
      job_id: 'jobstreet_sg:9002',
      title: 'Senior Cloud Infrastructure Architect',
      company_id: 'bbbb2222-2222-4222-8222-222222222222',
      company_name: 'Harbour Cloud',
      company_industry_code: 'tech_enterprise_saas',
      location: 'Singapore',
      country_code: 'SG',
      source_site: 'jobstreet_sg',
      origin: 'source',
      employer_kind: 'direct',
      salary_currency: 'SGD',
      effective_salary_currency: 'SGD',
      currency_inferred: false,
      salary_min: 12000,
      salary_max: 15000,
      normalized_monthly_salary_min: 12000,
      normalized_monthly_salary_max: 15000,
      experience_min_years: 7,
      experience_max_years: 10,
      posted_date: '2026-06-17T00:00:00Z',
      skills: ['TypeScript'],
      employment_types: [{ code: 'full_time', label: 'Full-time', order: 1 }],
      source_classification_paths: [
        {
          id: 'jobstreet_sg:eng',
          label: 'Engineering',
          path: 'Engineering',
          is_primary: true,
        },
      ],
      alternate_sources: [],
      description: '<p>Scale multi-region cloud infrastructure in Singapore.</p>',
      original_job_url: 'https://sg.jobstreet.com/job/9002',
      created_at: '2026-06-17T00:00:00Z',
      updated_at: '2026-06-17T00:00:00Z',
    },
    {
      id: '33333333-3333-4333-8333-333333333333',
      job_id: 'jobsdb:9003',
      title: 'Graduate Software Engineer',
      company_id: 'aaaa1111-1111-4111-8111-111111111111',
      company_name: 'FinCore Labs',
      company_industry_code: 'fintech_payments',
      location: 'Central, Hong Kong',
      country_code: 'HK',
      source_site: 'jobsdb',
      origin: 'source',
      employer_kind: 'direct',
      salary_currency: 'HKD',
      effective_salary_currency: 'HKD',
      currency_inferred: false,
      salary_min: 28000,
      salary_max: 35000,
      normalized_monthly_salary_min: 28000,
      normalized_monthly_salary_max: 35000,
      experience_min_years: 0,
      experience_max_years: 2,
      posted_date: '2026-06-18T00:00:00Z',
      skills: ['Python'],
      employment_types: [{ code: 'full_time', label: 'Full-time', order: 1 }],
      source_classification_paths: [
        {
          id: 'jobsdb:it',
          label: 'Information Technology',
          path: 'Information Technology',
          is_primary: true,
        },
      ],
      alternate_sources: [],
      description: '<p>Entry-level backend engineering program in Hong Kong.</p>',
      original_job_url: 'https://hk.jobsdb.com/job/9003',
      created_at: '2026-06-18T00:00:00Z',
      updated_at: '2026-06-18T00:00:00Z',
    },
  ];

  const recorded = {
    searchPayloads: [],
    exportPayloads: [],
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

      const fulfillJson = (payload, status = 200, extraHeaders = {}) =>
        route.fulfill({
          status,
          contentType: 'application/json',
          headers: {
            'X-Request-ID': 'req-e2e-jobs-overview',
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

      // Overview endpoints
      if (pathname === '/api/stats/overview' && method === 'GET') {
        return fulfillJson({
          total_jobs: 1420,
          enriched_jobs: 1180,
          eligible_enriched_jobs: 1180,
          ai_eligible_jobs: 1420,
          ineligible_jobs: 0,
          pending_enrichment: 240,
        });
      }

      if (pathname === '/api/ai/automation' && method === 'GET') {
        return fulfillJson(disabledJobAutomation());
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
          failed_jobs: 3,
          failed_items: 3,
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
            {
              code: 'typescript',
              name: 'TypeScript',
              category: 'Languages',
              count: 390,
              prevalence: 33.5,
            },
          ],
        });
      }

      if (pathname === '/api/crawl-jobs/tasks' && method === 'GET') {
        return fulfillJson({
          items: [
            {
              crawl_job_id: 'run-manual-overview-1',
              source_site: 'jobsdb',
              crawl_phase: 'detail',
              crawl_mode: 'headed',
              status: 'manual_action_required',
              persisted_status: 'manual_action_required',
              updated_at: '2026-06-18T08:00:00Z',
              listing_completed: false,
              listing_partial: false,
              listing_condition_count: 0,
              listing_natural_condition_count: 0,
              listing_capped_condition_count: 0,
              authority: {
                authority_kind: 'dispatch_plan',
                dispatch_plan_id: 'dp-overview-1',
                dispatch_plan_fingerprint: 'fp-overview-1',
                plan_state: 'consumed',
                authored_scope: {
                  source_site: 'jobsdb',
                  mode: 'all',
                  classification_ids: [],
                },
                readiness: {
                  status: 'ready',
                  checked_at: '2026-06-18T08:00:00Z',
                },
                resolved_scope: {
                  source_site: 'jobsdb',
                  authored_scope: {
                    source_site: 'jobsdb',
                    mode: 'all',
                    classification_ids: [],
                  },
                  classification_expansion_hash: 'eh1',
                  query_target_count: 1,
                  query_targets: [],
                  selected_classifications: [],
                },
              },
            },
          ],
          total: 1,
          page: 1,
          page_size: 5,
          time_range: 'all',
          refreshed_at: '2026-06-18T08:05:00Z',
        });
      }

      if (pathname === '/api/leads' && method === 'GET') {
        return fulfillJson({
          items: [],
          total: 2,
          page: 1,
          page_size: 5,
          counts_by_status: { pending_review: 2, promoted: 0, dismissed: 0 },
          auto_promote_high_confidence_leads: false,
        });
      }

      // AI & Leads endpoints needed when Overview drills into #/ai-leads
      if (pathname === '/api/ai/pending/filter-options' && method === 'GET') {
        return fulfillJson({ sources: [] });
      }

      if (pathname === '/api/ai/runs' && method === 'GET') {
        return fulfillJson({ runs: [] });
      }

      // Jobs Search & Filter endpoints
      if (pathname === '/api/jobs/search/facets' && method === 'POST') {
        return fulfillJson({
          sources: [
            { id: 'jobsdb', label: 'JobsDB', count: 2, is_selectable: true, order: 0 },
            { id: 'jobstreet_sg', label: 'JobStreet SG', count: 1, is_selectable: true, order: 1 },
          ],
          countries: [
            { id: 'HK', label: 'Hong Kong', count: 2, is_selectable: true, order: 0 },
            { id: 'SG', label: 'Singapore', count: 1, is_selectable: true, order: 1 },
          ],
          employer_kinds: [
            { id: 'direct', label: 'Direct Employers', count: 3, is_selectable: true, order: 0 },
          ],
          company_industries: [],
          employment_types: [
            { id: 'full_time', label: 'Full-time', count: 3, is_selectable: true, order: 0 },
          ],
          source_classifications: [
            {
              id: 'jobsdb:it',
              source: 'jobsdb',
              label: 'Information Technology',
              path: 'Information Technology',
              count: 2,
              is_selectable: true,
              order: 0,
            },
            {
              id: 'jobstreet_sg:eng',
              source: 'jobstreet_sg',
              label: 'Engineering',
              path: 'Engineering',
              count: 1,
              is_selectable: true,
              order: 1,
            },
          ],
        });
      }

      if (pathname === '/api/jobs/filters' && method === 'GET') {
        return fulfillJson({
          locations: ['Central, Hong Kong', 'Singapore'],
          regions: ['HK', 'SG'],
          location_hierarchy: [],
          employment_types: [{ code: 'full_time', label: 'Full-time', order: 1 }],
          source_classifications: [
            {
              id: 'jobsdb:it',
              source: 'jobsdb',
              label: 'Information Technology',
              path: 'Information Technology',
            },
            {
              id: 'jobstreet_sg:eng',
              source: 'jobstreet_sg',
              label: 'Engineering',
              path: 'Engineering',
            },
          ],
          industries: [],
        });
      }

      if (pathname === '/api/job-intelligence/skills/tree' && method === 'GET') {
        return fulfillJson({
          taxonomy: 'skill',
          nodes: [
            {
              code: 'python',
              parent_code: null,
              level: 'skill',
              is_assignable: true,
              order: 0,
              labels: { en: 'Python' },
            },
            {
              code: 'typescript',
              parent_code: null,
              level: 'skill',
              is_assignable: true,
              order: 1,
              labels: { en: 'TypeScript' },
            },
          ],
        });
      }

      if (pathname === '/api/companies/industries' && method === 'GET') {
        return fulfillJson({ industries: [] });
      }

      if (pathname === '/api/companies' && method === 'GET') {
        return fulfillJson({
          items: [],
          total: 0,
          page: 1,
          page_size: 15,
          total_pages: 0,
        });
      }

      if (pathname === '/api/jobs/search' && method === 'POST') {
        recorded.searchPayloads.push(body);
        const primaryLayer = body.scope?.layers?.[0] || {};
        const structured = primaryLayer.structured_filters || {};
        const q = String(primaryLayer.text_expression || '')
          .trim()
          .toLowerCase();

        const filtered = jobs.filter((job) => {
          if (
            q &&
            !`${job.title} ${job.company_name} ${job.description}`
              .toLowerCase()
              .includes(q)
          ) {
            return false;
          }
          if (
            structured.country_code &&
            job.country_code !== String(structured.country_code).toUpperCase()
          ) {
            return false;
          }
          if (
            structured.source_site &&
            job.source_site !== structured.source_site
          ) {
            return false;
          }
          if (
            Array.isArray(structured.source_sites) &&
            structured.source_sites.length > 0 &&
            !structured.source_sites.includes(job.source_site)
          ) {
            return false;
          }
          if (
            structured.effective_salary_currency &&
            job.effective_salary_currency !==
              structured.effective_salary_currency
          ) {
            return false;
          }
          if (
            typeof structured.salary_min === 'number' &&
            (job.normalized_monthly_salary_max ?? 0) < structured.salary_min
          ) {
            return false;
          }
          if (
            typeof structured.salary_max === 'number' &&
            (job.normalized_monthly_salary_min ?? 0) > structured.salary_max
          ) {
            return false;
          }
          if (
            typeof structured.experience_years_from === 'number' &&
            (job.experience_max_years ?? 0) < structured.experience_years_from
          ) {
            return false;
          }
          if (
            typeof structured.experience_years_to === 'number' &&
            (job.experience_min_years ?? 0) > structured.experience_years_to
          ) {
            return false;
          }
          if (
            Array.isArray(structured.source_classification_ids) &&
            structured.source_classification_ids.length > 0 &&
            !(job.source_classification_paths || []).some((path) =>
              structured.source_classification_ids.includes(path.id),
            )
          ) {
            return false;
          }
          if (
            Array.isArray(structured.skill_ids) &&
            structured.skill_ids.length > 0 &&
            !job.skills.some((s) =>
              structured.skill_ids.includes(s.toLowerCase()),
            )
          ) {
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
              { id: 'jobsdb', label: 'JobsDB', count: 2, is_selectable: true, order: 0 },
              { id: 'jobstreet_sg', label: 'JobStreet SG', count: 1, is_selectable: true, order: 1 },
            ],
            countries: [
              { id: 'HK', label: 'HK', count: 2, is_selectable: true, order: 0 },
              { id: 'SG', label: 'SG', count: 1, is_selectable: true, order: 1 },
            ],
            source_classifications: [
              {
                id: 'jobsdb:it',
                source: 'jobsdb',
                label: 'Information Technology',
                path: 'Information Technology',
                count: 2,
                is_selectable: true,
                order: 0,
              },
            ],
          },
        });
      }

      if (pathname === '/api/jobs/search/export' && method === 'POST') {
        recorded.exportPayloads.push(body);
        if (failNextExport) {
          failNextExport = false;
          return fulfillJson(
            { detail: 'Export row limit (10,000) exceeded for current scope.' },
            422,
            { 'X-Request-ID': 'req-e2e-export-422' },
          );
        }
        return route.fulfill({
          status: 200,
          contentType: 'text/csv; charset=utf-8',
          headers: {
            'Content-Disposition': 'attachment; filename="jobs-filtered.csv"',
            'X-Export-Row-Count': '1',
            'X-Request-ID': 'req-e2e-export-200',
          },
          body: 'job_id,title,company_name\njobsdb:9001,Staff Python Platform Engineer,FinCore Labs\n',
        });
      }

      const similarMatch = pathname.match(/^\/api\/jobs\/([^/]+)\/similar$/);
      if (similarMatch && method === 'GET') {
        return fulfillJson({
          recommendations: [],
          result_source: 'similarity',
          source_job_id: decodeURIComponent(similarMatch[1]),
        });
      }

      const jobDetailMatch = pathname.match(/^\/api\/jobs\/([^/]+)$/);
      if (jobDetailMatch && method === 'GET') {
        const id = decodeURIComponent(jobDetailMatch[1]);
        const found = jobs.find((item) => item.id === id);
        return found
          ? fulfillJson(found)
          : fulfillJson({ detail: 'Not found' }, 404);
      }

      return fulfillJson(
        { detail: `Unhandled mocked API route: ${method} ${pathname}` },
        404,
      );
    },
  );

  return { recorded };
}

test.describe('Jobs Filtering/Export, Overview Drill-Downs & Mobile 375x812 E2E', () => {
  test('Jobs: experience years, salary, source classifications, saved searches, and CSV export error/retry recovery', async ({
    page,
  }) => {
    const { recorded } = await installJobsOverviewMobileMockApi(page);
    await page.goto('/#/jobs');

    const jobListbox = page.getByRole('listbox', { name: 'Job postings' });
    await expect(
      jobListbox.getByText('Staff Python Platform Engineer'),
    ).toBeVisible();
    await expect(
      jobListbox.getByText('Senior Cloud Infrastructure Architect'),
    ).toBeVisible();
    await expect(
      jobListbox.getByText('Graduate Software Engineer'),
    ).toBeVisible();

    // 1. Apply source category, currency, salary, and experience filters
    await page.getByLabel('Source Categories').selectOption('jobsdb:it');
    await page.getByLabel('Effective Currency').selectOption('HKD');
    await page.getByLabel('Minimum monthly salary').fill('60000');
    await page.getByLabel('Maximum monthly salary').fill('100000');
    await page.getByLabel('Minimum experience years').fill('5');
    await page.getByLabel('Maximum experience years').fill('8');
    await page.getByRole('button', { name: 'Search' }).click();

    await expect
      .poll(() => {
        const last = recorded.searchPayloads.at(-1);
        return last?.scope?.layers?.[0]?.structured_filters ?? null;
      })
      .toMatchObject({
        source_classification_ids: ['jobsdb:it'],
        effective_salary_currency: 'HKD',
        salary_min: 60000,
        salary_max: 100000,
        experience_years_from: 5,
        experience_years_to: 8,
      });

    await expect(
      jobListbox.getByText('Staff Python Platform Engineer'),
    ).toBeVisible();
    await expect(
      jobListbox.getByText('Senior Cloud Infrastructure Architect'),
    ).toHaveCount(0);
    await expect(
      jobListbox.getByText('Graduate Software Engineer'),
    ).toHaveCount(0);

    // 2. Save filtered search, reset filters, and restore via Saved Searches
    await page.getByLabel('Saved search name').fill('HK Senior Platform');
    await page.getByRole('button', { name: 'Save', exact: true }).click();
    await expect(
      page.getByRole('button', { name: 'HK Senior Platform', exact: true }),
    ).toBeVisible();

    await page.getByRole('button', { name: 'Reset', exact: true }).click();
    await expect(
      jobListbox.getByText('Graduate Software Engineer'),
    ).toBeVisible();

    await page
      .getByRole('button', { name: 'HK Senior Platform', exact: true })
      .click();
    await expect(
      jobListbox.getByText('Graduate Software Engineer'),
    ).toHaveCount(0);
    await expect(
      jobListbox.getByText('Staff Python Platform Engineer'),
    ).toBeVisible();

    // 3. CSV export failure surfaces Diagnostic ID and recovers on Retry
    await page.getByRole('button', { name: 'Export CSV' }).click();
    await expect.poll(() => recorded.exportPayloads.length).toBe(1);

    const exportAlert = page.getByRole('alert');
    await expect(exportAlert).toContainText('Export row limit (10,000) exceeded');
    await exportAlert.getByRole('button', { name: /Technical Details/i }).click();
    await expect(
      exportAlert.getByText('Diagnostic ID: req-e2e-export-422'),
    ).toBeVisible();

    const downloadPromise = page.waitForEvent('download');
    await exportAlert.getByRole('button', { name: 'Retry' }).click();
    const download = await downloadPromise;
    expect(download.suggestedFilename()).toBe('jobs-filtered.csv');
    await expect.poll(() => recorded.exportPayloads.length).toBe(2);
    await expect(page.getByRole('alert')).toHaveCount(0);
    await expect(page.getByRole('button', { name: 'Export CSV' })).toBeEnabled();
  });

  test('Overview drill-downs and Mobile 375x812 keyboard focus, Skip link, and compact Filters sheet', async ({
    page,
  }) => {
    const { recorded } = await installJobsOverviewMobileMockApi(page);

    // 1. Desktop Overview drill-down navigation
    await page.goto('/#/overview');
    await expect(page.getByText('1,420')).toBeVisible();
    await expect(page.getByText('82%')).toBeVisible();
    await expect(
      page.getByRole('button', { name: /3 failed AI enrichment jobs/i }),
    ).toBeVisible();

    await page.getByRole('button', { name: /Python 540/i }).click();
    await expect(page).toHaveURL(/#\/jobs\?.*skill_ids=python/);
    await expect
      .poll(() =>
        recorded.searchPayloads.some((p) =>
          p.scope?.layers?.[0]?.structured_filters?.skill_ids?.includes('python'),
        ),
      )
      .toBe(true);

    await page.goto('/#/overview');
    await page.getByRole('button', { name: /Singapore \(SG\)/i }).click();
    await expect(page).toHaveURL(/#\/jobs\?.*country=SG/);
    await expect(
      page.getByRole('listbox', { name: 'Job postings' }),
    ).toBeVisible();

    await page.goto('/#/overview');
    await page.getByRole('button', { name: /JobsDB 2/i }).click();
    await expect(page).toHaveURL(/#\/jobs\?.*source_site=jobsdb/);
    await expect(
      page.getByRole('listbox', { name: 'Job postings' }),
    ).toBeVisible();

    await page.goto('/#/overview');
    await page
      .getByRole('button', { name: /3 failed AI enrichment jobs/i })
      .click();
    await expect(page).toHaveURL(/#\/ai-leads\?.*tab=jobs/);
    await expect(
      page.getByRole('tab', { name: /Job AI Enrichment/i }),
    ).toBeVisible();

    // 2. Mobile 375x812 responsiveness, Skip to main content, compact Filters sheet & focus trap
    await page.setViewportSize({ width: 375, height: 812 });
    await page.goto('about:blank');
    await page.goto('/#/jobs');
    await expect(
      page
        .getByRole('listbox', { name: 'Job postings' })
        .getByText('Staff Python Platform Engineer'),
    ).toBeVisible();

    const jobsOverflow = await page.evaluate(
      () =>
        document.documentElement.scrollWidth -
        document.documentElement.clientWidth,
    );
    expect(jobsOverflow).toBeLessThanOrEqual(1);

    // Tab to Skip to main content and activate it
    await page.keyboard.press('Tab');
    const skipLink = page.getByRole('link', { name: 'Skip to main content' });
    await expect(skipLink).toBeFocused();
    await page.keyboard.press('Enter');
    await expect(page.locator('#main-content')).toBeFocused();

    // Open compact mobile Filters sheet and verify viewport fit + Escape dismissal + focus restore
    const expandFiltersBtn = page.getByRole('button', {
      name: 'Expand filters',
    });
    await expandFiltersBtn.click();
    const filterDialog = page.getByRole('dialog', { name: 'Job filters' });
    await expect(filterDialog).toBeVisible();
    const filterBox = await filterDialog.boundingBox();
    expect(filterBox).not.toBeNull();
    expect(filterBox.width).toBeLessThanOrEqual(375);

    await filterDialog.getByLabel('Minimum experience years').fill('3');
    await page.keyboard.press('Escape');
    await expect(filterDialog).toBeHidden();
    await expect(expandFiltersBtn).toBeFocused();

    // Mobile AppSidebar keyboard focus trap (Shift+Tab wraps to Settings) & focus restore
    const openMenuBtn = page.getByRole('button', {
      name: 'Open navigation menu',
    });
    await openMenuBtn.click();
    const navDialog = page.getByRole('dialog', { name: 'Navigation menu' });
    await expect(navDialog).toBeVisible();
    const closeDrawerBtn = navDialog.getByRole('button', {
      name: 'Close navigation drawer',
    });
    await expect(closeDrawerBtn).toBeFocused();

    await page.keyboard.press('Shift+Tab');
    await expect(
      navDialog.getByRole('link', { name: 'Settings' }),
    ).toBeFocused();
    await page.keyboard.press('Tab');
    await expect(closeDrawerBtn).toBeFocused();

    await page.keyboard.press('Escape');
    await expect(navDialog).toBeHidden();
    await expect(openMenuBtn).toBeFocused();
  });
});
