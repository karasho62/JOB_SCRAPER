import { expect, test } from '@playwright/test';
import { installMockApi } from './mockApi.js';

test.describe('Critical Operator Regression Flows (#386)', () => {
  test('Jobs: 2-level industry & skill filters, Related Jobs, 1-click Enrich, Edit Job (PATCH), and CSV export', async ({
    page,
  }) => {
    const state = await installMockApi(page, {
      includeManualJob: true,
      similarRecommendations: {
        '11111111-1111-4111-8111-111111111111': [
          {
            id: '22222222-2222-4222-8222-222222222222',
            job_id: 'social_post:li-42',
            title: 'Founding AI Engineer (Hiring Direct)',
            company_name: 'Harbour AI',
            location: 'Marina Bay, Singapore',
          },
        ],
      },
    });

    await page.goto('/#/jobs');
    const detailPane = page.getByLabel('Job detail preview');
    await expect(
      detailPane.getByRole('heading', { name: 'Staff Python Platform Engineer' }),
    ).toBeVisible();

    // 1. Related Jobs recommendation click selects recommended job
    const relatedSection = detailPane.getByRole('region', { name: 'Related jobs' });
    await expect(relatedSection).toBeVisible();
    await relatedSection
      .getByRole('button', { name: /Founding AI Engineer \(Hiring Direct\)/ })
      .click();
    await expect(
      detailPane.getByRole('heading', { name: 'Founding AI Engineer (Hiring Direct)' }),
    ).toBeVisible();

    // 2. 1-click Enrich This Job
    await detailPane.getByRole('button', { name: /Enrich This Job/i }).click();
    await expect.poll(() => state.recorded.jobEnrichPayloads.length).toBe(1);
    expect(state.recorded.jobEnrichPayloads[0]).toMatchObject({
      job_id: '22222222-2222-4222-8222-222222222222',
      job_ids: ['22222222-2222-4222-8222-222222222222'],
      limit: 1,
    });
    await expect(detailPane.getByText('Enrichment queued for this job.')).toBeVisible();

    // 3. 2-level Company Industry + Skill filters
    const filterRail = page.getByRole('complementary', { name: 'Job filters' });
    await filterRail.getByRole('combobox', { name: 'Company Industry' }).click();
    await page.getByRole('option', { name: /AI, Data & Cloud/ }).click();

    await filterRail.getByRole('combobox', { name: 'Filter by skill' }).click();
    await page.getByRole('option', { name: 'TypeScript', exact: true }).click();
    await page.keyboard.press('Escape');

    await page.getByRole('button', { name: /Apply Filters/i }).click();
    await expect
      .poll(() =>
        state.recorded.jobSearchPayloads.some((payload) => {
          const sf = payload.scope?.layers?.[0]?.structured_filters || {};
          return (
            sf.company_industry_code === 'tech_ai_data' &&
            Array.isArray(sf.skill_ids) &&
            sf.skill_ids.includes('typescript')
          );
        }),
      )
      .toBe(true);

    const activeFilters = page.getByLabel('Active filters');
    await expect(
      activeFilters.getByText('Industry: Technology & Software › AI, Data & Cloud'),
    ).toBeVisible();
    await expect(activeFilters.getByText('Skill: TypeScript')).toBeVisible();

    // Reset filters to show manual job
    await activeFilters.getByRole('button', { name: 'Reset filters' }).click();
    const manualOption = page.getByRole('option', { name: /Principal Go Architect/ });
    await expect(manualOption).toBeVisible();
    await manualOption.click();

    // 4. Edit Job (PATCH /api/jobs/manual/{job_id})
    const editButton = detailPane.getByRole('button', { name: /Edit Job/i });
    await expect(editButton).toBeVisible();
    await editButton.click();

    const dialog = page.getByRole('dialog');
    await expect(dialog.getByRole('heading', { name: 'Edit Job' })).toBeVisible();
    await dialog.getByLabel(/Job Title/i).fill('Principal Go Systems Architect');
    await dialog.getByRole('button', { name: /Save Changes/i }).click();

    await expect.poll(() => state.recorded.manualJobPatches.length).toBe(1);
    expect(state.recorded.manualJobPatches[0].jobId).toBe(
      '33333333-3333-4333-8333-333333333333',
    );
    expect(state.recorded.manualJobPatches[0].idempotencyKey).toBeTruthy();
    expect(state.recorded.manualJobPatches[0].body.title).toBe(
      'Principal Go Systems Architect',
    );
    await expect(dialog).toBeHidden();
    await expect(
      detailPane.getByRole('heading', { name: 'Principal Go Systems Architect' }),
    ).toBeVisible();

    // 5. CSV export
    const downloadPromise = page.waitForEvent('download');
    await page.getByRole('button', { name: /Export CSV/i }).click();
    const download = await downloadPromise;
    expect(download.suggestedFilename()).toBe('jobs-export.csv');
    expect(state.recorded.jobExportPayloads).toHaveLength(1);
  });

  test('Companies & Employer AI: single-company Enrich Description, batch enrichment with Retry Failed, and run items', async ({
    page,
  }) => {
    const state = await installMockApi(page);
    await page.goto('/#/companies');

    // 1. Single-company Enrich Description on unenriched employer (Michael Page)
    const michaelButton = page.getByRole('button', { name: 'Michael Page' });
    const michaelCard = michaelButton.locator('xpath=ancestor::article');
    await michaelCard.getByRole('button', { name: /Edit Classification/i }).click();

    const dialog = page.getByRole('dialog');
    await expect(dialog).toBeVisible();
    await dialog.getByRole('button', { name: 'Enrich Description' }).click();

    await expect.poll(() => state.recorded.companyEnrichSingles.length).toBe(1);
    expect(state.recorded.companyEnrichSingles[0]).toEqual({
      companyId: '33333333-3333-4333-8333-333333333333',
      force: false,
    });
    await expect(
      dialog.getByText('Cloud-native engineering employer operating across HK and SG.'),
    ).toBeVisible();
    await expect(
      dialog.getByRole('button', { name: 'Regenerate Description' }),
    ).toBeVisible();
    await dialog.getByRole('button', { name: 'Close' }).click();

    // 2. Batch Enrich Missing Companies + Retry Failed
    await page.getByLabel('Company enrichment batch size').fill('15');
    await page.getByRole('button', { name: /Enrich Missing Companies/i }).click();

    await expect.poll(() => state.recorded.companyEnrichStarts.length).toBe(1);
    expect(state.recorded.companyEnrichStarts[0]).toMatchObject({
      mode: 'generate_missing',
      requested_limit: 15,
    });

    const failureAlert = page.getByRole('alert');
    await expect(failureAlert.getByText(/1 failed company/i)).toBeVisible();
    await failureAlert.getByRole('button', { name: /Retry Failed/i }).click();

    await expect.poll(() => state.recorded.companyEnrichRetries.length).toBe(1);
    expect(state.recorded.companyEnrichRetries[0]).toBe('comp-run-1');
    await expect(page.getByText(/1 failed company/i)).toHaveCount(0);

    // 3. Navigate to AI & Leads -> Canonical Employer AI and inspect run items
    await page.goto('/#/ai-leads?tab=employers');
    await expect(page.getByText('Current Employer Run')).toBeVisible();
    await page.getByRole('button', { name: 'View Items' }).click();
    await expect(
      page.getByText('22222222-2222-4222-8222-222222222222'),
    ).toBeVisible();
    await expect(page.getByText('Temporary provider timeout')).toBeVisible();
  });

  test('AI & Leads: Job AI Run items/stop/retry, LinkedIn Social CDP Capture, manual post ingest, and triage', async ({
    page,
  }) => {
    const state = await installMockApi(page, {
      enableLeads: true,
      initialAiRuns: [
        {
          id: 'run-live-1',
          status: 'running',
          total_items: 20,
          pending_items: 12,
          completed_items: 8,
          failed_items: 0,
          excluded_items: 0,
          execution_mode: 'interactive',
          current_job_title: 'Senior Go Engineer',
        },
        {
          id: 'run-failed-1',
          status: 'completed_with_failures',
          total_items: 10,
          pending_items: 0,
          completed_items: 8,
          failed_items: 2,
          excluded_items: 0,
          execution_mode: 'batch',
          provider_batch_id: 'msgbatch_fail_001',
        },
      ],
      aiRunItemsByRunId: {
        'run-failed-1': [
          {
            id: 'item-fail-1',
            run_id: 'run-failed-1',
            job_id: 'jobsdb:failed-901',
            position: 1,
            status: 'failed',
            error_message: 'Schema validation mismatch',
          },
        ],
      },
    });

    await page.goto('/#/ai-leads');

    // 1. Job AI Runs: Stop active run, View Items & Retry Failed on failed run
    const liveCard = page.locator('article').filter({ hasText: 'Interactive' });
    const failedCard = page.locator('article').filter({ hasText: 'Batch API' });

    await failedCard.getByRole('button', { name: 'View Items' }).click();
    await expect(failedCard.getByText('jobsdb:failed-901')).toBeVisible();
    await expect(failedCard.getByText('Schema validation mismatch')).toBeVisible();

    await liveCard.getByRole('button', { name: 'Stop', exact: true }).click();
    await expect.poll(() => state.recorded.aiRunStops.length).toBe(1);
    expect(state.recorded.aiRunStops[0]).toBe('run-live-1');
    await expect(liveCard.getByText('Stopped')).toBeVisible();

    await failedCard.getByRole('button', { name: /Retry Failed/i }).click();
    await expect.poll(() => state.recorded.aiRunRetries.length).toBe(1);
    expect(state.recorded.aiRunRetries[0]).toBe('run-failed-1');
    await expect(failedCard.getByText('10 / 10 completed')).toBeVisible();

    // 2. LinkedIn Lead Inbox: SocialCapturePanel CDP open, Watchlist config, Run Watchlist Capture
    await page.getByRole('tab', { name: /LinkedIn Lead Inbox/i }).click();
    const socialSection = page.getByRole('region', {
      name: 'Local LinkedIn Social Capture',
    });
    await expect(socialSection.getByText('Login Required')).toBeVisible();
    const runCaptureBtn = socialSection.getByRole('button', {
      name: 'Run Watchlist Capture',
    });
    await expect(runCaptureBtn).toBeDisabled();

    await socialSection
      .getByRole('button', { name: 'Open LinkedIn Browser' })
      .click();
    await expect(socialSection.getByText('Logged In & Ready')).toBeVisible();
    await expect(runCaptureBtn).toBeEnabled();

    await socialSection
      .getByRole('button', { name: /Watchlist & Schedule/i })
      .click();
    const watchlistSheet = page.getByRole('dialog');
    await expect(
      watchlistSheet.getByRole('heading', { name: /Watchlist, Safety Caps/i }),
    ).toBeVisible();
    await watchlistSheet
      .getByLabel(/Watchlist Search Queries/i)
      .fill('"We are hiring" "Hong Kong" engineer\n"Hiring" "Singapore" rust');
    await watchlistSheet.getByRole('button', { name: 'Save Watchlist' }).click();

    await expect.poll(() => state.recorded.socialCaptureConfigs.length).toBe(1);
    expect(state.recorded.socialCaptureConfigs[0].queries).toEqual([
      '"We are hiring" "Hong Kong" engineer',
      '"Hiring" "Singapore" rust',
    ]);
    await expect(socialSection.getByText(/Saved watchlist \(2 queries/)).toBeVisible();

    await runCaptureBtn.click();
    await expect.poll(() => state.recorded.socialCaptureTriggers).toBe(1);
    await expect(
      socialSection.getByText(/Watchlist capture finished: 3 post\(s\) ingested/),
    ).toBeVisible();

    // 3. Manual Post Import & Discovery Triage
    await page.getByRole('button', { name: 'Import Post' }).click();
    const importDialog = page.getByRole('dialog');
    await expect(
      importDialog.getByRole('heading', { name: 'Import LinkedIn Hiring Post' }),
    ).toBeVisible();
    await importDialog
      .getByLabel(/Hiring Post Text/i)
      .fill('Hiring Principal ML Systems Engineer at Harbour AI in Hong Kong.');
    await importDialog.getByLabel(/Author Name/i).fill('Grace Wong');
    await importDialog
      .getByRole('button', { name: /Import & Extract Leads/i })
      .click();

    await expect.poll(() => state.recorded.leadIngests.length).toBe(1);
    await expect(
      page.getByRole('heading', { name: 'Principal ML Systems Engineer' }),
    ).toBeVisible();

    await page.getByLabel('Discovery Query').fill('AI engineer HK');
    await page.getByRole('button', { name: /Discover & Triage Posts/i }).click();
    await expect.poll(() => state.recorded.leadTriages.length).toBe(1);
    expect(state.recorded.leadTriages[0].queries).toEqual(['AI engineer HK']);
    await expect(page.getByText(/Triage completed.*1 lead extracted/i)).toBeVisible();
  });

  test('Collection: Run Once dispatch plan and Schedule CRUD (create, edit, pause, resume, archive, restore, delete)', async ({
    page,
  }) => {
    const state = await installMockApi(page);
    await page.goto('/#/collection');

    // 1. Run Once (One-off Dispatch Plan -> Crawl Runs inspector)
    await page.getByRole('button', { name: 'Run Once', exact: true }).click();
    const sheet = page.getByRole('dialog');
    await expect(
      sheet.getByRole('heading', { name: /Run Once — JobsDB/i }),
    ).toBeVisible();
    await sheet.getByRole('button', { name: 'Prepare Plan' }).click();

    await expect.poll(() => state.recorded.dispatchPlanPrepares.length).toBe(1);
    await expect(sheet.getByText('Dispatch Plan Prepared')).toBeVisible();
    await sheet.getByRole('button', { name: 'Dispatch Run' }).click();

    await expect.poll(() => state.recorded.dispatchPlanDispatches.length).toBe(1);
    await expect(
      page.getByRole('tab', { name: 'Crawl Runs' }),
    ).toHaveAttribute('aria-selected', 'true');
    await expect(page.getByText('dp-one-off-1').or(page.getByText('plan-one-off-1'))).toHaveCount(0); // collapsed in Technical Details

    // 2. Schedule CRUD on Automations tab
    await page.getByRole('tab', { name: 'Automations' }).click();

    // Create
    await page.getByRole('button', { name: 'New Schedule', exact: true }).click();
    await expect(
      sheet.getByRole('heading', { name: /New JobsDB Schedule/i }),
    ).toBeVisible();
    await sheet.getByLabel('Schedule Name').fill('Nightly HK Sweep');
    await sheet.getByRole('button', { name: 'Review Schedule' }).click();
    await expect.poll(() => state.recorded.automationReviews.length).toBe(1);
    await expect(sheet.getByText('Schedule Review Ready')).toBeVisible();
    await sheet.getByRole('button', { name: 'Create Schedule' }).click();

    await expect.poll(() => state.recorded.automationCreates.length).toBe(1);
    const createdRow = page.locator('tr').filter({ hasText: 'Nightly HK Sweep' });
    await expect(createdRow).toBeVisible();

    // Edit
    await createdRow.getByRole('button', { name: 'Edit', exact: true }).click();
    await expect(
      sheet.getByRole('heading', { name: /Edit Nightly HK Sweep/i }),
    ).toBeVisible();
    await sheet.getByLabel('Schedule Name').fill('Nightly HK Sweep v2');
    await sheet.getByRole('button', { name: 'Review Schedule' }).click();
    await expect(sheet.getByText('Schedule Review Ready')).toBeVisible();
    await sheet.getByRole('button', { name: 'Save Schedule' }).click();

    await expect.poll(() => state.recorded.automationUpdates.length).toBe(1);
    const updatedRow = page.locator('tr').filter({ hasText: 'Nightly HK Sweep v2' });
    await expect(updatedRow).toBeVisible();

    // Resume (created paused) -> Pause -> Resume
    await updatedRow.getByRole('button', { name: 'Resume', exact: true }).click();
    await expect(updatedRow.getByText('Active', { exact: true })).toBeVisible();
    await updatedRow.getByRole('button', { name: 'Pause', exact: true }).click();
    await expect(updatedRow.getByText('Paused', { exact: true })).toBeVisible();
    await updatedRow.getByRole('button', { name: 'Resume', exact: true }).click();
    await expect(updatedRow.getByText('Active', { exact: true })).toBeVisible();

    // Archive -> Restore -> Archive -> Permanent Delete
    await updatedRow.getByRole('button', { name: 'Archive', exact: true }).click();
    await expect(updatedRow).toHaveCount(0);

    const archivedTrigger = page.getByRole('button', { name: /Archived Schedules/i });
    await archivedTrigger.click();
    await expect(page.getByText('Nightly HK Sweep v2')).toBeVisible();
    await page.getByRole('button', { name: 'Restore', exact: true }).click();
    await expect(updatedRow).toBeVisible();

    await updatedRow.getByRole('button', { name: 'Archive', exact: true }).click();
    if ((await archivedTrigger.getAttribute('aria-expanded')) !== 'true') {
      await archivedTrigger.click();
    }
    await page.getByRole('button', { name: 'Delete', exact: true }).click();

    const deleteDialog = page.getByRole('dialog');
    await expect(
      deleteDialog.getByRole('heading', { name: 'Delete Archived Schedule' }),
    ).toBeVisible();
    await expect(deleteDialog.getByText(/Historical crawl runs preserved/i)).toBeVisible();
    await deleteDialog.getByRole('button', { name: 'Delete Permanently' }).click();

    await expect.poll(() => state.recorded.automationDeletes.length).toBe(1);
    await expect(page.getByText('Nightly HK Sweep v2')).toHaveCount(0);
  });

  test('Collection: Host Helper recovery, Global Browser Worker Budget, Balanced Preset, and CSV keyword import', async ({
    page,
  }) => {
    const state = await installMockApi(page, {
      includeManualActionRun: true,
      helperOnline: false,
    });

    await page.goto('/#/collection?tab=runs');

    // 1. Host Helper recovery on manual_action_required run
    await expect(page.getByText('Helper Offline')).toBeVisible();
    await expect(page.getByLabel('Host helper setup')).toBeVisible();
    const openBrowserBtn = page.getByRole('button', {
      name: 'Open Verification Browser',
    });
    await expect(openBrowserBtn).toBeDisabled();

    state.setHelperOnline(true);
    await page.getByRole('button', { name: 'Recheck Helper' }).click();
    await expect(page.getByText('Helper Connected')).toBeVisible();
    await expect(openBrowserBtn).toBeEnabled();

    await openBrowserBtn.click();
    await expect(
      page.getByText(/Verification browser opened — complete verification/i),
    ).toBeVisible();

    await page.getByRole('button', { name: 'Verify Browser Ready' }).click();
    await expect(
      page.getByText(/Verification browser session is live and ready to reuse/i),
    ).toBeVisible();

    await page.getByRole('button', { name: 'Resume Run' }).click();
    await expect.poll(() => state.recorded.crawlResumes.length).toBe(1);
    expect(state.recorded.crawlResumes[0]).toEqual({
      crawlJobId: 'run-manual-1',
      body: { strategy: 'reuse_open_browser' },
    });
    await expect(page.getByText('Run resume requested.')).toBeVisible();

    // 2. Global Browser Worker Budget & Balanced Presets
    await page.getByRole('tab', { name: /Pacing & Proxy/i }).click();
    await page.getByRole('spinbutton', { name: 'Global Browser Worker Budget' }).fill('8');
    await page
      .getByRole('button', { name: 'Save Global Browser Worker Budget' })
      .click();
    await expect.poll(() => state.recorded.browserBudgetPuts.length).toBe(1);
    expect(state.recorded.browserBudgetPuts[0]).toEqual({
      global_browser_worker_budget: 8,
    });
    await expect(
      page.getByText(
        'Global Browser Worker Budget saved (8 max concurrent browser workers).',
      ),
    ).toBeVisible();
    await expect(page.getByText('Active: 2 / 8')).toBeVisible();

    await page
      .getByRole('button', { name: /Apply Balanced Preset \(All Sources\)/i })
      .click();
    await expect.poll(() => state.recorded.balancedPresetPosts.length).toBe(1);
    await expect(page.getByLabel('JobsDB Min Interval')).toHaveValue('1.5');

    // 3. CSV Keyword Import
    await page.getByRole('tab', { name: 'Keywords' }).click();
    await page.getByRole('button', { name: /Bulk CSV Import & Export/i }).click();
    await page
      .getByLabel('CSV Content')
      .fill(
        'classification_id,classification_label,keyword,enabled,notes\noffertoday:it,Information Technology,devops engineer,true,CSV imported role',
      );
    await page.getByRole('button', { name: 'Preview CSV' }).click();

    await expect.poll(() => state.recorded.keywordCsvPreviews.length).toBe(1);
    await expect(page.getByText('CSV Preview Result')).toBeVisible();
    await expect(
      page
        .getByRole('list', { name: 'CSV review details' })
        .getByText('devops engineer', { exact: true }),
    ).toBeVisible();

    await page.getByRole('button', { name: 'Confirm CSV Import' }).click();
    await expect.poll(() => state.recorded.keywordCsvConfirms.length).toBe(1);
    await expect(
      page.getByText(/Import confirmed — Added 1, Updated 0, Disabled 0/i),
    ).toBeVisible();
    await expect(
      page
        .getByRole('table', { name: 'Keyword entries' })
        .getByText('devops engineer', { exact: true }),
    ).toBeVisible();
  });

  test('Mobile 375x812 drawer navigation: open menu, Escape & Close button, workspace routing, and auto-close', async ({
    page,
  }) => {
    await page.setViewportSize({ width: 375, height: 812 });
    await installMockApi(page);
    await page.goto('/#/overview');

    const sidebar = page.locator('#app-sidebar-nav');
    const openMenuBtn = page.getByRole('button', { name: 'Open navigation menu' });
    await expect(openMenuBtn).toBeVisible();
    await expect(openMenuBtn).toHaveAttribute('aria-expanded', 'false');
    await expect(sidebar).toBeHidden();

    // Open and close via Escape
    await openMenuBtn.click();
    await expect(sidebar).toBeVisible();
    await expect(
      page.getByRole('navigation', { name: 'Main navigation' }),
    ).toBeVisible();
    await page.keyboard.press('Escape');
    await expect(sidebar).toBeHidden();

    // Open and close via drawer close button
    await openMenuBtn.click();
    await expect(sidebar).toBeVisible();
    await page.getByRole('button', { name: 'Close navigation drawer' }).click();
    await expect(sidebar).toBeHidden();

    // Open, navigate to Companies, verify URL updates and drawer auto-closes
    await openMenuBtn.click();
    await expect(sidebar).toBeVisible();
    await sidebar.getByRole('link', { name: 'Companies' }).click();
    await expect(page).toHaveURL(/#\/companies/);
    await expect(
      page.getByRole('heading', { level: 1, name: 'Companies' }),
    ).toBeVisible();
    await expect(sidebar).toBeHidden();
    await expect(
      page.getByRole('button', { name: 'Open navigation menu' }),
    ).toContainText('Companies');
  });
});
