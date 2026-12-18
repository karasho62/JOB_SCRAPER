import { expect, test } from './runtimeGuards';
import { expectWorkspaceToFit, installMockApi } from './mockApi.js';

test.describe('Mobile 375x812 A11y, Keyboard Navigation, and Empty States E2E', () => {
  test('Jobs 375x812: detail sheet Escape restores focus to job option and Reset filters recovers from empty search', async ({
    page,
  }) => {
    await page.setViewportSize({ width: 375, height: 812 });
    await installMockApi(page);
    await page.goto('/#/jobs');

    const main = page.locator('#main-content');
    const listbox = page.getByRole('listbox', { name: 'Job postings' });
    await expect(listbox).toBeVisible();
    await expectWorkspaceToFit(main, 'Jobs mobile list at 375x812');

    // Open mobile Job details sheet from first option, verify viewport fit, then dismiss with Escape
    const firstJobOption = listbox.getByRole('option').first();
    await firstJobOption.click();

    const detailDialog = page.getByRole('dialog', { name: 'Job details' });
    await expect(detailDialog).toBeVisible();
    await expectWorkspaceToFit(detailDialog, 'Jobs mobile detail sheet at 375x812');

    await page.keyboard.press('Escape');
    await expect(detailDialog).toBeHidden();
    await expect(firstJobOption).toBeFocused();

    // Unmatched search via Enter renders empty state and Reset filters restores rows
    const searchInput = page.getByLabel('Search jobs');
    await searchInput.fill('zzzznonexistent');
    await searchInput.press('Enter');

    await expect(
      page.getByText('No jobs match the current filters.'),
    ).toBeVisible();
    await expect(listbox).toBeHidden();

    const resultsRegion = page.getByRole('region', { name: 'Job results' });
    await resultsRegion.getByRole('button', { name: 'Reset filters' }).click();
    await expect(listbox).toBeVisible();
    await expect(searchInput).toHaveValue('');
  });

  test('Companies 375x812: Enter search empty state + Clear filters recovery and ArrowRight tab navigation', async ({
    page,
  }) => {
    await page.setViewportSize({ width: 375, height: 812 });
    await installMockApi(page);
    await page.goto('/#/companies');

    const main = page.locator('#main-content');
    await expect(
      page.getByRole('button', { name: 'Acme Cloud' }),
    ).toBeVisible();
    await expectWorkspaceToFit(main, 'Companies workspace at 375x812');

    // Search via Enter -> empty state -> Clear filters restores cards
    const searchInput = page.getByLabel('Search employers');
    await searchInput.fill('zzzznonexistent');
    await searchInput.press('Enter');

    await expect(page.getByText('No employers found')).toBeVisible();
    await expect(
      page.getByText('Try broadening your search or clearing active filters.'),
    ).toBeVisible();
    await page.getByRole('button', { name: 'Clear filters' }).last().click();

    await expect(
      page.getByRole('button', { name: 'Acme Cloud' }),
    ).toBeVisible();
    await expect(searchInput).toHaveValue('');

    // Keyboard ArrowRight across status tabs
    const statusTabList = page.getByRole('tablist', {
      name: 'Description status',
    });
    const allTab = statusTabList.getByRole('tab', { name: 'All' });
    await allTab.focus();
    await page.keyboard.press('ArrowRight');
    await expect(
      statusTabList.getByRole('tab', { name: 'Enriched' }),
    ).toHaveAttribute('aria-selected', 'true');
    await page.keyboard.press('ArrowRight');
    await expect(
      statusTabList.getByRole('tab', { name: 'Needs Description' }),
    ).toHaveAttribute('aria-selected', 'true');
  });

  test('AI & Leads 375x812: mobile tab layout fit, keyboard tab switching, and empty states across all 3 tabs', async ({
    page,
  }) => {
    await page.setViewportSize({ width: 375, height: 812 });
    await installMockApi(page, {
      initialAiRuns: [],
      initialCompanyEnrichmentRun: null,
      enableLeads: false,
    });
    await page.goto('/#/ai-leads');

    const main = page.locator('#main-content');
    const tablist = page.getByRole('tablist', {
      name: 'AI and Leads sections',
    });
    await expect(tablist).toBeVisible();
    await expect(
      page.getByText(
        'No enrichment runs yet. Launch a run above to enrich pending jobs.',
      ),
    ).toBeVisible();
    await expectWorkspaceToFit(main, 'AI & Leads Job tab empty state at 375x812');

    // Keyboard ArrowRight across the 3 tabs at 375x812
    const jobsTab = tablist.getByRole('tab', { name: /Job AI Enrichment/i });
    await jobsTab.focus();
    await page.keyboard.press('ArrowRight');

    const employersTab = tablist.getByRole('tab', {
      name: /Canonical Employer AI/i,
    });
    await expect(employersTab).toHaveAttribute('aria-selected', 'true');
    await expect(
      page.getByText(
        /No employer enrichment runs recorded yet\. Launch a batch above to enrich canonical employers\./i,
      ),
    ).toBeVisible();
    await expectWorkspaceToFit(
      main,
      'AI & Leads Employer tab empty state at 375x812',
    );

    await page.keyboard.press('ArrowRight');
    const leadsTab = tablist.getByRole('tab', { name: /LinkedIn Lead Inbox/i });
    await expect(leadsTab).toHaveAttribute('aria-selected', 'true');
    await expect(page.getByText('No leads in Pending Review.')).toBeVisible();
    await expectWorkspaceToFit(
      main,
      'AI & Leads Lead Inbox empty state at 375x812',
    );
  });
});
