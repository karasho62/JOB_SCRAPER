import { expect, test } from './runtimeGuards';
import { installMockApi } from './mockApi.js';

test.describe('Accessibility Focus Restoration and Live Regions E2E (Wave 13C)', () => {
  test('Companies EmployerDetailSheet and Jobs Add Job drawer restore focus on Escape and status banners announce politely', async ({
    page,
  }) => {
    await installMockApi(page, {
      companyEnrichmentRunFactory: () => ({
        status: 'empty',
        total_items: 0,
        completed_items: 0,
        failed_items: 0,
        skipped_items: 0,
      }),
    });

    // 1. Companies: polite empty-run live region + EmployerDetailSheet save & Escape focus restore
    await page.goto('/#/companies');
    const companyBtn = page.getByRole('button', { name: 'Acme Cloud' });
    await expect(companyBtn).toBeVisible();

    await page
      .getByRole('button', { name: /Enrich Missing Companies/i })
      .click();
    const emptyNotice = page.getByText(
      'All companies already have descriptions.',
    );
    await expect(emptyNotice).toBeVisible();
    await expect(emptyNotice).toHaveAttribute('role', 'status');
    await expect(emptyNotice).toHaveAttribute('aria-live', 'polite');

    await companyBtn.focus();
    await page.keyboard.press('Enter');
    const employerDialog = page.getByRole('dialog', { name: 'Acme Cloud' });
    await expect(employerDialog).toBeVisible();

    await employerDialog
      .locator('#employer-detail-industry-l1')
      .selectOption('fintech_financial_services');
    await employerDialog
      .getByRole('button', { name: 'Save Classification' })
      .click();

    const savedStatus = employerDialog.getByText('Classification saved');
    await expect(savedStatus).toBeVisible();
    await expect(savedStatus).toHaveAttribute('role', 'status');
    await expect(savedStatus).toHaveAttribute('aria-live', 'polite');

    await page.keyboard.press('Escape');
    await expect(employerDialog).toBeHidden();
    await expect(companyBtn).toBeFocused();

    // 2. Jobs: + Add Job drawer restores focus on Escape
    await page.goto('/#/jobs');
    const addJobBtn = page.getByRole('button', { name: /Add Job/i });
    await addJobBtn.focus();
    await page.keyboard.press('Enter');

    const addJobDialog = page.getByRole('dialog', { name: 'Add Job' });
    await expect(addJobDialog).toBeVisible();
    await page.keyboard.press('Escape');
    await expect(addJobDialog).toBeHidden();
    await expect(addJobBtn).toBeFocused();

    // 3. Settings: LLM profile Save and Lead Policy toggle status banners use aria-live="polite"
    await page.goto('/#/settings?section=leads');
    const autoPromoteSwitch = page.getByRole('switch', {
      name: /Auto-Promote High-Confidence Leads/i,
    });
    await autoPromoteSwitch.click();
    const leadStatus = page.getByRole('status');
    await expect(leadStatus).toBeVisible();
    await expect(leadStatus).toHaveAttribute('aria-live', 'polite');

    await page.getByRole('tab', { name: /LLM Providers/i }).click();
    const jobsForm = page.getByRole('form', {
      name: /Jobs AI Profile Configuration/i,
    });
    await jobsForm.getByRole('button', { name: 'Save' }).click();
    const llmStatus = jobsForm.getByRole('status');
    await expect(llmStatus).toBeVisible();
    await expect(llmStatus).toHaveAttribute('aria-live', 'polite');
  });
});
