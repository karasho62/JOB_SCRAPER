import { expect, test } from './runtimeGuards';
import { installMockApi } from './mockApi.js';

test.describe('WorkspaceErrorBoundary E2E recovery', () => {
  test.use({ allowWorkspaceRenderErrors: true });

  test('isolates lazy workspace module failures without crashing sidebar, supports Retry view, sidebar reset, and Reload page recovery', async ({
    page,
  }) => {
    let failCompaniesChunk = true;

    await installMockApi(page);
    await page.route(
      (url) =>
        url.pathname.includes('/workspaces/companies/CompaniesWorkspace') ||
        url.pathname.includes('/assets/CompaniesWorkspace'),
      async (route) => {
        if (failCompaniesChunk) {
          await route.fulfill({
            status: 500,
            contentType: 'application/javascript',
            body: '// simulated chunk failure',
          });
          return;
        }
        await route.continue();
      },
    );

    await page.goto('/#/overview');
    await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible();

    const sidebar = page.getByRole('navigation', { name: 'Main navigation' });
    await sidebar.getByRole('link', { name: 'Companies' }).click();

    const alert = page.getByRole('alert');
    await expect(
      alert.getByRole('heading', { name: 'Unable to render this view' }),
    ).toBeVisible();

    await alert.getByRole('button', { name: 'Technical Details' }).click();
    await expect(alert).toContainText(/dynamically imported module|500|Failed/i);

    // Retry view remains interactive while chunk failure persists
    await alert.getByRole('button', { name: 'Retry view' }).click();
    await expect(
      alert.getByRole('heading', { name: 'Unable to render this view' }),
    ).toBeVisible();

    // Navigating via sidebar to a healthy workspace clears the boundary automatically
    await sidebar.getByRole('link', { name: 'Overview' }).click();
    await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible();
    await expect(
      page.getByRole('heading', { name: 'Unable to render this view' }),
    ).toBeHidden();

    // Returning to failed Companies renders fallback cleanly, and Reload page recovers once served
    await sidebar.getByRole('link', { name: 'Companies' }).click();
    await expect(
      page.getByRole('heading', { name: 'Unable to render this view' }),
    ).toBeVisible();

    failCompaniesChunk = false;
    await page.getByRole('button', { name: 'Reload page' }).click();
    await expect(
      page.getByRole('heading', { name: 'Companies' }),
    ).toBeVisible();
    await expect(
      page.getByRole('heading', { name: 'Unable to render this view' }),
    ).toBeHidden();
  });
});
