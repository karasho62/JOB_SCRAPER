import { test as base, expect } from '@playwright/test';

const LOCAL_HOST_HELPER_ORIGIN = 'http://127.0.0.1:47652';

/**
 * Shared Playwright test fixture enforcing:
 * 1. Zero uncaught page errors (`pageerror`).
 * 2. Zero unexpected `console.error` logs (allowing only browser/monitor logs
 *    directly triggered by intentional mocked >=400 API responses or offline
 *    local host-helper probes on `127.0.0.1:47652`).
 * 3. Zero unmocked `/api/*` fallthrough requests (both base route fallthrough
 *    and inner `Unhandled mocked API route:` 404 catch-alls).
 */
export const test = base.extend({
  allowWorkspaceRenderErrors: [false, { option: true }],
  page: async ({ page, allowWorkspaceRenderErrors }, use) => {
    const pageErrors = [];
    const rawConsoleErrors = [];
    const unmockedApiFallthroughs = [];
    const expectedHttpErrorStatuses = new Set();
    const expectedFailedUrls = new Set();
    const pendingChecks = [];
    let expectedWorkspaceFailureSeen = false;

    await page.route(
      (url) => url.pathname === '/api' || url.pathname.startsWith('/api/'),
      async (route) => {
        const request = route.request();
        const method = request.method().toUpperCase();
        const pathname = new URL(request.url()).pathname;
        const entry = `${method} ${pathname}`;
        unmockedApiFallthroughs.push(entry);
        await route.fulfill({
          status: 404,
          contentType: 'application/json',
          body: JSON.stringify({
            detail: `Unhandled mocked API route: ${entry}`,
          }),
        });
      },
    );

    page.on('pageerror', (error) => {
      pageErrors.push(error?.stack || error?.message || String(error));
    });

    page.on('requestfailed', (request) => {
      const requestUrl = request.url();
      if (requestUrl.startsWith(LOCAL_HOST_HELPER_ORIGIN)) {
        expectedFailedUrls.add(requestUrl);
      } else if (allowWorkspaceRenderErrors && requestUrl.includes('/workspaces/')) {
        expectedWorkspaceFailureSeen = true;
        expectedFailedUrls.add(requestUrl);
      }
    });

    page.on('response', (response) => {
      const responseUrl = response.url();
      const parsed = new URL(responseUrl);
      const isApiPath =
        parsed.pathname === '/api' || parsed.pathname.startsWith('/api/');
      const isLocalHelper = responseUrl.startsWith(LOCAL_HOST_HELPER_ORIGIN);

      if (
        allowWorkspaceRenderErrors &&
        response.status() >= 500 &&
        (parsed.pathname.includes('/workspaces/') ||
          parsed.pathname.includes('/assets/'))
      ) {
        expectedWorkspaceFailureSeen = true;
        expectedHttpErrorStatuses.add(response.status());
        return;
      }

      if (!isApiPath && !isLocalHelper) {
        return;
      }

      const status = response.status();
      if (status < 400) {
        return;
      }

      if (status === 404 && isApiPath) {
        const checkPromise = response
          .json()
          .then((payload) => {
            if (
              payload &&
              typeof payload.detail === 'string' &&
              payload.detail.startsWith('Unhandled mocked API route:')
            ) {
              const entry = `${response.request().method().toUpperCase()} ${parsed.pathname}`;
              if (!unmockedApiFallthroughs.includes(entry)) {
                unmockedApiFallthroughs.push(entry);
              }
              return;
            }
            expectedHttpErrorStatuses.add(status);
          })
          .catch(() => {
            expectedHttpErrorStatuses.add(status);
          });
        pendingChecks.push(checkPromise);
        return;
      }

      expectedHttpErrorStatuses.add(status);
    });

    page.on('console', (msg) => {
      if (msg.type() !== 'error') {
        return;
      }
      const text = msg.text();
      if (text.startsWith('APP_MONITOR api.request_failed')) {
        const argPromise = msg.args()[1]?.jsonValue().catch(() => null);
        if (argPromise) {
          const bounded = Promise.race([
            argPromise,
            new Promise((resolve) => setTimeout(() => resolve(null), 250)),
          ]).then((payload) => {
            rawConsoleErrors.push({ text, payload });
          });
          pendingChecks.push(bounded);
        } else {
          rawConsoleErrors.push({ text, payload: null });
        }
        return;
      }
      rawConsoleErrors.push({ text, payload: null });
    });

    await use(page);
    await Promise.allSettled(pendingChecks);

    const unexpectedConsoleErrors = rawConsoleErrors
      .filter(({ text, payload }) => {
        if (text.startsWith('APP_MONITOR api.request_failed')) {
          const status =
            payload && typeof payload.status === 'number'
              ? payload.status
              : null;
          if (status !== null && expectedHttpErrorStatuses.has(status)) {
            return false;
          }
          if (
            status === null &&
            payload &&
            typeof payload.url === 'string' &&
            expectedFailedUrls.has(payload.url)
          ) {
            return false;
          }
          return true;
        }

        const statusMatch = text.match(
          /Failed to load resource: the server responded with a status of (\d{3})/,
        );
        if (statusMatch && expectedHttpErrorStatuses.has(Number(statusMatch[1]))) {
          return false;
        }

        if (
          text.includes('Failed to load resource: net::ERR_CONNECTION_REFUSED') &&
          expectedFailedUrls.size > 0
        ) {
          return false;
        }

        if (
          allowWorkspaceRenderErrors &&
          expectedWorkspaceFailureSeen &&
          (text.startsWith('APP_MONITOR workspace.render_error') ||
            text.includes('The above error occurred') ||
            text.includes('Consider adding an error boundary') ||
            text.includes('React will try to recreate') ||
            text.includes('Failed to fetch dynamically imported module') ||
            text.includes('net::ERR_FAILED'))
        ) {
          return false;
        }

        return true;
      })
      .map(({ text, payload }) =>
        payload ? `${text} ${JSON.stringify(payload)}` : text,
      );

    expect(
      pageErrors,
      `Uncaught pageerror(s):\n${pageErrors.join('\n')}`,
    ).toEqual([]);
    expect(
      unmockedApiFallthroughs,
      `Unmocked /api/* fallthrough(s): ${unmockedApiFallthroughs.join(', ')}`,
    ).toEqual([]);
    expect(
      unexpectedConsoleErrors,
      `Unexpected console.error(s):\n${unexpectedConsoleErrors.join('\n')}`,
    ).toEqual([]);
  },
});

export { expect };
