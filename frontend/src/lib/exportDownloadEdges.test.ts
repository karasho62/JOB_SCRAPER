import * as React from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { ApiRequestError } from '@/api/client';
import {
  parseContentDispositionFilename,
  sanitizeDownloadFilename,
  triggerBlobDownload,
} from './download';
import { DEFAULT_JOBS_FILTERS } from '@/workspaces/jobs/jobsModel';
import { exportJobsCsv } from '@/workspaces/jobs/useJobsSearch';
import { downloadKeywordPackCsv } from '@/workspaces/collection/useCollectionQueries';
import { CrawlRunsPanel } from '@/workspaces/collection/CrawlRunsPanel';

class MockResizeObserver {
  observe() {}
  unobserve() {}
  disconnect() {}
}

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(body === null ? 'null' : JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function installObjectUrlMocks(returnUrl = 'blob:test-object-url') {
  const originalCreate = Object.getOwnPropertyDescriptor(URL, 'createObjectURL');
  const originalRevoke = Object.getOwnPropertyDescriptor(URL, 'revokeObjectURL');
  const createObjectURL = vi.fn(() => returnUrl);
  const revokeObjectURL = vi.fn();

  Object.defineProperty(URL, 'createObjectURL', {
    configurable: true,
    writable: true,
    value: createObjectURL,
  });
  Object.defineProperty(URL, 'revokeObjectURL', {
    configurable: true,
    writable: true,
    value: revokeObjectURL,
  });

  const restore = () => {
    if (originalCreate) {
      Object.defineProperty(URL, 'createObjectURL', originalCreate);
    } else {
      delete (URL as unknown as Record<string, unknown>).createObjectURL;
    }
    if (originalRevoke) {
      Object.defineProperty(URL, 'revokeObjectURL', originalRevoke);
    } else {
      delete (URL as unknown as Record<string, unknown>).revokeObjectURL;
    }
  };

  return { createObjectURL, revokeObjectURL, restore };
}

describe('Export download, Blob/URL cleanup, and clipboard edges (Wave 18E)', () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it('sanitizes filenames and parses RFC-5987, quoted, plain, malformed, and traversal Content-Disposition headers', () => {
    expect(
      parseContentDispositionFilename(
        new Headers({
          'Content-Disposition': "attachment; filename*=UTF-8''hk%20jobs%20%282026%29.csv",
        }),
        'jobs-export.csv',
      ),
    ).toBe('hk jobs (2026).csv');

    expect(
      parseContentDispositionFilename(
        new Headers({
          'Content-Disposition': "attachment; filename*=UTF-8''bad%ZZ.csv",
        }),
        'jobs-export.csv',
      ),
    ).toBe('bad%ZZ.csv');

    expect(
      parseContentDispositionFilename(
        new Headers({
          'Content-Disposition': 'attachment; filename="../../etc/passwd"',
        }),
        'jobs-export.csv',
      ),
    ).toBe('passwd');

    expect(
      parseContentDispositionFilename(
        new Headers({
          'Content-Disposition': 'attachment; filename="C:\\fakepath\\keywords.csv"',
        }),
        'fallback.csv',
      ),
    ).toBe('keywords.csv');

    expect(
      parseContentDispositionFilename(
        new Headers({ 'Content-Disposition': 'attachment; filename=""' }),
        'fallback.csv',
      ),
    ).toBe('fallback.csv');

    expect(sanitizeDownloadFilename('..', 'fallback.csv')).toBe('fallback.csv');
    expect(sanitizeDownloadFilename('.\u0000\u001f', 'fallback.csv')).toBe(
      'fallback.csv',
    );
    expect(
      parseContentDispositionFilename(new Headers(), 'jobs-export.csv'),
    ).toBe('jobs-export.csv');
  });

  it('cleans up anchor elements and revokes object URLs in finally even when click throws, and honors revokeDelayMs', () => {
    const { createObjectURL, revokeObjectURL, restore } = installObjectUrlMocks(
      'blob:test-object-url',
    );
    try {
      const clickSpy = vi
        .spyOn(HTMLAnchorElement.prototype, 'click')
        .mockImplementationOnce(() => {
          throw new Error('Blocked popup');
        });

      expect(() =>
        triggerBlobDownload(new Blob(['a,b\n1,2'], { type: 'text/csv' }), 'fail.csv'),
      ).toThrow('Blocked popup');
      expect(createObjectURL).toHaveBeenCalledTimes(1);
      expect(revokeObjectURL).toHaveBeenCalledWith('blob:test-object-url');
      expect(document.body.querySelectorAll('a[download]')).toHaveLength(0);

      // Delayed revoke respects revokeDelayMs timer
      vi.useFakeTimers();
      clickSpy.mockImplementation(() => {});
      triggerBlobDownload(
        new Blob(['k1,k2'], { type: 'text/csv' }),
        'delayed.csv',
        { revokeDelayMs: 1000 },
      );
      expect(revokeObjectURL).toHaveBeenCalledTimes(1);
      vi.advanceTimersByTime(1000);
      expect(revokeObjectURL).toHaveBeenCalledTimes(2);
      expect(document.body.querySelectorAll('a[download]')).toHaveLength(0);
    } finally {
      restore();
    }
  });

  it('handles exportJobsCsv and downloadKeywordPackCsv successes and malformed/HTTP error responses without leaking object URLs', async () => {
    const { createObjectURL, revokeObjectURL, restore } = installObjectUrlMocks(
      'blob:csv-download',
    );
    try {
      vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {});

      vi.stubGlobal(
        'fetch',
        vi.fn(async (input: RequestInfo | URL) => {
          const url = typeof input === 'string' ? input : input.toString();
          if (url.endsWith('/api/jobs/search/export')) {
            return new Response('id,title\n1,Eng', {
              status: 200,
              headers: {
                'Content-Type': 'text/csv',
                'Content-Disposition':
                  "attachment; filename*=UTF-8''saved%20jobs.csv",
              },
            });
          }
          if (url.endsWith('/api/linkedin-keyword-packs/csv')) {
            return new Response('<html>Bad Gateway</html>', {
              status: 502,
              headers: {
                'Content-Type': 'text/html',
                'X-Request-ID': 'req-bad-gw-502',
              },
            });
          }
          if (url.endsWith('/api/offertoday-keyword-packs/csv')) {
            return jsonResponse({ detail: { message: 'Pack unavailable' } }, 404);
          }
          return jsonResponse({}, 404);
        }),
      );

      const exportedFilename = await exportJobsCsv(DEFAULT_JOBS_FILTERS);
      expect(exportedFilename).toBe('saved jobs.csv');
      expect(createObjectURL).toHaveBeenCalledTimes(1);
      expect(revokeObjectURL).toHaveBeenCalledWith('blob:csv-download');

      // Malformed non-JSON 502 and JSON 404 reject cleanly without touching URL.createObjectURL
      await expect(downloadKeywordPackCsv('linkedin')).rejects.toSatisfy(
        (err: unknown) =>
          err instanceof ApiRequestError &&
          err.status === 502 &&
          err.requestId === 'req-bad-gw-502',
      );
      await expect(downloadKeywordPackCsv('offertoday')).rejects.toThrow(
        'Pack unavailable',
      );
      expect(createObjectURL).toHaveBeenCalledTimes(1);
    } finally {
      restore();
    }
  });

  it('guards CrawlRunsPanel clipboard copy against unavailable or denied Clipboard API instead of falsely marking Copied', async () => {
    const user = userEvent.setup({ delay: null });
    vi.stubGlobal('ResizeObserver', MockResizeObserver);

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL) => {
        const url = new URL(
          typeof input === 'string' ? input : input.toString(),
          'http://localhost',
        );
        if (url.pathname === '/api/capabilities') {
          return jsonResponse({});
        }
        if (url.pathname === '/api/crawl-jobs/tasks') {
          return jsonResponse({
            items: [
              {
                crawl_job_id: 'run-manual-copy',
                source_site: 'jobsdb',
                crawl_phase: 'listing',
                crawl_mode: 'headless',
                status: 'manual_action_required',
                persisted_status: 'manual_action_required',
                queued_at: '2026-12-10T00:00:00Z',
                updated_at: '2026-12-10T00:05:00Z',
              },
            ],
            total: 1,
            page: 1,
            page_size: 15,
          });
        }
        if (url.pathname === '/api/crawl-jobs/tasks/run-manual-copy') {
          return jsonResponse({
            run: {
              crawl_job_id: 'run-manual-copy',
              source_site: 'jobsdb',
              crawl_phase: 'listing',
              crawl_mode: 'headless',
              status: 'manual_action_required',
              persisted_status: 'manual_action_required',
            },
            actions: [{ action: 'resume', enabled: true }],
          });
        }
        if (url.pathname.includes('/events')) {
          return jsonResponse({ total: 0, events: [] });
        }
        return jsonResponse({}, 404);
      }),
    );

    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false, gcTime: 0 },
        mutations: { retry: false },
      },
    });

    // 1. Missing navigator.clipboard (e.g. non-HTTPS HTTP LAN) must NOT show "Copied"
    const originalClipboard = Object.getOwnPropertyDescriptor(
      navigator,
      'clipboard',
    );
    Object.defineProperty(navigator, 'clipboard', {
      configurable: true,
      value: undefined,
    });

    try {
      render(
        React.createElement(
          QueryClientProvider,
          { client: queryClient },
          React.createElement(CrawlRunsPanel),
        ),
      );

      const copyWinBtn = await screen.findByRole('button', {
        name: 'Copy Windows helper command',
      });
      await user.click(copyWinBtn);
      expect(
        await screen.findByText(/Clipboard access requires HTTPS or localhost/i),
      ).toBeInTheDocument();
      expect(copyWinBtn).toHaveTextContent('Copy');

      // 2. Rejected writeText must surface denial guidance without showing "Copied"
      const writeTextMock = vi
        .fn()
        .mockRejectedValueOnce(new Error('Permission denied'))
        .mockResolvedValueOnce(undefined);
      Object.defineProperty(navigator, 'clipboard', {
        configurable: true,
        value: { writeText: writeTextMock },
      });

      await user.click(copyWinBtn);
      expect(
        await screen.findByText(/Clipboard permission denied/i),
      ).toBeInTheDocument();
      expect(copyWinBtn).toHaveTextContent('Copy');

      // 3. Working writeText succeeds with proper `this` binding and switches label to "Copied"
      await user.click(copyWinBtn);
      expect(writeTextMock).toHaveBeenCalledTimes(2);
      expect(copyWinBtn).toHaveTextContent('Copied');
    } finally {
      if (originalClipboard) {
        Object.defineProperty(navigator, 'clipboard', originalClipboard);
      }
    }
  });
});
