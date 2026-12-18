import { beforeEach, describe, expect, it, vi } from 'vitest';
import { formatApiErrorDetail } from './errors';

const { logErrorSpy } = vi.hoisted(() => ({
  logErrorSpy: vi.fn(),
}));

vi.mock('../monitoring', () => ({
  createMonitoringId: vi.fn(() => 'req-fixed'),
  logError: logErrorSpy,
}));

import {
  apiFetchBlob,
  apiFetchBlobResponse,
  apiFetchJson,
  apiFetchJsonResponse,
  type ApiFetchOptions,
} from './client';

interface MockFetchResponse {
  ok: boolean;
  status?: number;
  headers?: Headers;
  json?: () => Promise<unknown>;
  blob?: () => Promise<Blob>;
}

function asFetch(
  spy: ReturnType<typeof vi.fn<(_url: string, _init?: RequestInit) => Promise<MockFetchResponse>>>,
): typeof globalThis.fetch {
  return spy as unknown as typeof globalThis.fetch;
}

function getRecordedHeaders(
  spy: ReturnType<typeof vi.fn<(_url: string, _init?: RequestInit) => Promise<MockFetchResponse>>>,
  callIndex = 0,
): Headers {
  const init = spy.mock.calls[callIndex]?.[1];
  return new Headers(init?.headers);
}

function requireAbortSignal(init?: RequestInit): AbortSignal {
  if (!init?.signal) {
    throw new Error('Expected fetch RequestInit.signal to be present');
  }
  return init.signal;
}

describe('api client', () => {
  beforeEach(() => {
    logErrorSpy.mockReset();
  });

  it('retains the actual successful JSON response ID without changing plain JSON reads', async () => {
    const data = { id: 'job', extra: { untouched: true } };
    const fetchSpy = vi.fn(
      async (): Promise<MockFetchResponse> => ({
        ok: true,
        headers: new Headers({ 'X-Request-ID': 'server-success' }),
        json: async () => data,
      }),
    );
    globalThis.fetch = asFetch(fetchSpy);

    expect(
      await apiFetchJsonResponse('/api/jobs/job', { requestId: 'caller' }),
    ).toEqual({ data, requestId: 'server-success' });
    expect(await apiFetchJson('/api/jobs/job')).toBe(data);
    expect(logErrorSpy).not.toHaveBeenCalled();
  });

  it.each<ApiFetchOptions>([{}, { headers: { 'X-Request-ID': 'sent-id' } }])(
    'falls back to the effective sent ID for successful JSON metadata: %j',
    async (options) => {
      const fetchSpy = vi.fn(
        async (): Promise<MockFetchResponse> => ({
          ok: true,
          json: async () => null,
        }),
      );
      globalThis.fetch = asFetch(fetchSpy);

      const result = await apiFetchJsonResponse('/api/jobs/job', options);
      expect(result).toEqual({
        data: null,
        requestId: getRecordedHeaders(fetchSpy, 0).get('X-Request-ID'),
      });
    },
  );

  it('preserves JSON parse failure correlation for domain recovery', async () => {
    const fetchSpy = vi.fn(
      async (): Promise<MockFetchResponse> => ({
        ok: true,
        headers: new Headers({ 'X-Request-ID': 'unreadable-response' }),
        json: async () => {
          throw new SyntaxError('Unreadable JSON');
        },
      }),
    );
    globalThis.fetch = asFetch(fetchSpy);

    expect(await apiFetchJsonResponse('/api/jobs/job')).toEqual({
      data: null,
      requestId: 'unreadable-response',
    });
    expect(fetchSpy).toHaveBeenCalledTimes(1);
  });

  it.each(['timeout', 'caller'] as const)(
    'keeps complete-body %s ownership in the JSON metadata reader',
    async (kind) => {
      vi.useFakeTimers();
      const caller = new AbortController();
      const fetchSpy = vi.fn(
        async (_url: string, init?: RequestInit): Promise<MockFetchResponse> => ({
          ok: true,
          headers: new Headers({ 'X-Request-ID': 'headers-arrived' }),
          json: () =>
            new Promise((_resolve, reject) => {
              requireAbortSignal(init).addEventListener('abort', () =>
                reject(new DOMException('Body cancelled', 'AbortError')),
              );
            }),
        }),
      );
      globalThis.fetch = asFetch(fetchSpy);

      try {
        const result = apiFetchJsonResponse('/api/jobs/job', {
          signal: caller.signal,
          timeoutMs: 25,
        }).catch((error: unknown) => error);
        await vi.advanceTimersByTimeAsync(0);
        if (kind === 'caller') caller.abort();
        else await vi.advanceTimersByTimeAsync(25);

        expect(await result).toMatchObject(
          kind === 'caller'
            ? { name: 'AbortError' }
            : { code: 'REQUEST_TIMEOUT', requestId: 'req-fixed' },
        );
        expect(fetchSpy).toHaveBeenCalledTimes(1);
        if (kind === 'caller') expect(logErrorSpy).not.toHaveBeenCalled();
      } finally {
        vi.useRealTimers();
      }
    },
  );

  it('uses the existing HTTP error and explicit transient retry policy for JSON metadata', async () => {
    vi.useFakeTimers();
    const fetchSpy = vi
      .fn<(_url: string, _init?: RequestInit) => Promise<MockFetchResponse>>()
      .mockResolvedValueOnce({
        ok: false,
        status: 503,
        json: async () => ({ detail: 'Read unavailable' }),
      })
      .mockResolvedValueOnce({
        ok: true,
        headers: new Headers({ 'X-Request-ID': 'retry-response' }),
        json: async () => ({ id: 'job' }),
      });
    globalThis.fetch = asFetch(fetchSpy);

    try {
      const result = apiFetchJsonResponse('/api/jobs/job', {
        retryTransient: true,
      });
      await vi.advanceTimersByTimeAsync(250);
      expect(await result).toEqual({
        data: { id: 'job' },
        requestId: 'retry-response',
      });
      expect(fetchSpy).toHaveBeenCalledTimes(2);
      expect(logErrorSpy).not.toHaveBeenCalled();

      fetchSpy.mockResolvedValue({
        ok: false,
        status: 409,
        headers: new Headers({ 'X-Request-ID': 'error-response' }),
        json: async () => ({
          detail: { message: 'Current conflict', code: 'conflict' },
        }),
      });
      await expect(apiFetchJsonResponse('/api/jobs/job')).rejects.toMatchObject({
        message: 'Current conflict',
        status: 409,
        code: 'conflict',
        requestId: 'error-response',
      });
      expect(fetchSpy).toHaveBeenCalledTimes(3);
    } finally {
      vi.useRealTimers();
    }
  });

  it('attaches a request id header to monitored JSON fetches', async () => {
    const fetchSpy = vi.fn(
      async (): Promise<MockFetchResponse> => ({
        ok: true,
        json: async () => ({ ok: true }),
      }),
    );
    globalThis.fetch = asFetch(fetchSpy);

    await apiFetchJson('/api/capabilities');

    expect(getRecordedHeaders(fetchSpy, 0).get('X-Request-ID')).toBe('req-fixed');
  });

  it('logs structured failure context for non-ok responses', async () => {
    const fetchSpy = vi.fn(
      async (): Promise<MockFetchResponse> => ({
        ok: false,
        status: 503,
        json: async () => ({ detail: { message: 'retrieval-api unavailable' } }),
      }),
    );
    globalThis.fetch = asFetch(fetchSpy);

    await expect(apiFetchJson('/api/capabilities')).rejects.toThrow(
      'retrieval-api unavailable',
    );

    expect(logErrorSpy).toHaveBeenCalledWith(
      'api.request_failed',
      expect.objectContaining({
        requestId: 'req-fixed',
        method: 'GET',
        status: 503,
        url: '/api/capabilities',
      }),
    );
  });

  it('retries transient GET failures and only logs after the final attempt', async () => {
    vi.useFakeTimers();
    let attempts = 0;
    const fetchSpy = vi.fn(async (): Promise<MockFetchResponse> => {
      attempts += 1;
      if (attempts < 3) {
        return {
          ok: false,
          status: 503,
          json: async () => ({ detail: { message: 'backend warming up' } }),
        };
      }
      return { ok: true, json: async () => ({ ok: true }) };
    });
    globalThis.fetch = asFetch(fetchSpy);

    try {
      const request = apiFetchJson('/api/capabilities', {
        retryTransient: true,
      });
      await vi.advanceTimersByTimeAsync(250);
      await vi.advanceTimersByTimeAsync(500);
      await expect(request).resolves.toEqual({ ok: true });
      expect(fetchSpy).toHaveBeenCalledTimes(3);
      expect(logErrorSpy).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it('does not retry a request-size client error', async () => {
    const fetchSpy = vi.fn(
      async (): Promise<MockFetchResponse> => ({
        ok: false,
        status: 431,
        json: async () => null,
      }),
    );
    globalThis.fetch = asFetch(fetchSpy);

    await expect(
      apiFetchJson('/api/job-intelligence/skills/tree', {
        retryTransient: true,
      }),
    ).rejects.toMatchObject({ status: 431 });
    expect(fetchSpy).toHaveBeenCalledTimes(1);
  });

  it('reuses a caller supplied request id for headers and failure logs', async () => {
    const fetchSpy = vi.fn(
      async (): Promise<MockFetchResponse> => ({
        ok: false,
        status: 503,
        json: async () => ({ detail: { message: 'retrieval-api unavailable' } }),
      }),
    );
    globalThis.fetch = asFetch(fetchSpy);

    await expect(
      apiFetchJson('/api/capabilities', {
        headers: {
          'X-Request-ID': 'req-caller',
        },
      }),
    ).rejects.toThrow('retrieval-api unavailable');

    expect(getRecordedHeaders(fetchSpy, 0).get('X-Request-ID')).toBe('req-caller');
    expect(logErrorSpy).toHaveBeenCalledWith(
      'api.request_failed',
      expect.objectContaining({
        requestId: 'req-caller',
      }),
    );
  });

  it('extracts backend detail messages from failed JSON responses', async () => {
    const fetchSpy = vi.fn(
      async (): Promise<MockFetchResponse> => ({
        ok: false,
        status: 503,
        json: async () => ({ detail: { message: 'retrieval-api unavailable' } }),
      }),
    );
    globalThis.fetch = asFetch(fetchSpy);

    await expect(apiFetchJson('/api/capabilities')).rejects.toThrow(
      'retrieval-api unavailable',
    );
  });

  it('preserves structured conflict metadata', async () => {
    const fetchSpy = vi.fn(
      async (): Promise<MockFetchResponse> => ({
        ok: false,
        status: 409,
        json: async () => ({
          detail: {
            code: 'SOURCE_CLASSIFICATION_SYNC_CONFLICT',
            message: 'The classification changed',
          },
        }),
      }),
    );
    globalThis.fetch = asFetch(fetchSpy);

    const error: unknown = await apiFetchJson(
      '/api/source-classifications/jobsdb',
    ).catch((caught: unknown) => caught);

    expect(error).toMatchObject({
      name: 'ApiRequestError',
      message: 'The classification changed',
      status: 409,
      code: 'SOURCE_CLASSIFICATION_SYNC_CONFLICT',
      details: {
        code: 'SOURCE_CLASSIFICATION_SYNC_CONFLICT',
        message: 'The classification changed',
      },
      detail: {
        code: 'SOURCE_CLASSIFICATION_SYNC_CONFLICT',
        message: 'The classification changed',
      },
      requestId: 'req-fixed',
    });
  });

  it('retains structured details and the server request id without breaking detail', async () => {
    const fetchSpy = vi.fn(
      async (): Promise<MockFetchResponse> => ({
        ok: false,
        status: 409,
        headers: new Headers({ 'X-Request-ID': 'req-server' }),
        json: async () => ({
          code: 'SOURCE_CLASSIFICATION_UNKNOWN',
          message: 'Classification does not exist',
          details: { classificationId: 'jobsdb:missing' },
        }),
      }),
    );
    globalThis.fetch = asFetch(fetchSpy);

    const error: unknown = await apiFetchJson(
      '/api/source-classifications/jobsdb',
    ).catch((caught: unknown) => caught);

    expect(error).toMatchObject({
      name: 'ApiRequestError',
      message: 'Classification does not exist',
      code: 'SOURCE_CLASSIFICATION_UNKNOWN',
      details: { classificationId: 'jobsdb:missing' },
      requestId: 'req-server',
    });
    expect(logErrorSpy).toHaveBeenCalledWith(
      'api.request_failed',
      expect.objectContaining({ requestId: 'req-server' }),
    );
  });

  it('formats array details into readable messages', () => {
    expect(
      formatApiErrorDetail([
        { msg: 'field required' },
        { message: 'bad source' },
      ]),
    ).toBe('field required; bad source');
  });

  it('preserves backend error_message diagnostics from detail and top-level bodies', async () => {
    expect(
      formatApiErrorDetail({
        scope: 'jobs',
        error_message: 'Model probe failed.',
      }),
    ).toBe('Model probe failed.');

    globalThis.fetch = asFetch(
      vi.fn(
        async (): Promise<MockFetchResponse> => ({
          ok: false,
          status: 422,
          json: async () => ({
            detail: { scope: 'jobs', error_message: 'Missing API key.' },
          }),
        }),
      ),
    );
    await expect(apiFetchJson('/api/settings/ai/test')).rejects.toThrow(
      'Missing API key.',
    );

    globalThis.fetch = asFetch(
      vi.fn(
        async (): Promise<MockFetchResponse> => ({
          ok: false,
          status: 422,
          json: async () => ({ error_message: 'Top-level diagnostic.' }),
        }),
      ),
    );
    await expect(apiFetchJson('/api/settings/ai/test')).rejects.toThrow(
      'Top-level diagnostic.',
    );
  });

  it('does not stringify metadata-only error objects', async () => {
    globalThis.fetch = asFetch(
      vi.fn(
        async (): Promise<MockFetchResponse> => ({
          ok: false,
          status: 422,
          json: async () => ({
            detail: { details: { total: 10001, max_rows: 10000 } },
          }),
        }),
      ),
    );

    await expect(apiFetchJson('/api/jobs/search/export')).rejects.toMatchObject({
      message: 'Request failed with status 422',
    });
  });

  it('keeps timeout abort behavior when the caller provides an abort signal', async () => {
    vi.useFakeTimers();
    const callerController = new AbortController();
    let requestSignal: AbortSignal | undefined;
    let request: Promise<unknown> | undefined;

    try {
      const fetchSpy = vi.fn((_url: string, init?: RequestInit) => {
        const signal = requireAbortSignal(init);
        requestSignal = signal;

        return new Promise<MockFetchResponse>((_resolve, reject) => {
          signal.addEventListener('abort', () => {
            reject(new Error('request aborted'));
          });
        });
      });
      globalThis.fetch = asFetch(fetchSpy);

      request = apiFetchJson('/api/capabilities', {
        signal: callerController.signal,
        timeoutMs: 25,
      });
      const requestRejection = request.catch((error: unknown) => error);

      await vi.advanceTimersByTimeAsync(25);

      expect(requestSignal?.aborted).toBe(true);
      const rejection = await requestRejection;
      expect(rejection).toBeInstanceOf(Error);
      expect((rejection as Error).message).toBe('request aborted');
    } finally {
      request?.catch(() => {});
      vi.useRealTimers();
    }
  });

  it('does not log caller-cancelled requests as application failures', async () => {
    const callerController = new AbortController();
    globalThis.fetch = asFetch(
      vi.fn(() => {
        callerController.abort();
        return Promise.reject(
          new DOMException('The operation was aborted.', 'AbortError'),
        );
      }),
    );

    await expect(
      apiFetchJson('/api/capabilities', { signal: callerController.signal }),
    ).rejects.toMatchObject({ name: 'AbortError' });
    expect(logErrorSpy).not.toHaveBeenCalled();
  });

  it('reports an internal request timeout instead of the browser abort reason', async () => {
    vi.useFakeTimers();
    try {
      globalThis.fetch = asFetch(
        vi.fn(
          (_url: string, init?: RequestInit) =>
            new Promise<MockFetchResponse>((_resolve, reject) => {
              requireAbortSignal(init).addEventListener('abort', () => {
                reject(
                  new DOMException('signal is aborted without reason', 'AbortError'),
                );
              });
            }),
        ),
      );

      const request = apiFetchJson('/api/ai/runs/run-1/retry-failed', {
        method: 'POST',
        timeoutMs: 25,
      });
      const rejection = request.catch((error: unknown) => error);
      await vi.advanceTimersByTimeAsync(25);

      await expect(rejection).resolves.toMatchObject({
        name: 'ApiRequestError',
        message: 'Request timed out after 25 ms',
        code: 'REQUEST_TIMEOUT',
        requestId: 'req-fixed',
      });
      expect(logErrorSpy).toHaveBeenCalledWith(
        'api.request_failed',
        expect.objectContaining({ detail: 'Request timed out after 25 ms' }),
      );
    } finally {
      vi.useRealTimers();
    }
  });

  it('preserves a generated request id on exhausted network failures', async () => {
    globalThis.fetch = asFetch(
      vi.fn(() => Promise.reject(new TypeError('Failed to fetch'))),
    );

    await expect(apiFetchJson('/api/jobs/search')).rejects.toMatchObject({
      name: 'ApiRequestError',
      message: 'Failed to fetch',
      requestId: 'req-fixed',
    });
  });

  it('supports requests governed by a server-side timeout only', async () => {
    vi.useFakeTimers();
    let requestSignal: AbortSignal | undefined;
    try {
      globalThis.fetch = asFetch(
        vi.fn((_url: string, init?: RequestInit) => {
          requestSignal = init?.signal ?? undefined;
          return new Promise<MockFetchResponse>(() => {});
        }),
      );

      void apiFetchJson('/api/ai/runs/run-1/retry-failed', {
        method: 'POST',
        timeoutMs: null,
      });
      await vi.advanceTimersByTimeAsync(700_000);

      expect(requestSignal).toBeUndefined();
      expect(logErrorSpy).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it('keeps caller cancellation available when the internal timeout is disabled', async () => {
    const controller = new AbortController();
    const fetchSpy = vi.fn(
      (_url: string, init?: RequestInit) =>
        new Promise<MockFetchResponse>((_resolve, reject) => {
          requireAbortSignal(init).addEventListener('abort', () => {
            reject(new DOMException('Cancelled', 'AbortError'));
          });
        }),
    );
    globalThis.fetch = asFetch(fetchSpy);

    const request = apiFetchJson('/api/companies', {
      signal: controller.signal,
      timeoutMs: null,
    });
    const result = request.catch((error: unknown) => error);
    expect(fetchSpy).toHaveBeenCalledTimes(1);
    controller.abort();
    expect(await result).toMatchObject({ name: 'AbortError' });
    expect(logErrorSpy).not.toHaveBeenCalled();
  });

  it('reports a timeout while reading the response body instead of returning null', async () => {
    vi.useFakeTimers();
    try {
      globalThis.fetch = asFetch(
        vi.fn(
          async (_url: string, init?: RequestInit): Promise<MockFetchResponse> => ({
            ok: true,
            json: () =>
              new Promise((_resolve, reject) => {
                requireAbortSignal(init).addEventListener('abort', () => {
                  reject(new DOMException('Cancelled body read', 'AbortError'));
                });
              }),
          }),
        ),
      );
      const result = apiFetchJson('/api/stats/overview', {
        timeoutMs: 25,
      }).catch((error: unknown) => error);
      await vi.advanceTimersByTimeAsync(25);
      expect(await result).toMatchObject({ code: 'REQUEST_TIMEOUT' });
    } finally {
      vi.useRealTimers();
    }
  });

  it('returns an export Blob and attaches its monitored request id', async () => {
    const csv = new Blob(['job_id\ncurrent']);
    const fetchSpy = vi.fn(
      async (): Promise<MockFetchResponse> => ({
        ok: true,
        blob: async () => csv,
      }),
    );
    globalThis.fetch = asFetch(fetchSpy);

    expect(await apiFetchBlob('/api/jobs/search/export', { method: 'POST' })).toBe(
      csv,
    );
    expect(getRecordedHeaders(fetchSpy, 0).get('X-Request-ID')).toBe('req-fixed');
  });

  it('preserves export error metadata and never retries a failed POST', async () => {
    const fetchSpy = vi.fn(
      async (): Promise<MockFetchResponse> => ({
        ok: false,
        status: 503,
        headers: new Headers({ 'X-Request-ID': 'export-server' }),
        json: async () => ({
          detail: {
            code: 'job_search_export_unavailable',
            message: 'Export service unavailable',
          },
        }),
      }),
    );
    globalThis.fetch = asFetch(fetchSpy);

    await expect(
      apiFetchBlob('/api/jobs/search/export', { method: 'POST' }),
    ).rejects.toMatchObject({
      status: 503,
      code: 'job_search_export_unavailable',
      requestId: 'export-server',
    });
    expect(fetchSpy).toHaveBeenCalledOnce();
  });

  it('returns completed CSV body and response headers without changing Blob-only callers', async () => {
    const csv = new Blob(['title\n平台']);
    globalThis.fetch = asFetch(
      vi.fn(
        async (): Promise<MockFetchResponse> => ({
          ok: true,
          headers: new Headers({ 'X-Export-Row-Count': '1' }),
          blob: async () => csv,
        }),
      ),
    );
    const result = await apiFetchBlobResponse('/api/jobs/search/export', {
      method: 'POST',
    });
    expect(result.blob).toBe(csv);
    expect(result.headers.get('X-Export-Row-Count')).toBe('1');
    expect(await apiFetchBlob('/api/jobs/search/export', { method: 'POST' })).toBe(
      csv,
    );
  });

  it.each(['headers', 'blob', 'error body'] as const)(
    'bounds export %s with the complete request deadline',
    async (phase) => {
      vi.useFakeTimers();
      try {
        const fetchSpy = vi.fn((_url: string, init?: RequestInit) => {
          const signal = requireAbortSignal(init);
          const pending = () =>
            new Promise<never>((_resolve, reject) =>
              signal.addEventListener('abort', () => {
                reject(new DOMException('Cancelled response', 'AbortError'));
              }),
            );
          if (phase === 'headers') return pending();
          return Promise.resolve<MockFetchResponse>(
            phase === 'blob'
              ? { ok: true, blob: pending }
              : { ok: false, status: 503, json: pending },
          );
        });
        globalThis.fetch = asFetch(fetchSpy);

        const result = apiFetchBlobResponse('/api/jobs/search/export', {
          method: 'POST',
          timeoutMs: 25,
        }).catch((error: unknown) => error);
        await vi.advanceTimersByTimeAsync(25);
        expect(await result).toMatchObject({ code: 'REQUEST_TIMEOUT' });
        expect(requireAbortSignal(fetchSpy.mock.calls[0]?.[1]).aborted).toBe(true);
        expect(fetchSpy).toHaveBeenCalledOnce();
      } finally {
        vi.useRealTimers();
      }
    },
  );

  it('cancels an export body read without logging a business failure', async () => {
    const controller = new AbortController();
    globalThis.fetch = asFetch(
      vi.fn(
        async (_url: string, init?: RequestInit): Promise<MockFetchResponse> => ({
          ok: true,
          blob: () =>
            new Promise((_resolve, reject) =>
              requireAbortSignal(init).addEventListener('abort', () => {
                reject(new DOMException('Cancelled export', 'AbortError'));
              }),
            ),
        }),
      ),
    );
    const result = apiFetchBlobResponse('/api/jobs/search/export', {
      method: 'POST',
      signal: controller.signal,
    }).catch((error: unknown) => error);
    await Promise.resolve();
    controller.abort();
    expect(await result).toMatchObject({ name: 'AbortError' });
    expect(logErrorSpy).not.toHaveBeenCalled();
  });

  it('uses a 15000ms default timeout when timeoutMs is omitted', async () => {
    vi.useFakeTimers();
    try {
      globalThis.fetch = asFetch(
        vi.fn(
          (_url: string, init?: RequestInit) =>
            new Promise<MockFetchResponse>((_resolve, reject) => {
              requireAbortSignal(init).addEventListener('abort', () => {
                reject(
                  new DOMException('signal is aborted without reason', 'AbortError'),
                );
              });
            }),
        ),
      );
      const result = apiFetchJson('/api/stats/overview').catch(
        (error: unknown) => error,
      );
      await vi.advanceTimersByTimeAsync(15_000);
      expect(await result).toMatchObject({
        code: 'REQUEST_TIMEOUT',
        message: 'Request timed out after 15000 ms',
      });
    } finally {
      vi.useRealTimers();
    }
  });

  it('does not retry or log when a caller aborts retryTransient requests with a non-AbortError reason', async () => {
    for (const reason of ['route-change', new Error('unmount-abort')]) {
      logErrorSpy.mockClear();
      const controller = new AbortController();
      const fetchSpy = vi.fn(
        (_url: string, init?: RequestInit) =>
          new Promise<MockFetchResponse>((_resolve, reject) => {
            const signal = requireAbortSignal(init);
            signal.addEventListener('abort', () => {
              reject(signal.reason ?? reason);
            });
          }),
      );
      globalThis.fetch = asFetch(fetchSpy);

      const promise = apiFetchJson('/api/jobs/search', {
        method: 'POST',
        retryTransient: true,
        signal: controller.signal,
      }).catch((error: unknown) => error);

      await Promise.resolve();
      controller.abort(reason);
      const caught = await promise;
      expect(caught).toBe(reason);
      expect(fetchSpy).toHaveBeenCalledOnce();
      expect(logErrorSpy).not.toHaveBeenCalled();
    }
  });

  it('propagates non-AbortError signal.reason during retry backoff and JSON body reads without retrying or logging', async () => {
    vi.useFakeTimers();
    try {
      const retryController = new AbortController();
      const retryFetchSpy = vi
        .fn<(_url: string, _init?: RequestInit) => Promise<MockFetchResponse>>()
        .mockResolvedValueOnce({
          ok: false,
          status: 503,
          json: async () => ({ detail: 'Temporarily unavailable' }),
        });
      globalThis.fetch = asFetch(retryFetchSpy);

      const retryPromise = apiFetchJson('/api/jobs/search', {
        method: 'POST',
        retryTransient: true,
        signal: retryController.signal,
      }).catch((error: unknown) => error);

      await vi.advanceTimersByTimeAsync(0);
      const retryReason = { kind: 'superseded-search' };
      retryController.abort(retryReason);
      expect(await retryPromise).toBe(retryReason);
      expect(retryFetchSpy).toHaveBeenCalledOnce();
      expect(logErrorSpy).not.toHaveBeenCalled();

      const bodyController = new AbortController();
      const bodyFetchSpy = vi
        .fn<(_url: string, _init?: RequestInit) => Promise<MockFetchResponse>>()
        .mockResolvedValueOnce({
          ok: true,
          json: () =>
            new Promise((_resolve, reject) => {
              bodyController.signal.addEventListener('abort', () => {
                reject(new SyntaxError('Body stream interrupted'));
              });
            }),
        });
      globalThis.fetch = asFetch(bodyFetchSpy);

      const bodyPromise = apiFetchJson('/api/jobs/search', {
        method: 'POST',
        retryTransient: true,
        signal: bodyController.signal,
      }).catch((error: unknown) => error);

      await vi.advanceTimersByTimeAsync(0);
      bodyController.abort('');
      expect(await bodyPromise).toBe('');
      expect(bodyFetchSpy).toHaveBeenCalledOnce();
      expect(logErrorSpy).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });
});
