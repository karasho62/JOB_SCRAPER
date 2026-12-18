import { act, renderHook } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { apiPath, API_PREFIX } from './base';
import {
  ApiRequestError,
  apiFetchJson,
  apiFetchJsonResponse,
} from './client';
import { formatApiErrorDetail } from './errors';
import { apiFetchTyped, apiFetchTypedResponse } from './openapiClient';
import { useMediaQuery } from '@/lib/useMediaQuery';

function jsonResponse(
  body: unknown,
  status = 200,
  headers: Record<string, string> = {},
): Response {
  return new Response(body === null ? 'null' : JSON.stringify(body), {
    status,
    headers: {
      'Content-Type': 'application/json',
      ...headers,
    },
  });
}

describe('API client, query encoding, error envelopes, and hook contracts (Wave 14B)', () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it('normalizes relative, leading-slash, and empty paths in apiPath', () => {
    expect(API_PREFIX).toBe('/api');
    expect(apiPath('')).toBe('/api');
    expect(apiPath('jobs/search')).toBe('/api/jobs/search');
    expect(apiPath('/jobs/search')).toBe('/api/jobs/search');
  });

  it('formats nested detail envelopes, Pydantic body paths, code fallbacks, and blanks in formatApiErrorDetail', () => {
    expect(
      formatApiErrorDetail({
        detail: [
          { loc: ['body', 'salary_min'], msg: 'Input should be >= 0' },
          { loc: ['query', 'page'], reason: 'Exceeds max page' },
          '   ',
        ],
      }),
    ).toBe('salary_min: Input should be >= 0; query.page: Exceeds max page');

    expect(
      formatApiErrorDetail({
        issues: [{ error_message: 'Duplicate canonical employer' }],
      }),
    ).toBe('Duplicate canonical employer');

    expect(formatApiErrorDetail({ code: 'ERR_RATE_LIMITED' })).toBe(
      'ERR_RATE_LIMITED',
    );
    expect(formatApiErrorDetail('   ', 'Fallback detail')).toBe(
      'Fallback detail',
    );
    expect(formatApiErrorDetail(null, null)).toBeNull();
  });

  it('encodes pathParams, scalar 0/false, and array query params in apiFetchTyped while preserving custom headers', async () => {
    const capturedCalls: Array<{ url: string; headers: Headers; method: string }> =
      [];

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' ? input : input.toString();
      capturedCalls.push({
        url,
        headers: new Headers(init?.headers),
        method: String(init?.method ?? 'GET'),
      });
      return jsonResponse(
        { items: [], total: 0 },
        200,
        { 'X-Request-ID': 'srv-typed-req-1' },
      );
    });

    const result = await apiFetchTypedResponse('/api/ai/runs/{run_id}/items', {
      pathParams: { run_id: 'run/a?b#c' },
      query: {
        status: 'failed',
        limit: 0,
        offset: 0,
        cursor: undefined,
      } as never,
      headers: {
        'X-Custom-Trace': 'trace-123',
      },
    });

    expect(result.requestId).toBe('srv-typed-req-1');
    expect(capturedCalls[0]?.url).toBe(
      '/api/ai/runs/run%2Fa%3Fb%23c/items?status=failed&limit=0&offset=0',
    );
    expect(capturedCalls[0]?.headers.get('X-Custom-Trace')).toBe('trace-123');

    await apiFetchTyped('/api/companies', {
      query: {
        page: 1,
        q: undefined,
        tags: ['hk', 'sg', null, undefined],
        exact: false,
      } as never,
      body: undefined,
    });

    expect(capturedCalls[1]?.url).toBe(
      '/api/companies?page=1&tags=hk&tags=sg&exact=false',
    );
  });

  it('retries POST only when retryTransient=true and never retries PUT/PATCH/DELETE mutations', async () => {
    vi.useFakeTimers();
    let putCalls = 0;
    let postCalls = 0;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (_input, init) => {
      const method = String(init?.method ?? 'GET').toUpperCase();
      if (method === 'PUT') {
        putCalls += 1;
        return jsonResponse({ detail: 'Upstream busy' }, 503);
      }
      postCalls += 1;
      if (postCalls < 2) {
        return jsonResponse({ detail: 'Transient 503' }, 503);
      }
      return jsonResponse({ ok: true }, 200, { 'X-Request-ID': 'post-ok-2' });
    });

    await expect(
      apiFetchJson('/api/settings/ai', {
        method: 'PUT',
        retryTransient: true,
        body: '{}',
      }),
    ).rejects.toMatchObject({
      name: 'ApiRequestError',
      status: 503,
      message: 'Upstream busy',
    });
    expect(putCalls).toBe(1);

    const postPromise = apiFetchJsonResponse<{ ok: boolean }>('/api/jobs/search', {
      method: 'POST',
      retryTransient: true,
      body: '{}',
    });
    await vi.advanceTimersByTimeAsync(300);
    const postResult = await postPromise;
    expect(postCalls).toBe(2);
    expect(postResult).toEqual({ data: { ok: true }, requestId: 'post-ok-2' });
  });

  it('falls back cleanly on non-JSON 502 error bodies and respects pre-aborted AbortSignals without logging', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (_input, init) => {
      if (init?.signal?.aborted) {
        throw init.signal.reason;
      }
      return new Response('<html>502 Bad Gateway</html>', {
        status: 502,
        headers: {
          'Content-Type': 'text/html',
          'X-Request-ID': 'nginx-502-id',
        },
      });
    });

    await expect(apiFetchJson('/api/stats/overview')).rejects.toMatchObject({
      status: 502,
      message: 'Request failed with status 502',
      requestId: 'nginx-502-id',
    });
    expect(errorSpy).toHaveBeenCalledTimes(1);

    errorSpy.mockClear();
    const controller = new AbortController();
    controller.abort(new DOMException('Caller cancelled early', 'AbortError'));

    await expect(
      apiFetchJson('/api/stats/overview', {
        signal: controller.signal,
        timeoutMs: 0,
      }),
    ).rejects.toMatchObject({
      name: 'AbortError',
      message: 'Caller cancelled early',
    });
    expect(errorSpy).not.toHaveBeenCalled();

    // Ensure ApiRequestError preserves default fields cleanly
    const err = new ApiRequestError('Boom');
    expect(err.status).toBeNull();
    expect(err.code).toBeNull();
    expect(err.requestId).toBeNull();
  });

  it('re-subscribes cleanly when useMediaQuery query string changes and removes old listener', () => {
    const listeners = new Map<string, Set<() => void>>();
    const matchesByQuery = new Map<string, boolean>([
      ['(width < 40rem)', false],
      ['(width < 64rem)', true],
    ]);

    vi.spyOn(window, 'matchMedia').mockImplementation((query: string) => ({
      get matches() {
        return matchesByQuery.get(query) ?? false;
      },
      media: query,
      onchange: null,
      addListener: vi.fn(),
      removeListener: vi.fn(),
      dispatchEvent: vi.fn(),
      addEventListener: (_event: string, cb: EventListenerOrEventListenerObject) => {
        const set = listeners.get(query) ?? new Set();
        set.add(cb as () => void);
        listeners.set(query, set);
      },
      removeEventListener: (
        _event: string,
        cb: EventListenerOrEventListenerObject,
      ) => {
        listeners.get(query)?.delete(cb as () => void);
      },
    }) as MediaQueryList);

    const { result, rerender, unmount } = renderHook(
      ({ q }) => useMediaQuery(q),
      { initialProps: { q: '(width < 40rem)' } },
    );

    expect(result.current).toBe(false);
    expect(listeners.get('(width < 40rem)')?.size).toBe(1);

    rerender({ q: '(width < 64rem)' });
    expect(listeners.get('(width < 40rem)')?.size).toBe(0);
    expect(listeners.get('(width < 64rem)')?.size).toBe(1);
    expect(result.current).toBe(true);

    act(() => {
      matchesByQuery.set('(width < 64rem)', false);
      listeners.get('(width < 64rem)')?.forEach((cb) => cb());
    });
    expect(result.current).toBe(false);

    unmount();
    expect(listeners.get('(width < 64rem)')?.size).toBe(0);
  });
});
