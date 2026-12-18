import * as React from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { renderHook, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { useProxyPolicyQuery } from './workspaceQueries';
import { extractSettingsError } from '@/workspaces/settings/types';

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

describe('useProxyPolicyQuery & extractSettingsError', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('falls back to /api/capabilities on 404/501 but surfaces 503 errors directly', async () => {
    const fetchSpy = vi
      .spyOn(globalThis, 'fetch')
      .mockImplementation(async (input) => {
        const url = typeof input === 'string' ? input : input.toString();
        if (url === '/api/settings/proxy-policy') {
          return jsonResponse({ detail: 'Proxy store down' }, 503);
        }
        return jsonResponse({
          proxy_policy: {
            residential_gateway_configured: true,
            sources: { jobsdb: { mode: 'sticky_session' } },
          },
        });
      });

    const client = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const wrapper = ({ children }: { children: React.ReactNode }) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    );

    const { result } = renderHook(() => useProxyPolicyQuery(), { wrapper });
    await waitFor(() => expect(result.current.isError).toBe(true));
    expect((result.current.error as Error).message).toContain('Proxy store down');
    expect(
      fetchSpy.mock.calls.some(([u]) => String(u).includes('/api/capabilities')),
    ).toBe(false);
  });

  it('formats Pydantic validation arrays and detail objects in extractSettingsError', () => {
    expect(
      extractSettingsError({
        detail: [
          { loc: ['body', 'concurrency'], msg: 'must be less than or equal to 32' },
        ],
      }),
    ).toBe('concurrency: must be less than or equal to 32');

    expect(
      extractSettingsError({
        detail: { message: 'Invalid provider base URL' },
        message: 'fallback',
      }),
    ).toBe('Invalid provider base URL');
  });
});
