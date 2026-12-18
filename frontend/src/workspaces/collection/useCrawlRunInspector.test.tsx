import { QueryClientProvider } from '@tanstack/react-query';
import { act, cleanup, renderHook } from '@testing-library/react';
import type { ReactNode } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createAppQueryClient } from '@/api/openapiClient';
import type { CrawlTaskListItem } from './types';
import { useCrawlRunInspector } from './useCrawlRunInspector';
import { previewDeadline, useDeadline } from './useDeadline';

function row(status: string, sequence?: number, id = 'a') {
  return {
    crawl_job_id: id,
    status,
    persisted_status: status,
    updated_at: '2026-12-01T08:00:00Z',
    latest_event_sequence: sequence,
  } as CrawlTaskListItem;
}

function events(sequence: number) {
  return Response.json({ total: sequence, events: [{ sequence_no: sequence }] });
}

async function advance(ms = 10) {
  await act(async () => { await vi.advanceTimersByTimeAsync(ms); });
  await act(async () => { await vi.advanceTimersByTimeAsync(10); });
}

function inspect(initial: CrawlTaskListItem) {
  const state = { detail: initial };
  const log = vi.fn(async () => events(state.detail.latest_event_sequence ?? 1));
  const read = vi.fn(async () => Response.json({ ...state.detail, run: state.detail }));
  vi.stubGlobal('fetch', (url: string) => url.includes('/events?') ? log() : read());
  const client = createAppQueryClient();
  const hook = renderHook((item) => useCrawlRunInspector(item.crawl_job_id, item), {
    initialProps: initial,
    wrapper: ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    ),
  });
  return { state, log, read, ...hook };
}

describe('crawl run inspector', () => {
  beforeEach(() => { vi.useFakeTimers(); });
  afterEach(() => {
    cleanup();
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it('polls active detail without repeatedly downloading an unchanged event tail', async () => {
    const { state, log, read, result } = inspect(row('running', 7));
    await advance();
    await advance(10_100);
    expect(read).toHaveBeenCalledTimes(3);
    expect(log).toHaveBeenCalledTimes(1);
    state.detail = row('completed', 9);
    await advance(5_100);
    expect(result.current.eventsQuery.data?.total).toBe(9);
    await advance(30_000);
    expect(read).toHaveBeenCalledTimes(4);
    expect(log).toHaveBeenCalledTimes(2);
  });

  it.each([true, false])('catches a final event returned after a pause (cursor %s)', async (cursor) => {
    const { state, log, result, rerender } = inspect(row('running', cursor ? 1 : undefined));
    await advance();
    let finish!: (response: Response) => void;
    log.mockImplementationOnce(() => new Promise((resolve) => { finish = resolve; }));
    void result.current.eventsQuery.refetch();
    await advance();
    state.detail = row('manual_action_required', cursor ? 2 : undefined);
    log.mockImplementation(async () => events(2));
    rerender(state.detail);
    await result.current.detailQuery.refetch({ cancelRefetch: false });
    await advance();
    expect(log).toHaveBeenCalledTimes(2);
    finish(events(1));
    await advance();
    expect(result.current.eventsQuery.data?.total).toBe(2);
    await advance(30_000);
    expect(log).toHaveBeenCalledTimes(3);
  });

  it('refreshes a cached manual action after another operator resumes the run', async () => {
    const { state, log, read, result, rerender } = inspect(row('manual_action_required', 5));
    await advance();
    state.detail = row('running', 6);
    rerender(state.detail);
    await advance();
    expect(result.current.detailQuery.data?.data.run.status).toBe('running');
    expect(result.current.eventsQuery.data?.total).toBe(6);
    expect(read).toHaveBeenCalledTimes(2);
    expect(log).toHaveBeenCalledTimes(2);
    await advance(5_100);
    expect(read).toHaveBeenCalledTimes(3);
  });

  it('honors event backoff but makes a final read when the worker stops', async () => {
    const { state, log, result, rerender } = inspect(row('running', 1));
    await advance();
    log.mockImplementationOnce(async () => Response.json({ detail: 'busy' }, { status: 429 }));
    state.detail = row('running', 2);
    rerender(state.detail);
    await advance();
    expect(result.current.eventsQuery.isError).toBe(true);
    state.detail = row('running', 3);
    rerender(state.detail);
    await advance(11_000);
    expect(log).toHaveBeenCalledTimes(2);
    state.detail = row('completed', 4);
    rerender(state.detail);
    await advance();
    expect(result.current.eventsQuery.data?.total).toBe(4);
    expect(log).toHaveBeenCalledTimes(3);
  });

  it('never exposes a stale recovery action during a delayed resume refresh', async () => {
    const { state, read, result, rerender } = inspect(row('manual_action_required', 2));
    await advance();
    expect(result.current.detail?.run.status).toBe('manual_action_required');
    let finish!: (response: Response) => void;
    read.mockImplementationOnce(() => new Promise((resolve) => { finish = resolve; }));
    state.detail = row('running', 3);
    rerender(state.detail);
    await advance();
    expect(result.current.detail).toBeNull();
    finish(Response.json({ ...state.detail, run: state.detail }));
    await advance();
    expect(result.current.detail?.run.status).toBe('running');
  });

  it('keeps polling active runs against servers without cursors', async () => {
    const { read, log } = inspect(row('running'));
    await advance(10_100);
    expect(read).toHaveBeenCalledTimes(3);
    expect(log).toHaveBeenCalledTimes(3);
  });

  it('bounds catch-up when the event endpoint stays behind and isolates selected runs', async () => {
    const { state, log, result, rerender } = inspect(row('running', 3));
    await advance();
    log.mockImplementation(async () => events(3));
    state.detail = row('failed', 4);
    rerender(state.detail);
    await advance();
    await advance(30_000);
    expect(log).toHaveBeenCalledTimes(2);
    state.detail = row('completed', 1, 'b');
    log.mockImplementation(async () => events(1));
    rerender(state.detail);
    await advance();
    expect(log).toHaveBeenCalledTimes(3);
    expect(result.current.eventsQuery.data?.total).toBe(1);
  });
});

describe('previewDeadline and useDeadline', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date('2026-12-18T12:00:00Z'));
  });

  afterEach(() => {
    cleanup();
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it('parses deadlines fail-closed and cleans up timers and focus listeners on unmount', () => {
    expect(previewDeadline(null)).toBe(Infinity);
    expect(previewDeadline(undefined)).toBe(Infinity);
    expect(previewDeadline('not-a-timestamp')).toBe(-Infinity);
    const futureIso = '2026-12-18T12:00:05Z';
    expect(previewDeadline(futureIso)).toBe(Date.parse(futureIso));

    const addSpy = vi.spyOn(window, 'addEventListener');
    const removeSpy = vi.spyOn(window, 'removeEventListener');
    const clearSpy = vi.spyOn(window, 'clearTimeout');

    const { result, unmount } = renderHook(
      ({ deadline }) => useDeadline(deadline),
      { initialProps: { deadline: Date.now() + 5_000 } },
    );

    expect(result.current.expired).toBe(false);
    expect(addSpy).toHaveBeenCalledWith('focus', expect.any(Function));

    act(() => {
      vi.advanceTimersByTime(5_000);
    });
    expect(result.current.expired).toBe(true);
    expect(result.current.hasExpired()).toBe(true);

    unmount();
    expect(clearSpy).toHaveBeenCalled();
    expect(removeSpy).toHaveBeenCalledWith('focus', expect.any(Function));
  });

  it('re-evaluates expiration immediately when a background tab regains window focus', () => {
    const start = Date.now();
    const { result } = renderHook(() => useDeadline(start + 10_000));
    expect(result.current.expired).toBe(false);

    vi.setSystemTime(start + 12_000);
    act(() => {
      window.dispatchEvent(new Event('focus'));
    });

    expect(result.current.expired).toBe(true);
  });
});
