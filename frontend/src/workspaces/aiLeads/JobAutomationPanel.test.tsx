import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, expect, it, vi } from 'vitest';
import { JobAutomationPanel } from './JobAutomationPanel';
import type { OpenApiResponse } from '@/api/openapiClient';

const initial = {
  enabled: false, paused: false, quota_date: '2026-12-19', daily_limit: 0,
  reserved: 0, remaining: 0, recent_reserved: 0, batch_size: 20, concurrency: 1,
  source_options: ['jobsdb', 'ctgoodjobs'], source_sites: [],
  last_tick_at: null, last_outcome: null, next_check_at: null, blocked_reason: null,
};

function mount(current: OpenApiResponse<'/api/ai/automation'> = initial, conflict = false) {
  const requests: string[] = [];
  vi.stubGlobal('fetch', vi.fn(async (url: string, init: RequestInit = {}) => {
    const path = new URL(String(url), 'https://app.test').pathname;
    requests.push(path);
    if (init.method === 'PUT') {
      if (conflict) return Response.json({ detail: 'Test Jobs first' }, { status: 409 });
      const body = JSON.parse(String(init.body));
      current = { ...current, ...body, remaining: body.daily_limit };
    }
    if (init.method === 'POST') current = { ...current, paused: path.endsWith('/pause') };
    return Response.json(current);
  }));
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } });
  render(<QueryClientProvider client={queryClient}><JobAutomationPanel /></QueryClientProvider>);
  return requests;
}

afterEach(() => vi.unstubAllGlobals());

it('explains the smaller recovery batch without clearing a manual pause', async () => {
  mount({
    ...initial, enabled: true, paused: true, daily_limit: 112, reserved: 100, remaining: 12,
    next_check_at: '2026-12-19T16:05:00Z',
  });
  const message = await screen.findByText(/Provider recovery/);
  expect(message).toHaveTextContent('00:05 HKT');
  expect(message).toHaveTextContent('up to 3 jobs');
  expect(screen.getByText('Paused')).toBeInTheDocument();
  expect(screen.getByText(/100 of 112 reserved/)).toBeInTheDocument();
});

it('requires a daily limit and a nonempty explicit scope, then allows pause and resume', async () => {
  const user = userEvent.setup();
  const requests = mount();
  await user.click(await screen.findByRole('button', { name: 'Schedule settings' }));
  await user.click(screen.getByLabelText('Enable automatic job enrichment'));
  await user.click(screen.getByLabelText('All collection sources'));
  const submit = screen.getByRole('button', { name: 'Enable and save' });
  expect(submit).toBeDisabled();
  await user.click(screen.getByLabelText(/JobsDB/i));
  await user.click(submit);
  expect(requests).toHaveLength(1);
  const cap = screen.getByLabelText('Daily job limit');
  await user.clear(cap);
  await user.type(cap, '112');
  await user.click(submit);
  expect(await screen.findByText(/0 of 112 reserved/)).toBeInTheDocument();
  await user.click(await screen.findByRole('button', { name: 'Pause schedule' }));
  await user.click(await screen.findByRole('button', { name: 'Resume schedule' }));
  expect(await screen.findByText('On')).toBeInTheDocument();
  expect(requests).toEqual(['/api/ai/automation', '/api/ai/automation', '/api/ai/automation/pause', '/api/ai/automation/resume']);
});

it('preserves unsaved settings and never advertises success after a profile rejection', async () => {
  const user = userEvent.setup();
  mount({ ...initial, daily_limit: 5 }, true);
  await user.click(await screen.findByRole('button', { name: 'Schedule settings' }));
  await user.click(screen.getByLabelText('Enable automatic job enrichment'));
  await user.click(screen.getByRole('button', { name: 'Enable and save' }));
  expect(await screen.findByRole('alert')).toBeInTheDocument();
  expect(screen.getByText('Off')).toBeInTheDocument();
  expect(screen.getByLabelText('Daily job limit')).toHaveValue(5);
});
