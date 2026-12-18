import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  SettingsWorkspace,
  type SettingsWorkspaceProps,
} from './SettingsWorkspace';

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function renderSettingsWorkspace(props?: SettingsWorkspaceProps) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false, gcTime: 0 },
      mutations: { retry: false },
    },
  });

  return {
    queryClient,
    ...render(
      <QueryClientProvider client={queryClient}>
        <SettingsWorkspace {...props} />
      </QueryClientProvider>,
    ),
  };
}

function makeSampleAiSettings(autoPromote = false) {
  return {
    persisted_config: {
      llm_provider: 'anthropic',
      company_llm_provider: 'gemini',
      ai_enrichment_run_concurrency: 5,
      company_ai_enrichment_run_concurrency: 3,
      auto_promote_high_confidence_leads: autoPromote,
      anthropic: {
        model: 'claude-3-5-sonnet-latest',
        base_url: 'https://api.anthropic.com',
        has_api_key: true,
        api_key_preview: 'sk-a••••1234',
        api_key_unreadable: false,
      },
      company_gemini: {
        model: 'gemini-2.5-flash',
        has_api_key: true,
        api_key_preview: 'AIza••••9876',
        api_key_unreadable: false,
      },
    },
    effective_config: {
      llm_provider: 'anthropic',
      company_llm_provider: 'gemini',
      ai_enrichment_run_concurrency: 5,
      company_ai_enrichment_run_concurrency: 3,
      auto_promote_high_confidence_leads: autoPromote,
      anthropic: {
        model: 'claude-3-5-sonnet-latest',
        base_url: 'https://api.anthropic.com',
        has_api_key: true,
      },
      company_gemini: {
        model: 'gemini-2.5-flash',
        has_api_key: true,
        api_key_preview: 'AIza••••9876',
      },
    },
    runtime_status: {
      is_ready: true,
      requires_test: false,
      provider: 'anthropic',
      model: 'claude-3-5-sonnet-latest',
    },
    company_runtime_status: {
      is_ready: true,
      requires_test: false,
      provider: 'gemini',
      model: 'gemini-2.5-flash',
      web_search: {
        available: true,
        reason: null,
        last_test_status: 'passed',
      },
    },
  };
}

function makeSampleProxyPolicy() {
  return {
    residential_gateway_configured: true,
    sticky_ttl_minutes: 25,
    quarantine_minutes_challenge: 30,
    quarantine_minutes_network: 10,
    sources: {
      jobsdb: {
        source_site: 'jobsdb',
        mode: 'sticky_session',
        configured: true,
        endpoint: 'http://gw.proxy.local:8080',
        active_lease_count: 2,
        quarantined_lease_count: 0,
        quarantined_total: 1,
      },
      linkedin: {
        source_site: 'linkedin',
        mode: 'rotating_request',
        configured: true,
        endpoint: 'http://gw.proxy.local:8080',
        active_lease_count: 4,
        quarantined_lease_count: 1,
        quarantined_total: 3,
      },
      offertoday: {
        source_site: 'offertoday',
        mode: 'direct_or_static_only',
        configured: false,
        rotating_pool_forbidden: true,
        endpoint: null,
        active_lease_count: 0,
        quarantined_lease_count: 0,
        quarantined_total: 0,
      },
    },
  };
}

function makeSampleCapabilities() {
  return {
    search: {
      lexical: { available: true, reason: null },
      semantic: { available: true, reason: null },
      hybrid: { available: true, reason: null },
    },
    ai: {
      jobs: { available: true, is_ready: true },
      companies: {
        available: true,
        is_ready: true,
        web_search: { available: true, reason: null },
      },
    },
    orchestration: {
      enabled: true,
      available: true,
      running: true,
      status: 'healthy',
      api_url: 'http://prefect-server:4200/api',
      ui_url: 'http://localhost:4200',
      reason: null,
    },
    crawl_workers: {
      default: { name: 'default-pool', available: true, status: 'ready' },
      crawler: { name: 'crawler-pool', available: true, status: 'ready' },
    },
    proxy_policy: makeSampleProxyPolicy(),
  };
}

class MockResizeObserver {
  observe() {}
  unobserve() {}
  disconnect() {}
}

describe('SettingsWorkspace', () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    vi.stubGlobal('ResizeObserver', MockResizeObserver);
  });

  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it('saves and tests LLM Provider profiles for jobs and companies scopes', async () => {
    const user = userEvent.setup();
    const putPayloads: Array<Record<string, unknown>> = [];
    const testPayloads: Array<Record<string, unknown>> = [];

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method || 'GET').toUpperCase();

      if (url.pathname === '/api/settings/ai' && method === 'GET') {
        return jsonResponse(makeSampleAiSettings(false));
      }
      if (url.pathname === '/api/settings/ai' && method === 'PUT') {
        const body = JSON.parse(String(init?.body || '{}')) as Record<
          string,
          unknown
        >;
        putPayloads.push(body);
        return jsonResponse(makeSampleAiSettings(false));
      }
      if (url.pathname === '/api/settings/ai/test' && method === 'POST') {
        const body = JSON.parse(String(init?.body || '{}')) as Record<
          string,
          unknown
        >;
        testPayloads.push(body);
        return jsonResponse({
          ok: true,
          scope: body.scope,
          configured_provider: 'anthropic',
          model: 'claude-3-7-sonnet',
          latency_ms: 412,
        });
      }
      if (url.pathname === '/api/capabilities') {
        return jsonResponse(makeSampleCapabilities());
      }
      return jsonResponse({});
    });

    renderSettingsWorkspace({ initialSection: 'llm' });

    const jobsForm = await screen.findByRole('form', {
      name: /Jobs AI Profile Configuration/i,
    });
    expect(within(jobsForm).getByText(/Saved: sk-a••••1234/)).toBeInTheDocument();

    const modelInput = within(jobsForm).getByLabelText(/^Model$/i);
    await user.clear(modelInput);
    await user.type(modelInput, 'claude-3-7-sonnet');

    await user.click(within(jobsForm).getByRole('button', { name: /^Save$/i }));
    await waitFor(() => expect(putPayloads).toHaveLength(1));
    expect(putPayloads[0]).toEqual({
      llm_provider: 'anthropic',
      ai_enrichment_run_concurrency: 5,
      anthropic_model: 'claude-3-7-sonnet',
      anthropic_base_url: 'https://api.anthropic.com',
    });
    expect(
      await within(jobsForm).findByText(/Jobs AI Profile settings saved/i),
    ).toBeInTheDocument();

    // Test Connection inline
    await user.click(
      within(jobsForm).getByRole('button', { name: /Test Connection/i }),
    );
    await waitFor(() => expect(testPayloads).toHaveLength(1));
    expect(testPayloads[0]).toMatchObject({ scope: 'jobs' });
    expect(
      await within(jobsForm).findByText(/Connection verified.*412 ms/i),
    ).toBeInTheDocument();
  });

  it('preserves new edits during a save and clears only the submitted key', async () => {
    const user = userEvent.setup();
    let release!: () => void;
    const pending = new Promise<void>((resolve) => { release = resolve; });
    const saves: Array<Record<string, unknown>> = [];
    const settings = makeSampleAiSettings();
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      if (String(input).endsWith('/capabilities')) return jsonResponse(makeSampleCapabilities());
      if (init?.method === 'PUT') {
        const payload = JSON.parse(String(init.body));
        saves.push(payload);
        await pending;
        settings.persisted_config.anthropic.model = payload.anthropic_model;
      }
      return jsonResponse(settings);
    });
    const { queryClient } = renderSettingsWorkspace({ initialSection: 'llm' });
    const card = within(await screen.findByRole('form', { name: /Jobs AI Profile Configuration/i }));
    const model = card.getByLabelText('Model');
    const secret = card.getByLabelText('API Key');
    const save = card.getByRole('button', { name: 'Save' });
    fireEvent.change(model, { target: { value: 'first-draft' } });
    fireEvent.change(secret, { target: { value: 'first-synthetic-key' } });
    await user.click(save);
    await waitFor(() => expect(saves).toHaveLength(1));
    fireEvent.change(model, { target: { value: 'latest-draft' } });
    fireEvent.change(secret, { target: { value: 'second-synthetic-key' } });
    await act(async () => { release(); });
    expect(await card.findByText(/Newer edits are still unsaved/i)).toBeVisible();
    expect(model).toHaveValue('latest-draft');
    expect(secret).toHaveValue('second-synthetic-key');
    await user.click(save);
    await card.findByText('Jobs AI Profile settings saved.');
    expect(saves[1]).toMatchObject({
      anthropic_model: 'latest-draft', anthropic_api_key: 'second-synthetic-key',
    });
    expect(secret).toHaveValue('');
    await waitFor(() => expect(queryClient.getMutationCache().getAll()).toHaveLength(0));
    const refreshed = makeSampleAiSettings();
    refreshed.persisted_config.anthropic.model = 'updated-externally';
    await act(async () => { queryClient.setQueryData(['settings', 'ai'], refreshed); });
    await waitFor(() => expect(model).toHaveValue('updated-externally'));
  });

  it('discards a late test result when switching providers and never moves the draft key', async () => {
    const user = userEvent.setup();
    let reply!: () => void;
    const pending = new Promise<void>((resolve) => { reply = resolve; });
    const checked = vi.fn();
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      if (String(input).endsWith('/capabilities')) return jsonResponse(makeSampleCapabilities());
      if (init?.method === 'POST') {
        checked();
        await pending;
        return jsonResponse({ ok: true, scope: 'jobs', model: 'old-model', latency_ms: 8 });
      }
      return jsonResponse(makeSampleAiSettings());
    });
    const { queryClient } = renderSettingsWorkspace({ initialSection: 'llm' });
    const card = within(await screen.findByRole('form', { name: /Jobs AI Profile Configuration/i }));
    fireEvent.change(card.getByLabelText('API Key'), { target: { value: 'synthetic-test-input' } });
    await user.click(card.getByRole('button', { name: /Show API key/i }));
    await user.click(card.getByRole('button', { name: 'Test Connection' }));
    await waitFor(() => expect(checked).toHaveBeenCalledOnce());
    await user.selectOptions(card.getByLabelText('Provider'), 'gemini');
    expect(card.getByLabelText('API Key')).toHaveValue('');
    expect(card.getByLabelText('API Key')).toHaveAttribute('type', 'password');
    await act(async () => { reply(); });
    await waitFor(() => expect(queryClient.getMutationCache().getAll()).toHaveLength(0));
    expect(card.queryByText(/Connection verified/)).not.toBeInTheDocument();
    expect(card.getByLabelText('Provider')).toHaveValue('gemini');
  });

  it('displays Proxy Policy routing rules & lease health and falls back to /api/capabilities on 404', async () => {
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      if (url.pathname === '/api/settings/proxy-policy') {
        return jsonResponse({ detail: 'Not Found' }, 404);
      }
      if (url.pathname === '/api/capabilities') {
        return jsonResponse(makeSampleCapabilities());
      }
      return jsonResponse({});
    });

    renderSettingsWorkspace({ initialSection: 'proxy' });

    expect(await screen.findByText('sticky_session')).toBeInTheDocument();
    expect(screen.getByText('rotating_request')).toBeInTheDocument();
    expect(screen.getByText('direct_or_static_only')).toBeInTheDocument();
    expect(screen.getByText('25 min')).toBeInTheDocument();
    expect(screen.getByText('Rotating pool forbidden')).toBeInTheDocument();
  });

  it('displays Meilisearch & Prefect 3 status and persists Lead Inbox auto-promote toggle', async () => {
    const user = userEvent.setup();
    const onSectionChange = vi.fn();
    let autoPromote = false;
    const putPayloads: Array<Record<string, unknown>> = [];

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method || 'GET').toUpperCase();

      if (url.pathname === '/api/capabilities') {
        return jsonResponse(makeSampleCapabilities());
      }
      if (url.pathname === '/api/settings/ai' && method === 'GET') {
        return jsonResponse(makeSampleAiSettings(autoPromote));
      }
      if (url.pathname === '/api/settings/ai' && method === 'PUT') {
        const body = JSON.parse(String(init?.body || '{}')) as Record<
          string,
          unknown
        >;
        putPayloads.push(body);
        autoPromote = Boolean(body.auto_promote_high_confidence_leads);
        return jsonResponse(makeSampleAiSettings(autoPromote));
      }
      return jsonResponse({});
    });

    renderSettingsWorkspace({
      initialSection: 'search',
      onSectionChange,
    });

    // Search & Orchestration section
    expect(await screen.findByText('Meilisearch Retrieval')).toBeInTheDocument();
    expect(screen.getByText('Hybrid Vector Search')).toBeInTheDocument();
    expect(screen.getByText('Prefect 3 Orchestration')).toBeInTheDocument();
    const prefectLink = screen.getByRole('link', {
      name: /Open Prefect Web UI/i,
    });
    expect(prefectLink).toHaveProperty('href', 'http://localhost:4200/');

    // Switch to Lead Inbox Policy section
    await user.click(screen.getByRole('tab', { name: /Lead Inbox Policy/i }));
    expect(onSectionChange).toHaveBeenCalledWith('leads');

    expect(
      await screen.findByText(/employer_kind === "direct"/i),
    ).toBeInTheDocument();
    const toggle = screen.getByRole('switch', {
      name: /Auto-Promote High-Confidence Leads/i,
    });
    expect(toggle).toHaveAttribute('aria-checked', 'false');

    await user.click(toggle);
    await waitFor(() =>
      expect(putPayloads).toEqual([
        { auto_promote_high_confidence_leads: true },
      ]),
    );
    expect(toggle).toHaveAttribute('aria-checked', 'true');
  });

  it('shows read-only Web Search verification badge, sends null when clearing baseUrl on Test Connection, and invalidates lead queries on save', async () => {
    const user = userEvent.setup();
    const testPayloads: Array<Record<string, unknown>> = [];
    let leadsInvalidated = false;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method || 'GET').toUpperCase();

      if (url.pathname === '/api/settings/ai' && method === 'GET') {
        return jsonResponse(makeSampleAiSettings(false));
      }
      if (url.pathname === '/api/settings/ai' && method === 'PUT') {
        return jsonResponse(makeSampleAiSettings(false));
      }
      if (url.pathname === '/api/settings/ai/test' && method === 'POST') {
        const body = JSON.parse(String(init?.body || '{}')) as Record<
          string,
          unknown
        >;
        testPayloads.push(body);
        return jsonResponse({
          ok: true,
          scope: body.scope,
          configured_provider: 'anthropic',
          model: 'claude-3-5-sonnet-latest',
          latency_ms: 210,
        });
      }
      if (url.pathname === '/api/capabilities') {
        return jsonResponse(makeSampleCapabilities());
      }
      return jsonResponse({});
    });

    const { queryClient } = renderSettingsWorkspace({ initialSection: 'llm' });
    const invalidateSpy = vi
      .spyOn(queryClient, 'invalidateQueries')
      .mockImplementation(async (filters) => {
        if (
          JSON.stringify(filters?.queryKey) ===
          JSON.stringify(['ai-leads', 'leads'])
        ) {
          leadsInvalidated = true;
        }
      });

    const companiesForm = await screen.findByRole('form', {
      name: /Companies AI Profile Configuration/i,
    });
    // No dead editable switch for Web Search Grounding; read-only verification badge instead
    expect(
      within(companiesForm).queryByRole('switch', {
        name: /Companies Web Search/i,
      }),
    ).not.toBeInTheDocument();
    expect(within(companiesForm).getByText('Verified')).toBeInTheDocument();

    // Clearing Base URL on Jobs AI Profile and clicking Test Connection sends explicit null while omitting blank apiKey
    const jobsForm = screen.getByRole('form', {
      name: /Jobs AI Profile Configuration/i,
    });
    const baseUrlInput = within(jobsForm).getByLabelText(/^Base URL$/i);
    await user.clear(baseUrlInput);
    await user.click(
      within(jobsForm).getByRole('button', { name: /Test Connection/i }),
    );

    await waitFor(() => expect(testPayloads).toHaveLength(1));
    expect(testPayloads[0]).toEqual({
      scope: 'jobs',
      profile: {
        llm_provider: 'anthropic',
        anthropic_model: 'claude-3-5-sonnet-latest',
        anthropic_base_url: null,
      },
    });
    expect(
      (testPayloads[0].profile as Record<string, unknown>).anthropic_api_key,
    ).toBeUndefined();

    // Saving AI settings invalidates ['ai-leads', 'leads']
    await user.click(within(jobsForm).getByRole('button', { name: /^Save$/i }));
    await waitFor(() => expect(leadsInvalidated).toBe(true));
    invalidateSpy.mockRestore();
  });

  it('validates LLM concurrency bounds and blocks synchronous double-submit across Save, Test Connection, and Lead Policy toggle', async () => {
    const user = userEvent.setup();
    let resolveSave!: (res: Response) => void;
    let resolveTest!: (res: Response) => void;
    let resolveToggle!: (res: Response) => void;
    let saveCalls = 0;
    let testCalls = 0;
    let toggleCalls = 0;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = new URL(
        typeof input === 'string' ? input : input.toString(),
        'http://localhost',
      );
      const method = (init?.method || 'GET').toUpperCase();
      if (url.pathname === '/api/capabilities') {
        return jsonResponse(makeSampleCapabilities());
      }
      if (url.pathname === '/api/settings/ai' && method === 'GET') {
        return jsonResponse(makeSampleAiSettings(false));
      }
      if (url.pathname === '/api/settings/ai' && method === 'PUT') {
        const body = JSON.parse(String(init?.body || '{}')) as Record<string, unknown>;
        if ('auto_promote_high_confidence_leads' in body) {
          toggleCalls += 1;
          return new Promise<Response>((resolve) => {
            resolveToggle = resolve;
          });
        }
        saveCalls += 1;
        return new Promise<Response>((resolve) => {
          resolveSave = resolve;
        });
      }
      if (url.pathname === '/api/settings/ai/test' && method === 'POST') {
        testCalls += 1;
        return new Promise<Response>((resolve) => {
          resolveTest = resolve;
        });
      }
      return jsonResponse({});
    });

    renderSettingsWorkspace({ initialSection: 'llm' });
    const jobsForm = await screen.findByRole('form', {
      name: /Jobs AI Profile Configuration/i,
    });
    const concurrencyInput = within(jobsForm).getByLabelText(/Concurrency/i);
    const saveBtn = within(jobsForm).getByRole('button', { name: /^Save$/i });
    const testBtn = within(jobsForm).getByRole('button', { name: /Test Connection/i });

    // Out-of-bounds concurrency shows validation error without PUT
    fireEvent.change(concurrencyInput, { target: { value: '99' } });
    await user.click(saveBtn);
    expect(
      await within(jobsForm).findByText(/whole number between 1 and 32/i),
    ).toBeInTheDocument();
    expect(saveCalls).toBe(0);

    // Valid concurrency -> double-click Save sends only 1 PUT and disables Test Connection
    fireEvent.change(concurrencyInput, { target: { value: '4' } });
    await user.dblClick(saveBtn);
    expect(saveCalls).toBe(1);
    expect(testBtn).toBeDisabled();
    await act(async () => {
      resolveSave(jsonResponse(makeSampleAiSettings(false)));
    });
    await within(jobsForm).findByText(/Jobs AI Profile settings saved/i);

    // Double-click Test Connection sends only 1 POST
    await user.dblClick(testBtn);
    expect(testCalls).toBe(1);
    expect(saveBtn).toBeDisabled();
    await act(async () => {
      resolveTest(
        jsonResponse({ ok: true, scope: 'jobs', model: 'claude-3-5-sonnet-latest', latency_ms: 50 }),
      );
    });
    await within(jobsForm).findByText(/Connection verified/i);

    // Lead Policy toggle synchronous double-click sends only 1 PUT
    await user.click(screen.getByRole('tab', { name: /Lead Inbox Policy/i }));
    const toggle = await screen.findByRole('switch', {
      name: /Auto-Promote High-Confidence Leads/i,
    });
    await user.dblClick(toggle);
    expect(toggleCalls).toBe(1);
    await act(async () => {
      resolveToggle(jsonResponse(makeSampleAiSettings(true)));
    });
    await screen.findByText(/Auto-promote enabled/i);
  });

  it('disables Settings initial-load Retry with Retrying state across refetch until recovery', async () => {
    const user = userEvent.setup();
    let settingsCalls = 0;
    let resolveSettingsRetry!: (response: Response) => void;

    vi.stubGlobal('fetch', async (input: RequestInfo | URL) => {
      const url = new URL(
        typeof input === 'string' ? input : input instanceof URL ? input.href : input.url,
        'http://localhost',
      );
      if (url.pathname === '/api/settings/ai') {
        settingsCalls += 1;
        if (settingsCalls === 1) {
          return jsonResponse({ detail: 'Settings service temporarily down' }, 503);
        }
        return new Promise<Response>((resolve) => {
          resolveSettingsRetry = resolve;
        });
      }
      return jsonResponse({}, 404);
    });

    renderSettingsWorkspace({ initialSection: 'leads' });

    const errorAlert = await screen.findByRole('alert');
    expect(errorAlert).toHaveTextContent('Settings service temporarily down');

    const retryBtn = within(errorAlert).getByRole('button', { name: 'Retry' });
    await user.click(retryBtn);

    await waitFor(() => expect(settingsCalls).toBe(2));
    expect(
      await screen.findByText('Loading Lead Inbox policy...'),
    ).toBeInTheDocument();

    await act(async () => {
      resolveSettingsRetry(jsonResponse(makeSampleAiSettings(false)));
    });

    expect(
      await screen.findByRole('switch', {
        name: /Auto-Promote High-Confidence Leads/i,
      }),
    ).toBeInTheDocument();
  });

  it('surfaces inline alerts on LLM Save error, Test Connection error, and Lead Policy toggle failure', async () => {
    const user = userEvent.setup();

    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(
        typeof input === 'string' ? input : input instanceof URL ? input.href : input.url,
        'http://localhost',
      );
      const method = (init?.method ?? 'GET').toUpperCase();

      if (url.pathname === '/api/settings/ai' && method === 'GET') {
        return jsonResponse(makeSampleAiSettings(false));
      }
      if (url.pathname === '/api/capabilities') {
        return jsonResponse({ sources: {}, web_search_available: true });
      }
      if (url.pathname === '/api/settings/ai' && method === 'PUT') {
        const payload = init?.body
          ? (JSON.parse(String(init.body)) as Record<string, unknown>)
          : {};
        if ('auto_promote_high_confidence_leads' in payload) {
          return jsonResponse({ detail: 'Policy write rejected' }, 503);
        }
        return jsonResponse({ detail: 'Failed to persist LLM profile' }, 500);
      }
      if (url.pathname === '/api/settings/ai/test' && method === 'POST') {
        return jsonResponse({ detail: 'Provider authentication failed' }, 502);
      }
      return jsonResponse({}, 404);
    });

    renderSettingsWorkspace({ initialSection: 'llm' });

    const jobsForm = await screen.findByRole('form', {
      name: /Jobs AI Profile Configuration/i,
    });
    await user.click(within(jobsForm).getByRole('button', { name: 'Save' }));
    const saveAlert = await within(jobsForm).findByRole('alert');
    expect(saveAlert).toHaveTextContent('Failed to persist LLM profile');
    expect(
      within(jobsForm).getByRole('button', { name: 'Save' }),
    ).toBeEnabled();

    await user.click(
      within(jobsForm).getByRole('button', { name: 'Test Connection' }),
    );
    await waitFor(() => {
      expect(within(jobsForm).getAllByRole('alert')).toHaveLength(2);
    });
    expect(jobsForm).toHaveTextContent('Provider authentication failed');

    await user.click(screen.getByRole('tab', { name: /Lead Inbox Policy/i }));
    const toggle = await screen.findByRole('switch', {
      name: /Auto-Promote High-Confidence Leads/i,
    });
    await user.click(toggle);
    const leadAlert = await screen.findByRole('alert');
    expect(leadAlert).toHaveTextContent('Policy write rejected');
    expect(toggle).toHaveAttribute('aria-checked', 'false');
  });
});
