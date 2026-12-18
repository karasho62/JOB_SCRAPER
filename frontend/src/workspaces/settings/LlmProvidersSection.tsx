import * as React from 'react';
import {
  AlertCircle,
  CheckCircle2,
  Eye,
  EyeOff,
  Globe,
  Loader2,
  PlugZap,
  RefreshCw,
  Save,
} from 'lucide-react';
import { Badge, Button, Input, NativeSelect } from '@/components/ui';
import {
  useAiSettingsQuery,
  useRuntimeCapabilitiesQuery,
  useTestAiProfileMutation,
  useUpdateAiSettingsMutation,
} from './useSettings';
import {
  DEFAULT_CUSTOM_API_FORMATS,
  DEFAULT_PROVIDERS,
  extractSettingsError,
  type AiProviderCatalogItem,
  type AiRuntimeStatus,
  type AiScopeKey,
  type AiSettingsResponse,
  type AiSettingsTestRequest,
  type AiSettingsTestResponse,
  type AiSettingsUpdateRequest,
  type ProviderSecretConfig,
} from './types';

interface ScopeDraftState {
  provider: string;
  model: string;
  baseUrl: string;
  apiFormat: string;
  apiKey: string;
  concurrency: string;
}

interface ScopeFeedback {
  tone: 'success' | 'danger';
  message: string;
  detail?: string;
}

function getProviderSection(
  settings: AiSettingsResponse | undefined,
  scope: AiScopeKey,
  provider: string,
): {
  persisted?: ProviderSecretConfig;
  effective?: ProviderSecretConfig;
} {
  const key = (
    scope === 'companies' ? `company_${provider}` : provider
  ) as keyof NonNullable<AiSettingsResponse['persisted_config']>;
  const persisted = settings?.persisted_config?.[key] as
    | ProviderSecretConfig
    | undefined;
  const effective = settings?.effective_config?.[key] as
    | ProviderSecretConfig
    | undefined;
  return { persisted, effective };
}

function buildScopeDraft(
  settings: AiSettingsResponse | undefined,
  scope: AiScopeKey,
  providerOverride?: string,
): ScopeDraftState {
  const provider =
    providerOverride ??
    (scope === 'companies'
      ? settings?.persisted_config?.company_llm_provider ||
        settings?.effective_config?.company_llm_provider ||
        'anthropic'
      : settings?.persisted_config?.llm_provider ||
        settings?.effective_config?.llm_provider ||
        'anthropic');

  const { persisted, effective } = getProviderSection(
    settings,
    scope,
    provider,
  );
  const rawConcurrency =
    scope === 'companies'
      ? settings?.persisted_config?.company_ai_enrichment_run_concurrency ??
        settings?.effective_config?.company_ai_enrichment_run_concurrency ??
        3
      : settings?.persisted_config?.ai_enrichment_run_concurrency ??
        settings?.effective_config?.ai_enrichment_run_concurrency ??
        5;

  return {
    provider,
    model: persisted?.model ?? effective?.model ?? '',
    baseUrl: persisted?.base_url ?? effective?.base_url ?? '',
    apiFormat:
      persisted?.api_format ??
      effective?.api_format ??
      'openai_chat_completions',
    apiKey: '',
    concurrency: String(rawConcurrency ?? 5),
  };
}

function getScopeStatusBadge(status?: AiRuntimeStatus): {
  label: string;
  variant: 'success' | 'warning' | 'secondary';
} {
  if (status?.is_ready) return { label: 'Ready', variant: 'success' };
  if (status?.requires_test) return { label: 'Needs Test', variant: 'warning' };
  return { label: 'Not Configured', variant: 'secondary' };
}

function buildUpdatePayloadForScope(
  scope: AiScopeKey,
  draft: ScopeDraftState,
): AiSettingsUpdateRequest {
  const prefix = scope === 'companies' ? 'company_' : '';
  const body: Record<string, unknown> = {};
  const parsedConcurrency = Math.max(
    1,
    Math.min(Math.floor(Number(draft.concurrency) || 1), 32),
  );

  if (scope === 'companies') {
    body.company_llm_provider = draft.provider;
    body.company_ai_enrichment_run_concurrency = parsedConcurrency;
  } else {
    body.llm_provider = draft.provider;
    body.ai_enrichment_run_concurrency = parsedConcurrency;
  }

  if (draft.provider === 'anthropic') {
    body[`${prefix}anthropic_model`] = draft.model.trim() || null;
    body[`${prefix}anthropic_base_url`] = draft.baseUrl.trim() || null;
    if (draft.apiKey.trim()) {
      body[`${prefix}anthropic_api_key`] = draft.apiKey.trim();
    }
  } else if (draft.provider === 'gemini') {
    body[`${prefix}gemini_model`] = draft.model.trim() || null;
    if (draft.apiKey.trim()) {
      body[`${prefix}gemini_api_key`] = draft.apiKey.trim();
    }
  } else if (draft.provider === 'custom') {
    body[`${prefix}custom_model`] = draft.model.trim() || null;
    body[`${prefix}custom_base_url`] = draft.baseUrl.trim() || null;
    body[`${prefix}custom_api_format`] = draft.apiFormat || null;
    if (draft.apiKey.trim()) {
      body[`${prefix}custom_api_key`] = draft.apiKey.trim();
    }
  } else if (draft.provider === 'zhipu') {
    if (draft.apiKey.trim()) {
      body[`${prefix}zhipu_api_key`] = draft.apiKey.trim();
    }
  }

  return body as AiSettingsUpdateRequest;
}

function buildTestPayloadForScope(
  scope: AiScopeKey,
  draft: ScopeDraftState,
): AiSettingsTestRequest {
  const profile: Record<string, unknown> = {
    llm_provider: draft.provider,
  };

  if (draft.provider === 'anthropic') {
    profile.anthropic_model = draft.model.trim() || null;
    profile.anthropic_base_url = draft.baseUrl.trim() || null;
    if (draft.apiKey.trim()) profile.anthropic_api_key = draft.apiKey.trim();
  } else if (draft.provider === 'gemini') {
    profile.gemini_model = draft.model.trim() || null;
    if (draft.apiKey.trim()) profile.gemini_api_key = draft.apiKey.trim();
  } else if (draft.provider === 'custom') {
    profile.custom_model = draft.model.trim() || null;
    profile.custom_base_url = draft.baseUrl.trim() || null;
    profile.custom_api_format = draft.apiFormat || null;
    if (draft.apiKey.trim()) profile.custom_api_key = draft.apiKey.trim();
  } else if (draft.provider === 'zhipu') {
    if (draft.apiKey.trim()) profile.zhipu_api_key = draft.apiKey.trim();
  }

  return {
    scope,
    profile: profile as AiSettingsTestRequest['profile'],
  };
}

interface ScopeConfigCardProps {
  scope: AiScopeKey;
  title: string;
  description: string;
  settings: AiSettingsResponse | undefined;
  runtimeStatus: AiRuntimeStatus | undefined;
  providers: ReadonlyArray<AiProviderCatalogItem>;
  customApiFormats: ReadonlyArray<{ value: string; label: string }>;
  webSearchAvailable?: boolean;
  webSearchReason?: string | null;
}

function ScopeConfigCard({
  scope,
  title,
  description,
  settings,
  runtimeStatus,
  providers,
  customApiFormats,
  webSearchAvailable = false,
  webSearchReason = null,
}: ScopeConfigCardProps) {
  const updateMutation = useUpdateAiSettingsMutation();
  const testMutation = useTestAiProfileMutation();

  const [edited, setEdited] = React.useState<ScopeDraftState | null>(null);
  const revision = React.useRef(0);
  const saveLockRef = React.useRef(false);
  const testSeqRef = React.useRef(0);
  const testLockRef = React.useRef(false);
  // Pin the provider and its endpoint together while a key is being edited.
  const draft = edited ?? buildScopeDraft(settings, scope);
  const [showKey, setShowKey] = React.useState(false);
  const [saveFeedback, setSaveFeedback] = React.useState<ScopeFeedback | null>(
    null,
  );
  const [testFeedback, setTestFeedback] = React.useState<ScopeFeedback | null>(
    null,
  );

  const setDraft = (next: ScopeDraftState) => {
    revision.current += 1;
    testSeqRef.current += 1;
    testLockRef.current = false;
    setEdited(next);
    setSaveFeedback(null);
    setTestFeedback(null);
    if (!testMutation.isIdle) testMutation.reset();
  };

  const { persisted, effective } = getProviderSection(
    settings,
    scope,
    draft.provider,
  );
  const hasSavedKey = Boolean(persisted?.has_api_key || effective?.has_api_key);
  const maskedKeyHint =
    persisted?.api_key_preview || effective?.api_key_preview || null;
  const keyUnreadable = Boolean(persisted?.api_key_unreadable);

  const supportsModel =
    draft.provider === 'anthropic' ||
    draft.provider === 'gemini' ||
    draft.provider === 'custom';
  const supportsBaseUrl =
    draft.provider === 'anthropic' || draft.provider === 'custom';
  const supportsApiFormat = draft.provider === 'custom';
  const supportsApiKey = draft.provider !== 'mock';

  const statusMeta = getScopeStatusBadge(runtimeStatus);

  const handleProviderChange = (nextProvider: string) => {
    setShowKey(false);
    setDraft({
      ...buildScopeDraft(settings, scope, nextProvider),
      concurrency: draft.concurrency,
    });
  };

  const handleSave = (event: React.FormEvent) => {
    event.preventDefault();
    if (
      saveLockRef.current ||
      updateMutation.isPending ||
      testMutation.isPending
    ) {
      return;
    }
    setSaveFeedback(null);
    const trimmedConcurrency = draft.concurrency.trim();
    const parsedConcurrency = Number(trimmedConcurrency);
    if (
      !trimmedConcurrency ||
      !Number.isSafeInteger(parsedConcurrency) ||
      parsedConcurrency < 1 ||
      parsedConcurrency > 32
    ) {
      setSaveFeedback({
        tone: 'danger',
        message: 'Concurrency must be a whole number between 1 and 32.',
      });
      return;
    }
    const submittedRevision = revision.current;
    const payload = buildUpdatePayloadForScope(scope, draft);
    saveLockRef.current = true;
    updateMutation.mutate(payload, {
      onSuccess: (updated) => {
        const unchanged = submittedRevision === revision.current;
        setShowKey(false);
        setEdited((current) => {
          if (unchanged || !current) return null;
          if (current.provider !== draft.provider) return current;
          const saved = buildScopeDraft(updated, scope, draft.provider);
          for (const key of Object.keys(draft) as (keyof ScopeDraftState)[]) {
            if (current[key] !== draft[key]) saved[key] = current[key];
          }
          return saved;
        });
        setSaveFeedback({
          tone: 'success',
          message: unchanged
            ? `${title} settings saved.`
            : 'Earlier settings saved. Newer edits are still unsaved.',
        });
      },
      onSettled: () => {
        saveLockRef.current = false;
        updateMutation.reset();
      },
      onError: (err) => {
        if (submittedRevision !== revision.current) return;
        setSaveFeedback({
          tone: 'danger',
          message: extractSettingsError(err),
        });
      },
    });
  };

  const handleTestConnection = () => {
    if (
      testLockRef.current ||
      testMutation.isPending ||
      updateMutation.isPending
    ) {
      return;
    }
    setTestFeedback(null);
    const seq = ++testSeqRef.current;
    testLockRef.current = true;
    const payload = buildTestPayloadForScope(scope, draft);
    testMutation.mutate(payload, {
      onSettled: () => {
        if (testSeqRef.current === seq) {
          testLockRef.current = false;
        }
        testMutation.reset();
      },
      onSuccess: (result: AiSettingsTestResponse) => {
        if (testSeqRef.current !== seq) return;
        const latency =
          result.latency_ms != null ? `${result.latency_ms} ms` : 'OK';
        const webSearchSummary =
          scope === 'companies' && result.web_search_check
            ? result.web_search_check.ok
              ? ' • Web Search verified'
              : result.web_search_check.supported === false
                ? ' • Web Search unsupported'
                : ' • Web Search check failed'
            : '';
        setTestFeedback({
          tone: 'success',
          message: `Connection verified (${result.model || draft.provider}, ${latency})${webSearchSummary}`,
        });
      },
      onError: (err) => {
        if (testSeqRef.current !== seq) return;
        setTestFeedback({
          tone: 'danger',
          message: extractSettingsError(err),
        });
      },
    });
  };

  return (
    <form
      noValidate
      onSubmit={handleSave}
      aria-label={`${title} Configuration`}
      className="flex flex-col gap-4 rounded-xl border border-border-subtle bg-surface-1 p-5"
    >
      <div className="flex flex-wrap items-start justify-between gap-2 border-b border-border-subtle pb-3">
        <div>
          <h2 className="text-base font-semibold text-ink-primary">{title}</h2>
          <p className="mt-0.5 text-xs text-ink-secondary">{description}</p>
        </div>
        <Badge variant={statusMeta.variant}>{statusMeta.label}</Badge>
      </div>

      {keyUnreadable && (
        <div
          role="alert"
          className="flex items-center gap-2 rounded-md border border-status-warning/40 bg-status-warning/10 px-3 py-2 text-xs text-ink-primary"
        >
          <AlertCircle
            className="h-4 w-4 shrink-0 text-status-warning"
            aria-hidden="true"
          />
          <span>
            Stored API key cannot be decrypted with the active encryption key.
            Enter a new key and save.
          </span>
        </div>
      )}

      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
        <div className="flex flex-col gap-1">
          <label
            htmlFor={`${scope}-provider`}
            className="text-xs font-medium text-ink-secondary"
          >
            Provider
          </label>
          <NativeSelect
            id={`${scope}-provider`}
            value={draft.provider}
            onChange={(event) => handleProviderChange(event.target.value)}
          >
            {providers.map((item) => (
              <option key={item.key} value={item.key}>
                {item.label}
              </option>
            ))}
          </NativeSelect>
        </div>

        <div className="flex flex-col gap-1">
          <label
            htmlFor={`${scope}-concurrency`}
            className="text-xs font-medium text-ink-secondary"
          >
            Concurrency
          </label>
          <Input
            id={`${scope}-concurrency`}
            type="number"
            min={1}
            max={32}
            value={draft.concurrency}
            onChange={(event) =>
              setDraft({ ...draft, concurrency: event.target.value })
            }
          />
        </div>

        {supportsModel && (
          <div className="flex flex-col gap-1 sm:col-span-2">
            <label
              htmlFor={`${scope}-model`}
              className="text-xs font-medium text-ink-secondary"
            >
              Model
            </label>
            <Input
              id={`${scope}-model`}
              value={draft.model}
              placeholder="e.g. claude-3-5-sonnet-latest or gemini-2.5-flash"
              onChange={(event) =>
                setDraft({ ...draft, model: event.target.value })
              }
            />
          </div>
        )}

        {supportsBaseUrl && (
          <div className="flex flex-col gap-1 sm:col-span-2">
            <label
              htmlFor={`${scope}-base-url`}
              className="text-xs font-medium text-ink-secondary"
            >
              Base URL
            </label>
            <Input
              id={`${scope}-base-url`}
              type="url"
              value={draft.baseUrl}
              placeholder="https://api.anthropic.com"
              onChange={(event) =>
                setDraft({ ...draft, baseUrl: event.target.value })
              }
            />
          </div>
        )}

        {supportsApiFormat && (
          <div className="flex flex-col gap-1 sm:col-span-2">
            <label
              htmlFor={`${scope}-api-format`}
              className="text-xs font-medium text-ink-secondary"
            >
              API Format
            </label>
            <NativeSelect
              id={`${scope}-api-format`}
              value={draft.apiFormat}
              onChange={(event) =>
                setDraft({ ...draft, apiFormat: event.target.value })
              }
            >
              {customApiFormats.map((option) => (
                <option key={option.value} value={option.value}>
                  {option.label}
                </option>
              ))}
            </NativeSelect>
          </div>
        )}

        {supportsApiKey && (
          <div className="flex flex-col gap-1 sm:col-span-2">
            <div className="flex items-center justify-between gap-2">
              <label
                htmlFor={`${scope}-api-key`}
                className="text-xs font-medium text-ink-secondary"
              >
                API Key
              </label>
              {hasSavedKey && (
                <span className="font-mono text-[11px] text-ink-muted">
                  Saved: {maskedKeyHint || '••••••••'}
                </span>
              )}
            </div>
            <div className="relative flex items-center">
              <Input
                id={`${scope}-api-key`}
                type={showKey ? 'text' : 'password'}
                value={draft.apiKey}
                autoComplete="off"
                placeholder={
                  hasSavedKey
                    ? `Leave blank to keep ${maskedKeyHint || 'saved key'}`
                    : 'Enter API key'
                }
                className="pr-9"
                onChange={(event) =>
                  setDraft({ ...draft, apiKey: event.target.value })
                }
              />
              <button
                type="button"
                aria-label={showKey ? 'Hide API key' : 'Show API key'}
                onClick={() => setShowKey((prev) => !prev)}
                className="absolute right-2.5 text-ink-muted hover:text-ink-primary cursor-pointer"
              >
                {showKey ? (
                  <EyeOff className="h-4 w-4" aria-hidden="true" />
                ) : (
                  <Eye className="h-4 w-4" aria-hidden="true" />
                )}
              </button>
            </div>
          </div>
        )}

        {scope === 'companies' && (
          <div className="flex flex-col gap-1 sm:col-span-2">
            <div className="flex items-center justify-between gap-3 rounded-lg border border-border-subtle bg-surface-0 px-3 py-2.5">
              <div className="flex items-center gap-2">
                <Globe
                  className="h-4 w-4 text-ink-secondary"
                  aria-hidden="true"
                />
                <div className="flex flex-col">
                  <span className="text-xs font-medium text-ink-primary">
                    Web Search Grounding
                  </span>
                  <span className="text-[11px] text-ink-muted">
                    {webSearchAvailable
                      ? 'Verified ready for employer lookups.'
                      : webSearchReason ||
                        'Run Test Connection to verify provider web search support.'}
                  </span>
                </div>
              </div>
              <Badge
                variant={
                  webSearchAvailable
                    ? 'success'
                    : webSearchReason
                      ? 'warning'
                      : 'secondary'
                }
              >
                {webSearchAvailable
                  ? 'Verified'
                  : webSearchReason
                    ? 'Unavailable'
                    : 'Unverified'}
              </Badge>
            </div>
          </div>
        )}
      </div>

      {/* Action Buttons */}
      <div className="flex flex-wrap items-center gap-2.5 pt-1">
        <Button
          type="submit"
          variant="primary"
          disabled={updateMutation.isPending || testMutation.isPending}
        >
          {updateMutation.isPending ? (
            <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
          ) : (
            <Save className="h-4 w-4" aria-hidden="true" />
          )}
          Save
        </Button>

        <Button
          type="button"
          variant="secondary"
          disabled={testMutation.isPending || updateMutation.isPending}
          onClick={handleTestConnection}
        >
          {testMutation.isPending ? (
            <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
          ) : (
            <PlugZap className="h-4 w-4" aria-hidden="true" />
          )}
          Test Connection
        </Button>
      </div>

      {saveFeedback && (
        <div
          role={saveFeedback.tone === 'danger' ? 'alert' : 'status'}
          className={
            saveFeedback.tone === 'success'
              ? 'flex items-center gap-2 rounded-md border border-status-success/40 bg-status-success/10 px-3 py-2 text-xs text-status-success'
              : 'flex items-center gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 px-3 py-2 text-xs text-ink-primary'
          }
        >
          {saveFeedback.tone === 'success' ? (
            <CheckCircle2 className="h-4 w-4 shrink-0" aria-hidden="true" />
          ) : (
            <AlertCircle
              className="h-4 w-4 shrink-0 text-status-danger"
              aria-hidden="true"
            />
          )}
          <span>{saveFeedback.message}</span>
        </div>
      )}

      {testFeedback && (
        <div
          role={testFeedback.tone === 'danger' ? 'alert' : 'status'}
          className={
            testFeedback.tone === 'success'
              ? 'flex items-center gap-2 rounded-md border border-status-success/40 bg-status-success/10 px-3 py-2 text-xs text-status-success'
              : 'flex items-center gap-2 rounded-md border border-status-danger/40 bg-status-danger/10 px-3 py-2 text-xs text-ink-primary'
          }
        >
          {testFeedback.tone === 'success' ? (
            <CheckCircle2 className="h-4 w-4 shrink-0" aria-hidden="true" />
          ) : (
            <AlertCircle
              className="h-4 w-4 shrink-0 text-status-danger"
              aria-hidden="true"
            />
          )}
          <span>{testFeedback.message}</span>
        </div>
      )}
    </form>
  );
}

export function LlmProvidersSection() {
  const settingsQuery = useAiSettingsQuery();
  const capabilitiesQuery = useRuntimeCapabilitiesQuery();

  if (settingsQuery.isLoading) {
    return (
      <div className="flex items-center gap-2 rounded-xl border border-border-subtle bg-surface-1 p-6 text-sm text-ink-secondary">
        <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
        <span>Loading LLM provider settings...</span>
      </div>
    );
  }

  if (settingsQuery.isError) {
    return (
      <div
        role="alert"
        className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-status-danger/40 bg-status-danger/10 p-4 text-sm text-ink-primary"
      >
        <div className="flex items-center gap-2">
          <AlertCircle
            className="h-4 w-4 shrink-0 text-status-danger"
            aria-hidden="true"
          />
          <span>{extractSettingsError(settingsQuery.error)}</span>
        </div>
        <Button
          size="sm"
          variant="secondary"
          onClick={() => void settingsQuery.refetch()}
        >
          <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
          Retry
        </Button>
      </div>
    );
  }

  const settings = settingsQuery.data;
  const providers =
    settings?.provider_catalog?.providers &&
    settings.provider_catalog.providers.length > 0
      ? settings.provider_catalog.providers
      : DEFAULT_PROVIDERS;
  const customApiFormats =
    settings?.provider_catalog?.custom_api_format_options &&
    settings.provider_catalog.custom_api_format_options.length > 0
      ? settings.provider_catalog.custom_api_format_options
      : DEFAULT_CUSTOM_API_FORMATS;

  const companyWebSearch =
    capabilitiesQuery.data?.ai?.companies?.web_search ??
    settings?.company_runtime_status?.web_search;

  return (
    <div className="grid grid-cols-1 gap-5 xl:grid-cols-2">
      <ScopeConfigCard
        scope="jobs"
        title="Jobs AI Profile"
        description="Structured skill extraction, salary normalization, and job summaries."
        settings={settings}
        runtimeStatus={settings?.runtime_status}
        providers={providers}
        customApiFormats={customApiFormats}
      />

      <ScopeConfigCard
        scope="companies"
        title="Companies AI Profile"
        description="Canonical employer classification, bilingual industry tagging, and profiles."
        settings={settings}
        runtimeStatus={settings?.company_runtime_status}
        providers={providers}
        customApiFormats={customApiFormats}
        webSearchAvailable={Boolean(companyWebSearch?.available)}
        webSearchReason={companyWebSearch?.reason ?? null}
      />
    </div>
  );
}
