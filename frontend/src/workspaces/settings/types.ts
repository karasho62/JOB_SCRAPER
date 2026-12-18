import { formatApiErrorDetail } from '@/api/errors';
import type { components } from '@/api/generated/schema';

export type SettingsSection = 'llm' | 'proxy' | 'search' | 'leads';
export type AiScopeKey = 'jobs' | 'companies';

export type AiSettingsUpdateRequest =
  components['schemas']['AISettingsUpdateRequest'];
export type AiSettingsTestRequest =
  components['schemas']['AISettingsTestRequest'];

export interface ProviderSecretConfig {
  model?: string | null;
  base_url?: string | null;
  api_format?: string | null;
  has_api_key?: boolean;
  api_key_preview?: string | null;
  api_key_unreadable?: boolean;
}

export interface PersistedAiConfig {
  llm_provider?: string | null;
  company_llm_provider?: string | null;
  ai_enrichment_run_concurrency?: number | null;
  company_ai_enrichment_run_concurrency?: number | null;
  auto_promote_high_confidence_leads?: boolean;
  anthropic?: ProviderSecretConfig;
  gemini?: ProviderSecretConfig;
  custom?: ProviderSecretConfig;
  zhipu?: ProviderSecretConfig;
  company_anthropic?: ProviderSecretConfig;
  company_gemini?: ProviderSecretConfig;
  company_custom?: ProviderSecretConfig;
  company_zhipu?: ProviderSecretConfig;
}

export interface EffectiveAiConfig {
  llm_provider?: string | null;
  company_llm_provider?: string | null;
  ai_enrichment_run_concurrency?: number | null;
  company_ai_enrichment_run_concurrency?: number | null;
  auto_promote_high_confidence_leads?: boolean;
  anthropic?: ProviderSecretConfig;
  gemini?: ProviderSecretConfig;
  custom?: ProviderSecretConfig;
  zhipu?: ProviderSecretConfig;
  company_anthropic?: ProviderSecretConfig;
  company_gemini?: ProviderSecretConfig;
  company_custom?: ProviderSecretConfig;
  company_zhipu?: ProviderSecretConfig;
}

export interface AiRuntimeStatus {
  available?: boolean;
  is_ready?: boolean;
  is_degraded?: boolean;
  requires_test?: boolean;
  provider?: string | null;
  configured_provider?: string | null;
  model?: string | null;
  degradation_reason?: string | null;
  reason?: string | null;
  last_test_status?: string | null;
  last_tested_at?: string | null;
  last_test_error?: string | null;
  last_test_latency_ms?: number | null;
  web_search?: {
    available?: boolean;
    reason?: string | null;
    last_test_status?: string | null;
    last_test_latency_ms?: number | null;
    last_test_error?: string | null;
  };
}

export interface AiProviderCatalogField {
  key: string;
  label: string;
  request_key: string;
}

export interface AiProviderCatalogItem {
  key: string;
  label: string;
  description?: string;
  fields?: AiProviderCatalogField[];
  secret_request_key?: string | null;
}

export interface AiProviderCatalog {
  providers?: AiProviderCatalogItem[];
  custom_api_format_options?: Array<{ value: string; label: string }>;
}

export interface AiSettingsResponse {
  persisted_config?: PersistedAiConfig;
  effective_config?: EffectiveAiConfig;
  runtime_status?: AiRuntimeStatus;
  company_runtime_status?: AiRuntimeStatus;
  provider_catalog?: AiProviderCatalog;
}

export interface AiSettingsTestResponse {
  ok: boolean;
  scope: string;
  configured_provider?: string | null;
  active_provider?: string | null;
  model?: string | null;
  latency_ms?: number | null;
  response_preview?: string | null;
  model_check?: {
    ok?: boolean;
    latency_ms?: number | null;
    response_preview?: string | null;
  };
  web_search_check?: {
    attempted?: boolean;
    supported?: boolean;
    ok?: boolean;
    latency_ms?: number | null;
    error_message?: string | null;
  };
}

export interface ProxyPolicySourceEntry {
  source_site?: string;
  mode: string;
  allowed_modes?: string[];
  configured?: boolean;
  rotating_pool_forbidden?: boolean;
  endpoint?: string | null;
  active_lease_count?: number;
  quarantined_lease_count?: number;
  quarantined_total?: number;
}

export interface ProxyPolicyResponse {
  residential_gateway_configured: boolean;
  sticky_ttl_minutes?: number | null;
  quarantine_minutes_challenge?: number | null;
  quarantine_minutes_network?: number | null;
  sources: Record<string, ProxyPolicySourceEntry>;
}

export interface SearchCapabilityItem {
  available?: boolean;
  configured?: boolean;
  reason?: string | null;
}

export interface WorkPoolCapability {
  name?: string;
  available?: boolean;
  status?: string;
}

export interface RuntimeCapabilitiesResponse {
  search?: {
    lexical?: SearchCapabilityItem;
    semantic?: SearchCapabilityItem;
    hybrid?: SearchCapabilityItem;
    export?: {
      lexical?: SearchCapabilityItem;
      semantic?: SearchCapabilityItem;
      hybrid?: SearchCapabilityItem;
    };
  };
  ai?: {
    jobs?: AiRuntimeStatus;
    companies?: AiRuntimeStatus;
  };
  orchestration?: {
    enabled?: boolean;
    available?: boolean;
    running?: boolean;
    status?: string;
    api_url?: string | null;
    ui_url?: string | null;
    reason?: string | null;
  };
  scheduler?: {
    engine?: string;
    enabled?: boolean;
    available?: boolean;
    running?: boolean;
    status?: string;
    api_url?: string | null;
    ui_url?: string | null;
    reason?: string | null;
  };
  crawl_workers?: {
    default?: WorkPoolCapability;
    crawler?: WorkPoolCapability;
    headed?: {
      available?: boolean;
      status?: string;
      work_pool?: string;
      reason?: string | null;
    };
  };
  proxy_policy?: ProxyPolicyResponse;
}

export const DEFAULT_PROVIDERS: ReadonlyArray<AiProviderCatalogItem> = [
  {
    key: 'anthropic',
    label: 'Anthropic',
    description: 'Claude-compatible runtime',
    fields: [
      { key: 'model', label: 'Model', request_key: 'anthropic_model' },
      { key: 'base_url', label: 'Base URL', request_key: 'anthropic_base_url' },
    ],
    secret_request_key: 'anthropic_api_key',
  },
  {
    key: 'gemini',
    label: 'Gemini',
    description: 'Fast general-purpose model',
    fields: [{ key: 'model', label: 'Model', request_key: 'gemini_model' }],
    secret_request_key: 'gemini_api_key',
  },
  {
    key: 'custom',
    label: 'Custom',
    description: 'Custom OpenAI or Anthropic endpoint',
    fields: [
      { key: 'model', label: 'Model', request_key: 'custom_model' },
      { key: 'base_url', label: 'Base URL', request_key: 'custom_base_url' },
      {
        key: 'api_format',
        label: 'API Format',
        request_key: 'custom_api_format',
      },
    ],
    secret_request_key: 'custom_api_key',
  },
  {
    key: 'zhipu',
    label: 'Zhipu',
    description: 'Credential-only setup',
    fields: [],
    secret_request_key: 'zhipu_api_key',
  },
  {
    key: 'mock',
    label: 'Mock',
    description: 'Built-in fallback for testing',
    fields: [],
    secret_request_key: null,
  },
];

export const DEFAULT_CUSTOM_API_FORMATS: ReadonlyArray<{
  value: string;
  label: string;
}> = [
  { value: 'anthropic', label: 'Anthropic' },
  {
    value: 'openai_chat_completions',
    label: 'OpenAI Chat Completions (+ Responses Web Search)',
  },
  { value: 'openai_responses', label: 'OpenAI Responses' },
];

export function extractSettingsError(error: unknown): string {
  if (error && typeof error === 'object') {
    const rec = error as {
      message?: unknown;
      detail?: { error_message?: unknown; message?: unknown } | unknown;
    };
    const detailText = formatApiErrorDetail(rec.detail);
    if (detailText) {
      return detailText;
    }
    if (typeof rec.message === 'string' && rec.message.trim()) {
      return rec.message.trim();
    }
  }
  return 'Request failed. Please try again.';
}
