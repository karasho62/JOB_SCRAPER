import { formatApiErrorDetail } from '@/api/errors';
import type { components, OpenApiResponse } from '@/api/openapiClient';

export type SettingsSection = 'llm' | 'proxy' | 'search' | 'leads';
export type AiScopeKey = 'jobs' | 'companies';

export type AiSettingsUpdateRequest =
  components['schemas']['AISettingsUpdateRequest'];
export type AiSettingsTestRequest =
  components['schemas']['AISettingsTestRequest'];

export type AiSettingsResponse = OpenApiResponse<'/api/settings/ai', 'get'>;
export type PersistedAiConfig = AiSettingsResponse['persisted_config'];
export type EffectiveAiConfig = AiSettingsResponse['effective_config'];
export type AiRuntimeStatus =
  | components['schemas']['RuntimeProfileStatusResponse']
  | components['schemas']['AiProfileRuntimeStatusSchema'];
export type AiProviderCatalogField = components['schemas']['ProviderFieldSpec'];
export type AiProviderCatalogItem =
  components['schemas']['ProviderCatalogEntry'];
export type AiProviderCatalog = AiSettingsResponse['provider_catalog'];
export type AiSettingsTestResponse = OpenApiResponse<
  '/api/settings/ai/test',
  'post'
>;

export type ProxyPolicyResponse =
  | OpenApiResponse<'/api/settings/proxy-policy', 'get'>
  | components['schemas']['ProxyPolicyCapabilitySchema'];
export type ProxyPolicySourceEntry = ProxyPolicyResponse['sources'][string];

export type RuntimeCapabilitiesResponse = OpenApiResponse<
  '/api/capabilities',
  'get'
>;

export interface ProviderSecretConfig {
  model?: string | null;
  base_url?: string | null;
  api_format?: string | null;
  has_api_key?: boolean | null;
  api_key_preview?: string | null;
  api_key_unreadable?: boolean | null;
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
