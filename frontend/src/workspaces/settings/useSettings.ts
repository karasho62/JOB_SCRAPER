import { resourceKeys } from '@/api/workspaceQueries';
export { useProxyPolicyQuery } from '@/api/workspaceQueries';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { apiFetchTyped } from '@/api/openapiClient';
import {
  CAPABILITIES_QUERY_KEY,
  useRuntimeCapabilitiesQuery as useSharedRuntimeCapabilitiesQuery,
} from '@/lib/sourceCatalog';
import type {
  AiSettingsResponse,
  AiSettingsTestRequest,
  AiSettingsTestResponse,
  AiSettingsUpdateRequest,
  RuntimeCapabilitiesResponse,
} from './types';

export const settingsKeys = {
  all: ['settings'] as const,
  ai: () => ['settings', 'ai'] as const,
  proxyPolicy: resourceKeys.proxyPolicy,
  capabilities: () => CAPABILITIES_QUERY_KEY,
};

export function useAiSettingsQuery() {
  return useQuery<AiSettingsResponse>({
    queryKey: settingsKeys.ai(),
    queryFn: ({ signal }) => apiFetchTyped('/api/settings/ai', { signal }),
    retry: false,
  });
}

export function useUpdateAiSettingsMutation() {
  const queryClient = useQueryClient();
  return useMutation<AiSettingsResponse, unknown, AiSettingsUpdateRequest>({
    // Jobs, Companies, and Lead policy update different fields of one snapshot.
    scope: { id: 'ai-settings' },
    gcTime: 0,
    mutationFn: (payload) =>
      apiFetchTyped('/api/settings/ai', {
        method: 'put',
        timeoutMs: 300_000,
        body: payload,
      }),
    onSuccess: async (updated) => {
      await queryClient.cancelQueries({ queryKey: settingsKeys.ai() });
      queryClient.setQueryData(settingsKeys.ai(), updated);
      void queryClient.invalidateQueries({
        queryKey: settingsKeys.capabilities(),
      });
      void queryClient.invalidateQueries({
        queryKey: ['ai-leads', 'leads'],
      });
    },
  });
}

export function useTestAiProfileMutation() {
  const queryClient = useQueryClient();
  return useMutation<AiSettingsTestResponse, unknown, AiSettingsTestRequest>({
    gcTime: 0,
    mutationFn: (payload) =>
      apiFetchTyped('/api/settings/ai/test', {
        method: 'post',
        timeoutMs: 300_000,
        body: payload,
      }),
    onSettled: () => {
      void queryClient.invalidateQueries({ queryKey: settingsKeys.ai() });
      void queryClient.invalidateQueries({
        queryKey: settingsKeys.capabilities(),
      });
    },
  });
}

export function useRuntimeCapabilitiesQuery() {
  return useSharedRuntimeCapabilitiesQuery<RuntimeCapabilitiesResponse>();
}
