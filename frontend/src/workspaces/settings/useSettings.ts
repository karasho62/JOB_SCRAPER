import { resourceKeys } from '@/api/workspaceQueries';
export { useProxyPolicyQuery } from '@/api/workspaceQueries';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { apiPath } from '@/api/base';
import { apiFetchJson } from '@/api/client';
import {
  CAPABILITIES_QUERY_KEY,
  useRuntimeCapabilitiesQuery as useSharedRuntimeCapabilitiesQuery,
  type RuntimeCapabilitiesPayload,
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
    queryFn: async ({ signal }) => {
      return (await apiFetchJson(apiPath('/settings/ai'), {
        signal,
      })) as AiSettingsResponse;
    },
    retry: false,
  });
}

export function useUpdateAiSettingsMutation() {
  const queryClient = useQueryClient();
  return useMutation<AiSettingsResponse, unknown, AiSettingsUpdateRequest>({
    // Jobs, Companies, and Lead policy update different fields of one snapshot.
    scope: { id: 'ai-settings' },
    gcTime: 0,
    mutationFn: async (payload) => {
      return (await apiFetchJson(apiPath('/settings/ai'), {
        method: 'PUT',
        timeoutMs: 300_000,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      })) as AiSettingsResponse;
    },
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
    mutationFn: async (payload) => {
      return (await apiFetchJson(apiPath('/settings/ai/test'), {
        method: 'POST',
        timeoutMs: 300_000,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      })) as AiSettingsTestResponse;
    },
    onSettled: () => {
      void queryClient.invalidateQueries({ queryKey: settingsKeys.ai() });
      void queryClient.invalidateQueries({
        queryKey: settingsKeys.capabilities(),
      });
    },
  });
}

const selectRuntimeCapabilities = (
  payload: RuntimeCapabilitiesPayload,
): RuntimeCapabilitiesResponse => payload as RuntimeCapabilitiesResponse;

export function useRuntimeCapabilitiesQuery() {
  return useSharedRuntimeCapabilitiesQuery({
    select: selectRuntimeCapabilities,
  });
}
