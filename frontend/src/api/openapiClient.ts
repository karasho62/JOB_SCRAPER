import createFetchClient from 'openapi-fetch';
import createClient from 'openapi-react-query';
import { QueryClient } from '@tanstack/react-query';
import type { components, paths } from './generated/schema';
import { API_BASE_URL, API_PREFIX, apiPath } from './base';
import {
  apiFetchJson,
  apiFetchJsonResponse,
  type ApiFetchOptions,
} from './client';

export type { components, paths };

export type OpenApiPath = keyof paths;
export type OpenApiMethod = 'get' | 'post' | 'put' | 'patch' | 'delete';

type OperationFor<P extends OpenApiPath, M extends OpenApiMethod> =
  paths[P][M] extends Record<string, unknown> ? paths[P][M] : never;

type SuccessResponseCode<Op> = Op extends { responses: infer R }
  ? Extract<keyof R, 200 | 201 | 202>
  : never;

export type OpenApiResponse<
  P extends OpenApiPath,
  M extends OpenApiMethod = 'get',
> = OperationFor<P, M> extends { responses: infer R }
  ? SuccessResponseCode<OperationFor<P, M>> extends keyof R
    ? R[SuccessResponseCode<OperationFor<P, M>>] extends {
        content: { 'application/json': infer Body };
      }
      ? Body
      : unknown
    : unknown
  : unknown;

export type OpenApiRequestBody<
  P extends OpenApiPath,
  M extends OpenApiMethod,
> = OperationFor<P, M> extends {
  requestBody: { content: { 'application/json': infer Body } };
}
  ? Body
  : OperationFor<P, M> extends {
        requestBody?: { content: { 'application/json': infer Body } };
      }
    ? Body
    : never;

type PathParamsFor<
  P extends OpenApiPath,
  M extends OpenApiMethod,
> = OperationFor<P, M> extends { parameters: { path: infer Params } }
  ? Params
  : undefined;

type QueryParamsFor<
  P extends OpenApiPath,
  M extends OpenApiMethod,
> = OperationFor<P, M> extends { parameters: { query?: infer Query } }
  ? Query
  : Record<string, string | number | boolean | null | undefined>;

export type ApiTypedOptions<
  P extends OpenApiPath,
  M extends OpenApiMethod,
> = Omit<ApiFetchOptions, 'body' | 'method'> & {
  method?: M;
  query?: QueryParamsFor<P, M>;
} & (PathParamsFor<P, M> extends undefined
    ? { pathParams?: undefined }
    : { pathParams: PathParamsFor<P, M> }) &
  (OpenApiRequestBody<P, M> extends never
    ? { body?: undefined }
    : undefined extends OpenApiRequestBody<P, M>
      ? { body?: OpenApiRequestBody<P, M> }
      : null extends OpenApiRequestBody<P, M>
        ? { body?: OpenApiRequestBody<P, M> }
        : { body: OpenApiRequestBody<P, M> });

function resolveOpenApiUrl(
  pathTemplate: string,
  pathParams?: Record<string, unknown>,
  query?: Record<string, unknown>,
): string {
  const interpolated = pathParams
    ? pathTemplate.replace(/\{([^}]+)\}/g, (_match, key: string) =>
        encodeURIComponent(String(pathParams[key] ?? '')),
      )
    : pathTemplate;
  const relative = interpolated.startsWith(API_PREFIX)
    ? interpolated.slice(API_PREFIX.length)
    : interpolated;
  const basePath = apiPath(relative);
  if (!query) return basePath;
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(query)) {
    if (Array.isArray(value)) {
      for (const item of value) {
        if (item !== undefined && item !== null) {
          search.append(key, String(item));
        }
      }
    } else if (value !== undefined && value !== null) {
      search.set(key, String(value));
    }
  }
  const serialized = search.toString();
  return serialized ? `${basePath}?${serialized}` : basePath;
}

function prepareTypedRequest<P extends OpenApiPath, M extends OpenApiMethod>(
  path: P,
  options?: ApiTypedOptions<P, M>,
): { url: string; init: ApiFetchOptions } {
  const {
    method,
    pathParams,
    query,
    body,
    headers: rawHeaders,
    ...fetchOptions
  } = (options ?? {}) as ApiTypedOptions<P, M> & {
    pathParams?: Record<string, unknown>;
    query?: Record<string, unknown>;
    body?: unknown;
  };
  const resolvedUrl = resolveOpenApiUrl(String(path), pathParams, query);
  const headers = new Headers(rawHeaders || {});
  if (body !== undefined && !headers.has('Content-Type')) {
    headers.set('Content-Type', 'application/json');
  }
  return {
    url: resolvedUrl,
    init: {
      ...fetchOptions,
      method: ((method as string | undefined) ?? 'get').toUpperCase(),
      headers,
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
    },
  };
}

/**
 * Typed wrapper around `apiFetchJson` bound to generated `paths` schemas.
 * Preserves `X-Request-ID`, `DEFAULT_API_TIMEOUT_MS`, transient retries,
 * and `ApiRequestError` normalization while eliminating handwritten `as` casts.
 */
export function apiFetchTyped<
  P extends OpenApiPath,
  M extends OpenApiMethod = 'get',
>(
  path: P,
  options?: ApiTypedOptions<P, M>,
): Promise<OpenApiResponse<P, M>> {
  const { url, init } = prepareTypedRequest(path, options);
  return apiFetchJson<OpenApiResponse<P, M>>(url, init);
}

/**
 * Typed wrapper around `apiFetchJsonResponse` preserving `X-Request-ID` alongside
 * OpenAPI-typed response data.
 */
export function apiFetchTypedResponse<
  P extends OpenApiPath,
  M extends OpenApiMethod = 'get',
>(
  path: P,
  options?: ApiTypedOptions<P, M>,
): Promise<{ data: OpenApiResponse<P, M>; requestId: string }> {
  const { url, init } = prepareTypedRequest(path, options);
  return apiFetchJsonResponse<OpenApiResponse<P, M>>(url, init);
}

export const openApiFetchClient = createFetchClient<paths>({
  baseUrl: API_BASE_URL || '',
});

export const $api = createClient(openApiFetchClient);

export function createAppQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        staleTime: 15_000,
        gcTime: 5 * 60_000,
        retry: 1,
        refetchOnWindowFocus: false,
      },
    },
  });
}

export const appQueryClient = createAppQueryClient();
