export const DEFAULT_API_TIMEOUT_MS: number;
export const HEAVY_API_TIMEOUT_MS: number;
export const CSV_EXPORT_TIMEOUT_MS: number;

export interface ApiRequestErrorOptions {
  status?: number | null;
  code?: string | null;
  details?: unknown;
  detail?: unknown;
  requestId?: string | null;
}

export class ApiRequestError extends Error {
  status: number | null;
  code: string | null;
  details: unknown;
  detail: unknown;
  requestId: string | null;
  constructor(message: string, options?: ApiRequestErrorOptions);
}

export interface ApiFetchOptions extends RequestInit {
  timeoutMs?: number | null;
  requestId?: string;
  retryTransient?: boolean;
}

export function apiFetchJson<T = unknown>(
  url: string,
  options?: ApiFetchOptions,
): Promise<T>;

export function apiFetchJsonResponse<T = unknown>(
  url: string,
  options?: ApiFetchOptions,
): Promise<{ data: T; requestId: string }>;

export function apiFetchBlob(
  url: string,
  options?: ApiFetchOptions,
): Promise<Blob>;

export function apiFetchBlobResponse(
  url: string,
  options?: ApiFetchOptions,
): Promise<{ blob: Blob; headers: Headers }>;
