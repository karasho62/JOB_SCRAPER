import { createMonitoringId, logError } from '../monitoring';
import { formatApiErrorDetail } from './errors';

const TRANSIENT_STATUS_CODES = new Set([500, 502, 503, 504]);
const TRANSIENT_RETRY_DELAYS_MS = [250, 500, 1000] as const;

export const DEFAULT_API_TIMEOUT_MS = 15000;
export const HEAVY_API_TIMEOUT_MS = 45000;
export const CSV_EXPORT_TIMEOUT_MS = 60000;

export interface ApiRequestErrorOptions {
  status?: number | null;
  code?: string | null;
  details?: unknown;
  detail?: unknown;
  requestId?: string | null;
}

export interface ApiFetchOptions extends RequestInit {
  timeoutMs?: number | null;
  requestId?: string;
  retryTransient?: boolean;
}

export class ApiRequestError extends Error {
  status: number | null;
  code: string | null;
  details: unknown;
  detail: unknown;
  requestId: string | null;

  constructor(
    message: string,
    {
      status = null,
      code = null,
      details = null,
      detail = details,
      requestId = null,
    }: ApiRequestErrorOptions = {},
  ) {
    super(message);
    this.name = 'ApiRequestError';
    this.status = status;
    this.code = code;
    this.details = details;
    // Keep the original singular field for existing callers.
    this.detail = detail;
    this.requestId = requestId;
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function readNonEmptyString(
  record: Record<string, unknown> | null,
  key: string,
): string | null {
  if (!record) return null;
  const value = record[key];
  return typeof value === 'string' && value.trim() ? value.trim() : null;
}

function readErrorProperty(error: unknown, key: 'name' | 'message'): string | null {
  if (error instanceof Error) {
    return error[key] || null;
  }
  if (isRecord(error)) {
    const value = error[key];
    return typeof value === 'string' ? value : null;
  }
  return null;
}

function mergeAbortSignals(
  callerSignal?: AbortSignal | null,
  timeoutSignal?: AbortSignal | null,
): { signal: AbortSignal | undefined; cleanup: () => void } {
  if (!callerSignal) {
    return { signal: timeoutSignal ?? undefined, cleanup: () => {} };
  }
  if (!timeoutSignal) {
    return { signal: callerSignal, cleanup: () => {} };
  }

  if (typeof AbortSignal !== 'undefined' && typeof AbortSignal.any === 'function') {
    return {
      signal: AbortSignal.any([callerSignal, timeoutSignal]),
      cleanup: () => {},
    };
  }

  const controller = new AbortController();
  const abort = () => {
    if (!controller.signal.aborted) {
      const reason = callerSignal.aborted
        ? callerSignal.reason
        : timeoutSignal.reason;
      controller.abort(reason);
    }
  };

  callerSignal.addEventListener('abort', abort, { once: true });
  timeoutSignal.addEventListener('abort', abort, { once: true });

  if (callerSignal.aborted || timeoutSignal.aborted) {
    abort();
  }

  return {
    signal: controller.signal,
    cleanup: () => {
      callerSignal.removeEventListener('abort', abort);
      timeoutSignal.removeEventListener('abort', abort);
    },
  };
}

function waitForRetry(delayMs: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    let timeout: ReturnType<typeof setTimeout> | undefined;
    const abort = () => {
      if (timeout !== undefined) {
        clearTimeout(timeout);
      }
      signal?.removeEventListener('abort', abort);
      reject(
        signal?.reason !== undefined
          ? signal.reason
          : new DOMException('The operation was aborted.', 'AbortError'),
      );
    };
    timeout = setTimeout(() => {
      signal?.removeEventListener('abort', abort);
      resolve();
    }, delayMs);
    if (signal?.aborted) {
      abort();
      return;
    }
    signal?.addEventListener('abort', abort, { once: true });
  });
}

function isCallerCancellationError(
  error: unknown,
  callerSignal?: AbortSignal | null,
  timeoutController?: AbortController | null,
): boolean {
  if (!callerSignal?.aborted) return false;
  if (!timeoutController?.signal.aborted) return true;
  return error === callerSignal.reason || readErrorProperty(error, 'name') === 'AbortError';
}

interface InternalFetchResult {
  payload: unknown;
  requestId: string;
  headers: Headers;
}

async function apiFetchInternal(
  url: string,
  options: ApiFetchOptions,
  expectBlob: boolean,
): Promise<InternalFetchResult> {
  const {
    timeoutMs = DEFAULT_API_TIMEOUT_MS,
    requestId = createMonitoringId('req'),
    retryTransient = false,
    ...fetchOptions
  } = options;
  const startedAt = Date.now();
  const headers = new Headers(fetchOptions.headers || {});
  const effectiveRequestId = headers.get('X-Request-ID') || requestId;
  const method = (fetchOptions.method || 'GET').toUpperCase();
  const retryableMethod = method === 'GET' || (method === 'POST' && retryTransient);
  let failureLogged = false;

  headers.set('X-Request-ID', effectiveRequestId);

  let controller: AbortController | null = null;
  let timeout: ReturnType<typeof setTimeout> | null = null;
  if (typeof timeoutMs === 'number' && Number.isFinite(timeoutMs) && timeoutMs > 0) {
    const timeoutController = new AbortController();
    controller = timeoutController;
    timeout = setTimeout(() => timeoutController.abort(), timeoutMs);
  }
  const { signal, cleanup } = mergeAbortSignals(
    fetchOptions.signal,
    controller?.signal,
  );

  try {
    let retryCount = 0;
    while (retryCount <= TRANSIENT_RETRY_DELAYS_MS.length) {
      try {
        const response = await fetch(url, {
          ...fetchOptions,
          headers,
          signal,
        });
        const data: unknown =
          response.ok && expectBlob
            ? await response.blob()
            : await response.json().catch((error: unknown) => {
                // A cancelled body read is still a cancelled request. Swallowing it
                // would turn a timeout into a successful null payload.
                if (signal?.aborted) {
                  throw readErrorProperty(error, 'name') === 'AbortError' ||
                    signal.reason === undefined
                    ? error
                    : signal.reason;
                }
                if (readErrorProperty(error, 'name') === 'AbortError') {
                  throw error;
                }
                return null;
              });
        if (signal?.aborted) {
          throw signal.reason !== undefined
            ? signal.reason
            : new DOMException('Request aborted', 'AbortError');
        }

        if (!response.ok) {
          const dataObj = isRecord(data) ? data : null;
          const envelope =
            dataObj && isRecord(dataObj.detail) ? dataObj.detail : dataObj;
          const rawDetail = dataObj?.detail ?? dataObj?.details ?? data ?? null;
          const message =
            readNonEmptyString(envelope, 'message') ||
            readNonEmptyString(envelope, 'error_message') ||
            formatApiErrorDetail(rawDetail, null) ||
            `Request failed with status ${response.status}`;
          const responseRequestId =
            response.headers?.get?.('X-Request-ID') ||
            readNonEmptyString(envelope, 'requestId') ||
            readNonEmptyString(envelope, 'request_id') ||
            effectiveRequestId;
          const details =
            envelope?.details ?? envelope?.context ?? dataObj?.details ?? rawDetail;

          if (
            retryTransient &&
            retryableMethod &&
            TRANSIENT_STATUS_CODES.has(response.status) &&
            retryCount < TRANSIENT_RETRY_DELAYS_MS.length
          ) {
            await waitForRetry(TRANSIENT_RETRY_DELAYS_MS[retryCount], signal);
            retryCount += 1;
            continue;
          }

          failureLogged = true;
          logError('api.request_failed', {
            requestId: responseRequestId,
            method,
            status: response.status,
            url,
            durationMs: Date.now() - startedAt,
            detail: message,
          });
          throw new ApiRequestError(message, {
            status: response.status,
            code: readNonEmptyString(envelope, 'code') || null,
            details,
            detail: rawDetail,
            requestId: responseRequestId,
          });
        }

        return {
          payload: data,
          requestId: response.headers?.get?.('X-Request-ID') || effectiveRequestId,
          headers: new Headers(response.headers || {}),
        };
      } catch (error: unknown) {
        const callerCancelled = isCallerCancellationError(
          error,
          fetchOptions.signal,
          controller,
        );
        const canRetryNetworkError =
          retryTransient &&
          retryableMethod &&
          !callerCancelled &&
          !(error instanceof ApiRequestError) &&
          retryCount < TRANSIENT_RETRY_DELAYS_MS.length;
        if (!canRetryNetworkError) throw error;

        await waitForRetry(TRANSIENT_RETRY_DELAYS_MS[retryCount], signal);
        retryCount += 1;
      }
    }

    throw new ApiRequestError('Request failed', { requestId: effectiveRequestId });
  } catch (error: unknown) {
    const callerCancelled = isCallerCancellationError(
      error,
      fetchOptions.signal,
      controller,
    );
    const errorName = readErrorProperty(error, 'name');
    const requestTimedOut =
      !callerCancelled &&
      Boolean(controller?.signal.aborted) &&
      !fetchOptions.signal?.aborted &&
      (errorName === 'AbortError' || error === controller?.signal.reason);
    const normalizedError: unknown = requestTimedOut
      ? new ApiRequestError(`Request timed out after ${timeoutMs} ms`, {
          code: 'REQUEST_TIMEOUT',
          requestId: effectiveRequestId,
        })
      : error;
    const normalizedName = readErrorProperty(normalizedError, 'name');
    const normalizedMessage = readErrorProperty(normalizedError, 'message');
    const propagatedError =
      callerCancelled || normalizedName === 'AbortError'
        ? normalizedError
        : normalizedError instanceof ApiRequestError
          ? normalizedError.requestId
            ? normalizedError
            : Object.assign(normalizedError, { requestId: effectiveRequestId })
          : new ApiRequestError(normalizedMessage || 'Request failed', {
              requestId: effectiveRequestId,
            });
    if (!failureLogged && !callerCancelled) {
      logError('api.request_failed', {
        requestId: effectiveRequestId,
        method,
        url,
        durationMs: Date.now() - startedAt,
        detail:
          readErrorProperty(propagatedError, 'message') ||
          String(propagatedError),
      });
    }

    throw propagatedError;
  } finally {
    if (timeout !== null) {
      clearTimeout(timeout);
    }
    cleanup();
  }
}

export async function apiFetchJson<T = unknown>(
  url: string,
  options: ApiFetchOptions = {},
): Promise<T> {
  const { payload } = await apiFetchInternal(url, options, false);
  return payload as T;
}

// Preserve successful-read correlation through the same complete-body lifecycle.
export async function apiFetchJsonResponse<T = unknown>(
  url: string,
  options: ApiFetchOptions = {},
): Promise<{ data: T; requestId: string }> {
  const { payload, requestId } = await apiFetchInternal(url, options, false);
  return { data: payload as T, requestId };
}

export async function apiFetchBlob(
  url: string,
  options: ApiFetchOptions = {},
): Promise<Blob> {
  const { payload } = await apiFetchInternal(url, options, true);
  return payload as Blob;
}

// Uses the same complete-body deadline/cancellation/error lifecycle as Blob.
export async function apiFetchBlobResponse(
  url: string,
  options: ApiFetchOptions = {},
): Promise<{ blob: Blob; headers: Headers }> {
  const { payload, headers } = await apiFetchInternal(url, options, true);
  return { blob: payload as Blob, headers };
}
