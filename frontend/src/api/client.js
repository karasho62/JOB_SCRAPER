import { createMonitoringId, logError } from '../monitoring';
import { formatApiErrorDetail } from './errors';

const TRANSIENT_STATUS_CODES = new Set([500, 502, 503, 504]);
const TRANSIENT_RETRY_DELAYS_MS = [250, 500, 1000];

export const DEFAULT_API_TIMEOUT_MS = 15000;
export const HEAVY_API_TIMEOUT_MS = 45000;
export const CSV_EXPORT_TIMEOUT_MS = 60000;

export class ApiRequestError extends Error {
  /**
   * @param {string} message
   * @param {{
   *   status?: number | null,
   *   code?: string | null,
   *   details?: unknown,
   *   detail?: unknown,
   *   requestId?: string | null,
   * }} [options]
   */
  constructor(
    message,
    {
      status = null,
      code = null,
      details = null,
      detail = details,
      requestId = null,
    } = {},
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

function mergeAbortSignals(callerSignal, timeoutSignal) {
  if (!callerSignal) {
    return { signal: timeoutSignal, cleanup: () => {} };
  }
  if (!timeoutSignal) {
    return { signal: callerSignal, cleanup: () => {} };
  }

  if (typeof AbortSignal !== 'undefined' && typeof AbortSignal.any === 'function') {
    return { signal: AbortSignal.any([callerSignal, timeoutSignal]), cleanup: () => {} };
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

function waitForRetry(delayMs, signal) {
  return new Promise((resolve, reject) => {
    let timeout;
    const abort = () => {
      clearTimeout(timeout);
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

function isCallerCancellationError(error, callerSignal, timeoutController) {
  if (!callerSignal?.aborted) return false;
  if (!timeoutController?.signal.aborted) return true;
  return error === callerSignal.reason || error?.name === 'AbortError';
}

async function apiFetch(url, options, bodyType) {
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

  const hasInternalTimeout = Number.isFinite(timeoutMs) && timeoutMs > 0;
  const controller = hasInternalTimeout ? new AbortController() : null;
  const timeout = hasInternalTimeout
    ? setTimeout(() => controller.abort(), timeoutMs)
    : null;
  const { signal, cleanup } = mergeAbortSignals(fetchOptions.signal, controller?.signal);

  try {
    let retryCount = 0;
    while (retryCount <= TRANSIENT_RETRY_DELAYS_MS.length) {
      try {
        const response = await fetch(url, {
          ...fetchOptions,
          headers,
          signal,
        });
        const data = response.ok && (bodyType === 'blob' || bodyType === 'blob-response')
          ? await response.blob()
          : await response.json().catch((error) => {
            // A cancelled body read is still a cancelled request. Swallowing it
            // would turn a timeout into a successful null payload.
            if (signal?.aborted) {
              throw error?.name === 'AbortError' || signal.reason === undefined
                ? error
                : signal.reason;
            }
            if (error?.name === 'AbortError') throw error;
            return null;
          });
        if (signal?.aborted) {
          throw signal.reason !== undefined
            ? signal.reason
            : new DOMException('Request aborted', 'AbortError');
        }

        if (!response.ok) {
          const envelope =
            data?.detail && typeof data.detail === 'object' && !Array.isArray(data.detail)
              ? data.detail
              : data && typeof data === 'object' && !Array.isArray(data)
                ? data
                : null;
          const rawDetail = data?.detail ?? data?.details ?? data ?? null;
          const message =
            (typeof envelope?.message === 'string' && envelope.message.trim()) ||
            (typeof envelope?.error_message === 'string' && envelope.error_message.trim()) ||
            formatApiErrorDetail(rawDetail) ||
            `Request failed with status ${response.status}`;
          const responseRequestId =
            response.headers?.get?.('X-Request-ID') ||
            envelope?.requestId ||
            envelope?.request_id ||
            effectiveRequestId;
          const details =
            envelope?.details ?? envelope?.context ?? data?.details ?? rawDetail;

          if (
            retryTransient
            && retryableMethod
            && TRANSIENT_STATUS_CODES.has(response.status)
            && retryCount < TRANSIENT_RETRY_DELAYS_MS.length
          ) {
            await waitForRetry(
              TRANSIENT_RETRY_DELAYS_MS[retryCount],
              signal,
            );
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
            code: envelope?.code || null,
            details,
            detail: rawDetail,
            requestId: responseRequestId,
          });
        }

        if (bodyType === 'blob-response') {
          return { blob: data, headers: new Headers(response.headers || {}) };
        }
        if (bodyType === 'json-response') {
          return {
            data,
            requestId: response.headers?.get?.('X-Request-ID') || effectiveRequestId,
          };
        }
        return data;
      } catch (error) {
        const callerCancelled = isCallerCancellationError(
          error,
          fetchOptions.signal,
          controller,
        );
        const canRetryNetworkError =
          retryTransient
          && retryableMethod
          && !callerCancelled
          && !(error instanceof ApiRequestError)
          && retryCount < TRANSIENT_RETRY_DELAYS_MS.length;
        if (!canRetryNetworkError) throw error;

        await waitForRetry(
          TRANSIENT_RETRY_DELAYS_MS[retryCount],
          signal,
        );
        retryCount += 1;
      }
    }
  } catch (error) {
    const callerCancelled = isCallerCancellationError(
      error,
      fetchOptions.signal,
      controller,
    );
    const requestTimedOut =
      !callerCancelled
      && Boolean(controller?.signal.aborted)
      && !fetchOptions.signal?.aborted
      && (error?.name === 'AbortError' || error === controller?.signal.reason);
    const normalizedError = requestTimedOut
      ? new ApiRequestError(`Request timed out after ${timeoutMs} ms`, {
          code: 'REQUEST_TIMEOUT',
          requestId: effectiveRequestId,
        })
      : error;
    const propagatedError =
      callerCancelled || normalizedError?.name === 'AbortError'
        ? normalizedError
        : normalizedError instanceof ApiRequestError
          ? (normalizedError.requestId
            ? normalizedError
            : Object.assign(normalizedError, { requestId: effectiveRequestId }))
          : new ApiRequestError(normalizedError?.message || 'Request failed', {
              requestId: effectiveRequestId,
            });
    if (!failureLogged && !callerCancelled) {
      logError('api.request_failed', {
        requestId: effectiveRequestId,
        method,
        url,
        durationMs: Date.now() - startedAt,
        detail: propagatedError?.message || propagatedError,
      });
    }

    throw propagatedError;
  } finally {
    clearTimeout(timeout);
    cleanup();
  }
}

export function apiFetchJson(url, options = {}) {
  return apiFetch(url, options, 'json');
}

// Preserve successful-read correlation through the same complete-body lifecycle.
export function apiFetchJsonResponse(url, options = {}) {
  return apiFetch(url, options, 'json-response');
}

export function apiFetchBlob(url, options = {}) {
  return apiFetch(url, options, 'blob');
}

// Uses the same complete-body deadline/cancellation/error lifecycle as Blob.
export function apiFetchBlobResponse(url, options = {}) {
  return apiFetch(url, options, 'blob-response');
}
