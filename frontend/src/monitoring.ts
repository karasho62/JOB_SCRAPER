export const APP_MONITOR_PREFIX = 'APP_MONITOR';

export type MonitorLogLevel = 'info' | 'warn' | 'error';
export type MonitoringFields = Record<string, unknown>;

interface RegisteredGlobalHandlers {
  handleWindowError: (event: ErrorEvent) => void;
  handleUnhandledRejection: (event: PromiseRejectionEvent) => void;
}

let registeredGlobalHandlers: RegisteredGlobalHandlers | null = null;
let globalHandlerRefCount = 0;

function stringifyField(value: unknown): unknown {
  if (value instanceof Error) {
    return value.stack || `${value.name}: ${value.message}`;
  }
  if (typeof value === 'string' || value == null) {
    return value;
  }

  try {
    return JSON.parse(JSON.stringify(value)) as unknown;
  } catch {
    return String(value);
  }
}

function emit(
  level: MonitorLogLevel,
  event: string,
  fields: MonitoringFields = {},
): void {
  const logger =
    level === 'error'
      ? console.error
      : level === 'warn'
        ? console.warn
        : console.info;
  const normalized = Object.fromEntries(
    Object.entries(fields).map(([key, value]) => [key, stringifyField(value)]),
  );

  logger(`${APP_MONITOR_PREFIX} ${event}`, normalized);
}

export function createMonitoringId(prefix = 'req'): string {
  if (
    globalThis.crypto &&
    typeof globalThis.crypto.randomUUID === 'function'
  ) {
    return `${prefix}-${globalThis.crypto.randomUUID()}`;
  }

  return `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
}

export function logInfo(event: string, fields: MonitoringFields = {}): void {
  emit('info', event, fields);
}

export function logWarn(event: string, fields: MonitoringFields = {}): void {
  emit('warn', event, fields);
}

export function logError(event: string, fields: MonitoringFields = {}): void {
  emit('error', event, fields);
}

export function registerGlobalMonitoringHandlers(): () => void {
  if (!registeredGlobalHandlers) {
    const handleWindowError = (event: ErrorEvent): void => {
      logError('window.error', {
        message: event.message,
        filename: event.filename,
        lineno: event.lineno,
        colno: event.colno,
        error: event.error,
      });
    };

    const handleUnhandledRejection = (
      event: PromiseRejectionEvent,
    ): void => {
      logError('window.unhandledrejection', {
        reason: event.reason,
      });
    };

    window.addEventListener('error', handleWindowError);
    window.addEventListener('unhandledrejection', handleUnhandledRejection);
    registeredGlobalHandlers = {
      handleWindowError,
      handleUnhandledRejection,
    };
  }

  globalHandlerRefCount += 1;
  let unregistered = false;

  return () => {
    if (unregistered) {
      return;
    }

    unregistered = true;
    globalHandlerRefCount = Math.max(0, globalHandlerRefCount - 1);

    if (globalHandlerRefCount === 0 && registeredGlobalHandlers) {
      window.removeEventListener(
        'error',
        registeredGlobalHandlers.handleWindowError,
      );
      window.removeEventListener(
        'unhandledrejection',
        registeredGlobalHandlers.handleUnhandledRejection,
      );
      registeredGlobalHandlers = null;
    }
  };
}
