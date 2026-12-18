function textValue(value: unknown): string | null {
  return typeof value === 'string' && value.trim() ? value.trim() : null;
}

function isObjectRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function formatErrorArray(values: readonly unknown[]): string | null {
  const formatted = values
    .map((item) => {
      const direct = textValue(item);
      if (direct) return direct;
      if (!isObjectRecord(item)) return null;

      const path = Array.isArray(item.loc)
        ? item.loc.filter((segment) => segment !== 'body').join('.')
        : '';
      const message =
        textValue(item.msg) ||
        textValue(item.message) ||
        textValue(item.error_message) ||
        textValue(item.reason);

      if (path && message) return `${path}: ${message}`;
      return message;
    })
    .filter((entry): entry is string => Boolean(entry))
    .join('; ');

  return formatted || null;
}

/**
 * Shared error-detail formatting for API responses.
 * Handles Pydantic validation arrays, backend error_message payloads, nested
 * diagnostics, and plain strings without exposing JavaScript object coercion.
 */
export function formatApiErrorDetail(
  detail: unknown,
  fallback?: string | null,
): string | null {
  if (!detail) return fallback ?? null;

  const direct = textValue(detail);
  if (direct) return direct;

  if (Array.isArray(detail)) {
    return formatErrorArray(detail) || fallback || null;
  }

  if (isObjectRecord(detail)) {
    const message =
      textValue(detail.message) ||
      textValue(detail.error_message) ||
      textValue(detail.reason) ||
      textValue(detail.title);
    if (message) return message;

    for (const key of ['detail', 'errors', 'issues', 'details'] as const) {
      const nested: unknown = detail[key];
      if (!nested || nested === detail) continue;
      const formatted = Array.isArray(nested)
        ? formatErrorArray(nested)
        : formatApiErrorDetail(nested, null);
      if (formatted) return formatted;
    }

    const code = textValue(detail.code);
    if (code) return code;
  }

  return fallback ?? null;
}
