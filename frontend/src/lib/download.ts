function stripControlChars(value: string): string {
  return Array.from(value)
    .filter((char) => {
      const code = char.charCodeAt(0);
      return code >= 32 && code !== 127;
    })
    .join('');
}

export function sanitizeDownloadFilename(
  rawFilename: string | null | undefined,
  fallbackFilename: string,
): string {
  if (!rawFilename) return fallbackFilename;
  const cleaned = stripControlChars(rawFilename).trim();
  const baseName = cleaned.split(/[/\\]/).pop()?.trim() ?? '';
  if (!baseName || baseName === '.' || baseName === '..') {
    return fallbackFilename;
  }
  return baseName;
}

export function parseContentDispositionFilename(
  headers: Pick<Headers, 'get'>,
  fallbackFilename: string,
): string {
  const disposition = headers.get('content-disposition') ?? '';
  const utf8Match = disposition.match(/filename\*=UTF-8''([^;]+)/i);
  if (utf8Match?.[1]) {
    let decoded = utf8Match[1];
    try {
      decoded = decodeURIComponent(utf8Match[1]);
    } catch {
      // Keep raw token if percent-encoding is malformed
    }
    return sanitizeDownloadFilename(decoded, fallbackFilename);
  }
  const plainMatch = disposition.match(/filename=(?:"([^"]*)"|([^;]+))/i);
  const candidate = plainMatch?.[1] ?? plainMatch?.[2];
  if (candidate !== undefined) {
    return sanitizeDownloadFilename(candidate, fallbackFilename);
  }
  return fallbackFilename;
}

export interface TriggerBlobDownloadOptions {
  revokeDelayMs?: number;
}

export function triggerBlobDownload(
  blob: Blob,
  filename: string,
  options: TriggerBlobDownloadOptions = {},
): void {
  if (
    typeof URL === 'undefined' ||
    typeof URL.createObjectURL !== 'function' ||
    typeof URL.revokeObjectURL !== 'function' ||
    typeof document === 'undefined' ||
    !document.body
  ) {
    return;
  }

  const objectUrl = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.href = objectUrl;
  link.download = filename;

  try {
    document.body.appendChild(link);
    link.click();
  } finally {
    link.remove();
    const delay = options.revokeDelayMs ?? 0;
    if (delay > 0) {
      setTimeout(() => URL.revokeObjectURL(objectUrl), delay);
    } else {
      URL.revokeObjectURL(objectUrl);
    }
  }
}
