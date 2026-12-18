function hasAsciiControlChar(value: string): boolean {
  for (let idx = 0; idx < value.length; idx += 1) {
    const code = value.charCodeAt(idx);
    if (code < 0x20 || code === 0x7f) {
      return true;
    }
  }
  return false;
}

/** Validate external, potentially scraped URLs at the rendering boundary. */
export function getSafeHttpUrl(raw?: string | null): string | null {
  if (typeof raw !== 'string') return null;
  const value = raw.trim();
  if (!value || hasAsciiControlChar(value)) return null;
  if (!/^https?:\/\/[^/\\\s]/i.test(value)) return null;
  try {
    const url = new URL(value);
    if (
      (url.protocol !== 'http:' && url.protocol !== 'https:') ||
      url.username ||
      url.password ||
      !url.hostname
    ) {
      return null;
    }
    return url.href;
  } catch {
    return null;
  }
}
