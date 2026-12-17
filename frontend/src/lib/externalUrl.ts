/** Validate external, potentially scraped URLs at the rendering boundary. */
export function getSafeHttpUrl(raw?: string | null): string | null {
  if (typeof raw !== 'string') return null;
  const value = raw.trim();
  if (!/^https?:\/\/[^/\\\s]/i.test(value)) return null;
  try {
    const url = new URL(value);
    if (url.username || url.password || !url.hostname) return null;
    return url.href;
  } catch {
    return null;
  }
}
