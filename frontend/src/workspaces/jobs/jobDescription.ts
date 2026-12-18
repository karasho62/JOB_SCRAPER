import DOMPurify from 'dompurify';
import { getSafeHttpUrl } from '@/lib/externalUrl';

// Scraped content can include tracking images, forms and page-level styles.
// Keep text, lists, tables and explicit public links in the description.
const descriptionTags = [
  'p', 'div', 'br', 'span', 'strong', 'b', 'em', 'i', 'u', 's', 'small',
  'ul', 'ol', 'li', 'dl', 'dt', 'dd', 'blockquote', 'code', 'pre',
  'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'hr', 'a', 'sub', 'sup',
  'table', 'thead', 'tbody', 'tr', 'th', 'td',
];

function escapePlainText(text: string): string {
  return text
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

export function buildSafeDescriptionHtml(raw?: string | null): string {
  if (!raw?.trim()) return '';
  const candidate = /<[a-z][\s\S]*>/i.test(raw)
    ? raw
    : raw.split(/\n{2,}/)
        .map((paragraph) => '<p>' + escapePlainText(paragraph).replace(/\n/g, '<br />') + '</p>')
        .join('');
  const fragment = DOMPurify.sanitize(candidate, {
    ALLOWED_TAGS: descriptionTags,
    ALLOWED_ATTR: ['href', 'title', 'lang', 'dir', 'rowspan', 'colspan'],
    ALLOW_DATA_ATTR: false,
    ALLOW_ARIA_ATTR: false,
    RETURN_DOM_FRAGMENT: true,
  });
  for (const link of fragment.querySelectorAll('a')) {
    const href = getSafeHttpUrl(link.getAttribute('href'));
    if (!href) {
      link.replaceWith(...link.childNodes);
      continue;
    }
    link.href = href;
    link.target = '_blank';
    link.rel = 'noopener noreferrer';
  }
  const container = document.createElement('div');
  container.append(fragment);
  if (!container.textContent?.trim()) return '';
  return container.innerHTML;
}

export function stripHtmlToSnippet(raw?: string | null): string {
  if (!raw) return '';
  if (!/[<&]/.test(raw)) return raw.replace(/\s+/g, ' ').trim();
  // Decode character references once, keeping a boundary between block elements.
  const text = DOMPurify.sanitize(
    raw.replace(/<\/?(?:div|p|br|li|h[1-6]|td|th|tr)\b/gi, ' $&'),
    { ALLOWED_TAGS: [], ALLOWED_ATTR: [], RETURN_DOM_FRAGMENT: true },
  ).textContent;
  return (text || '').replace(/\s+/g, ' ').trim();
}
