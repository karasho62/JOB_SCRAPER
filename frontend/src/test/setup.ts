import '@testing-library/jest-dom/vitest';
import { configure } from '@testing-library/react';

// Workspace integration tests mount full React Query + JSDOM trees; allow
// extra async retry headroom during parallel CPU spikes on CI/shared hosts.
configure({ asyncUtilTimeout: 4000 });

// JSDOM does not implement native top-layer/inert behavior. Shim lifecycle only;
// actual browser regressions prove background isolation and empty-dialog focus.
if (!HTMLDialogElement.prototype.showModal) {
  HTMLDialogElement.prototype.showModal = function showModal() {
    this.setAttribute('open', '');
  };
  HTMLDialogElement.prototype.close = function close() {
    this.removeAttribute('open');
  };
}

function createMemoryStorage(): Storage {
  const values = new Map<string, string>();
  return {
    get length() {
      return values.size;
    },
    clear() {
      values.clear();
    },
    getItem(key: string) {
      const normalizedKey = String(key);
      return values.has(normalizedKey) ? (values.get(normalizedKey) ?? null) : null;
    },
    key(index: number) {
      return Array.from(values.keys())[index] ?? null;
    },
    removeItem(key: string) {
      values.delete(String(key));
    },
    setItem(key: string, value: string) {
      values.set(String(key), String(value));
    },
  };
}

// Node 26 exposes an experimental process-level webstorage global, while
// jsdom exposes a proxy-backed Storage object. Use one plain in-memory object
// for both access paths so tests can deterministically inject get/set/remove
// failures and still exercise the component's actual window ownership path.
Object.defineProperty(window, 'localStorage', {
  configurable: true,
  value: createMemoryStorage(),
});
Object.defineProperty(globalThis, 'localStorage', {
  configurable: true,
  value: window.localStorage,
});
