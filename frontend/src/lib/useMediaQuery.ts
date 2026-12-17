import { useMemo, useSyncExternalStore } from 'react';

const serverSnapshot = () => false;

/** Subscribe only when the viewport crosses a layout breakpoint. */
export function useMediaQuery(query: string) {
  const store = useMemo(() => {
    const media = typeof window !== 'undefined' ? window.matchMedia?.(query) : undefined;
    return {
      subscribe(onChange: () => void) {
        media?.addEventListener('change', onChange);
        return () => media?.removeEventListener('change', onChange);
      },
      getSnapshot: () => Boolean(media?.matches),
    };
  }, [query]);

  return useSyncExternalStore(store.subscribe, store.getSnapshot, serverSnapshot);
}
