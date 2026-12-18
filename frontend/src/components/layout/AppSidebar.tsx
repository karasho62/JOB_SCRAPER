/* eslint-disable react-refresh/only-export-components */
import * as React from 'react';
import {
  BrainCircuit,
  Briefcase,
  Building2,
  CalendarClock,
  Compass,
  LayoutDashboard,
  Menu,
  Settings,
  X,
  type LucideIcon,
} from 'lucide-react';
import { cn } from '@/lib/utils';

export type WorkspacePath =
  | '/overview'
  | '/jobs'
  | '/companies'
  | '/collection'
  | '/ai-leads'
  | '/settings';

export interface WorkspaceNavItem {
  to: WorkspacePath;
  label: string;
  icon: LucideIcon;
}

export const RESEARCH_NAV_ITEMS: readonly WorkspaceNavItem[] = [
  { to: '/overview', label: 'Overview', icon: LayoutDashboard },
  { to: '/jobs', label: 'Jobs', icon: Briefcase },
  { to: '/companies', label: 'Companies', icon: Building2 },
] as const;

export const SYSTEM_OPS_NAV_ITEMS: readonly WorkspaceNavItem[] = [
  { to: '/collection', label: 'Collection', icon: CalendarClock },
  { to: '/ai-leads', label: 'AI & Leads', icon: BrainCircuit },
] as const;

export const FOOTER_NAV_ITEM: WorkspaceNavItem = {
  to: '/settings',
  label: 'Settings',
  icon: Settings,
};

export interface AppSidebarProps {
  activePath?: string;
  onNavigate?: (to: WorkspacePath) => void;
  className?: string;
}

const ALL_NAV_ITEMS: readonly WorkspaceNavItem[] = [
  ...RESEARCH_NAV_ITEMS,
  ...SYSTEM_OPS_NAV_ITEMS,
  FOOTER_NAV_ITEM,
];

function isWorkspaceActive(activePath: string, itemPath: WorkspacePath): boolean {
  return activePath === itemPath || activePath.startsWith(`${itemPath}/`);
}

export function AppSidebar({
  activePath = '/overview',
  onNavigate,
  className,
}: AppSidebarProps) {
  const [mobileOpen, setMobileOpen] = React.useState(false);
  const mobileHeaderRef = React.useRef<HTMLDivElement | null>(null);
  const backdropRef = React.useRef<HTMLDivElement | null>(null);
  const drawerRef = React.useRef<HTMLElement | null>(null);
  const toggleButtonRef = React.useRef<HTMLButtonElement | null>(null);
  const closeButtonRef = React.useRef<HTMLButtonElement | null>(null);
  const restoreFocusOnCloseRef = React.useRef(false);

  const activeItemLabel =
    ALL_NAV_ITEMS.find((item) => isWorkspaceActive(activePath, item.to))
      ?.label ?? 'Overview';

  const closeMobileDrawer = React.useCallback((restoreFocus: boolean) => {
    restoreFocusOnCloseRef.current = restoreFocus;
    setMobileOpen(false);
  }, []);

  React.useEffect(() => {
    restoreFocusOnCloseRef.current = false;
    setMobileOpen(false);
  }, [activePath]);

  React.useEffect(() => {
    if (!mobileOpen || typeof window === 'undefined' || typeof window.matchMedia !== 'function') {
      return undefined;
    }
    const mediaQuery = window.matchMedia('(min-width: 768px)');
    const handleMediaChange = (event: MediaQueryListEvent | MediaQueryList) => {
      if (event.matches) {
        closeMobileDrawer(false);
      }
    };
    if (mediaQuery.matches) {
      closeMobileDrawer(false);
      return undefined;
    }
    if (typeof mediaQuery.addEventListener === 'function') {
      mediaQuery.addEventListener('change', handleMediaChange);
      return () => mediaQuery.removeEventListener('change', handleMediaChange);
    }
    mediaQuery.addListener(handleMediaChange);
    return () => mediaQuery.removeListener(handleMediaChange);
  }, [closeMobileDrawer, mobileOpen]);

  React.useEffect(() => {
    if (mobileOpen) {
      closeButtonRef.current?.focus({ preventScroll: true });
      return undefined;
    }
    if (restoreFocusOnCloseRef.current) {
      restoreFocusOnCloseRef.current = false;
      toggleButtonRef.current?.focus({ preventScroll: true });
    }
    return undefined;
  }, [mobileOpen]);

  React.useEffect(() => {
    if (!mobileOpen) return undefined;
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        closeMobileDrawer(true);
        return;
      }
      if (event.key !== 'Tab') return;

      const drawer = drawerRef.current;
      if (!drawer) return;

      const focusableSelector =
        'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';
      const focusables = Array.from(
        drawer.querySelectorAll<HTMLElement>(focusableSelector),
      ).filter(
        (el) =>
          !el.hasAttribute('disabled') &&
          el.getAttribute('aria-hidden') !== 'true' &&
          !el.closest('[inert]'),
      );

      if (focusables.length === 0) {
        event.preventDefault();
        drawer.focus({ preventScroll: true });
        return;
      }

      const first = focusables[0];
      const last = focusables[focusables.length - 1];
      const active =
        document.activeElement instanceof HTMLElement
          ? document.activeElement
          : null;

      if (event.shiftKey) {
        if (!active || !drawer.contains(active) || active === first) {
          event.preventDefault();
          last.focus({ preventScroll: true });
        }
      } else if (!active || !drawer.contains(active) || active === last) {
        event.preventDefault();
        first.focus({ preventScroll: true });
      }
    };
    window.addEventListener('keydown', handleKeyDown);
    return () => window.removeEventListener('keydown', handleKeyDown);
  }, [closeMobileDrawer, mobileOpen]);

  React.useLayoutEffect(() => {
    if (!mobileOpen) return undefined;
    const parent = drawerRef.current?.parentElement;
    if (!parent) return undefined;

    const backgroundSiblings = Array.from(parent.children).filter(
      (child): child is HTMLElement =>
        child instanceof HTMLElement &&
        child !== mobileHeaderRef.current &&
        child !== backdropRef.current &&
        child !== drawerRef.current,
    );

    const previousStates = backgroundSiblings.map((el) => ({
      el,
      hadInert: el.hasAttribute('inert'),
      prevAriaHidden: el.getAttribute('aria-hidden'),
    }));

    for (const el of backgroundSiblings) {
      el.setAttribute('inert', '');
      el.setAttribute('aria-hidden', 'true');
    }

    return () => {
      for (const { el, hadInert, prevAriaHidden } of previousStates) {
        if (!hadInert) {
          el.removeAttribute('inert');
        }
        if (prevAriaHidden === null) {
          el.removeAttribute('aria-hidden');
        } else {
          el.setAttribute('aria-hidden', prevAriaHidden);
        }
      }
    };
  }, [mobileOpen]);

  const handleLinkClick = (
    event: React.MouseEvent<HTMLAnchorElement>,
    to: WorkspacePath,
  ) => {
    if (
      event.defaultPrevented ||
      event.button !== 0 ||
      event.metaKey ||
      event.ctrlKey ||
      event.shiftKey ||
      event.altKey
    ) {
      return;
    }
    closeMobileDrawer(false);
    if (onNavigate) {
      event.preventDefault();
      onNavigate(to);
    }
  };

  const renderNavLink = (item: WorkspaceNavItem) => {
    const Icon = item.icon;
    const isActive = isWorkspaceActive(activePath, item.to);
    return (
      <a
        key={item.to}
        href={`#${item.to}`}
        aria-current={isActive ? 'page' : undefined}
        onClick={(event) => handleLinkClick(event, item.to)}
        className={cn(
          'group flex items-center gap-2.5 rounded-md border px-2.5 py-2 text-sm font-medium no-underline transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-brand',
          isActive
            ? 'border-brand/35 bg-brand/15 text-ink-primary font-semibold'
            : 'border-transparent text-ink-secondary hover:bg-surface-2 hover:text-ink-primary',
        )}
      >
        <Icon
          className={cn(
            'h-4 w-4 shrink-0 transition-colors',
            isActive
              ? 'text-brand'
              : 'text-ink-muted group-hover:text-ink-primary',
          )}
          aria-hidden="true"
        />
        <span className="truncate">{item.label}</span>
      </a>
    );
  };

  return (
    <>
      <div
        ref={mobileHeaderRef}
        className="flex shrink-0 items-center justify-between border-b border-border-subtle bg-surface-1 px-4 py-2.5 md:hidden"
      >
        <button
          ref={toggleButtonRef}
          type="button"
          aria-label={mobileOpen ? 'Close navigation menu' : 'Open navigation menu'}
          aria-expanded={mobileOpen}
          aria-controls="app-sidebar-nav"
          onClick={() => {
            if (mobileOpen) {
              closeMobileDrawer(true);
            } else {
              restoreFocusOnCloseRef.current = false;
              setMobileOpen(true);
            }
          }}
          className="inline-flex items-center gap-2 rounded-md border border-border-subtle bg-surface-0 px-2.5 py-1.5 text-sm font-medium text-ink-primary hover:bg-surface-2 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-brand"
        >
          {mobileOpen ? (
            <X className="h-4 w-4 shrink-0" aria-hidden="true" />
          ) : (
            <Menu className="h-4 w-4 shrink-0" aria-hidden="true" />
          )}
          <span>{activeItemLabel}</span>
        </button>
        <div className="flex h-7 w-7 shrink-0 items-center justify-center rounded-md border border-brand/30 bg-brand/15 text-brand">
          <Compass className="h-3.5 w-3.5" aria-hidden="true" />
        </div>
      </div>

      {mobileOpen && (
        <div
          ref={backdropRef}
          className="fixed inset-0 z-40 bg-black/60 md:hidden"
          aria-hidden="true"
          onClick={() => closeMobileDrawer(true)}
        />
      )}

      <aside
        ref={drawerRef}
        id="app-sidebar-nav"
        role={mobileOpen ? 'dialog' : undefined}
        aria-modal={mobileOpen ? true : undefined}
        aria-label={mobileOpen ? 'Navigation menu' : undefined}
        tabIndex={mobileOpen ? -1 : undefined}
        className={cn(
          'h-dvh w-[220px] shrink-0 flex-col border-r border-border-subtle bg-surface-1 text-ink-primary select-none',
          mobileOpen
            ? 'fixed inset-y-0 left-0 z-50 flex shadow-xl md:static md:shadow-none'
            : 'hidden md:flex',
          className,
        )}
      >
        <div className="border-b border-border-subtle px-4 py-4">
          <div className="flex items-center gap-2.5">
            <div className="flex h-8 w-8 shrink-0 items-center justify-center rounded-md border border-brand/30 bg-brand/15 text-brand">
              <Compass className="h-4 w-4" aria-hidden="true" />
            </div>
            <div className="min-w-0 flex-1">
              <div className="truncate text-sm font-bold tracking-tight text-ink-primary">
                Job Intelligence
              </div>
              <div className="truncate text-xs text-ink-muted">
                HK &amp; SG Workstation
              </div>
            </div>
            <button
              ref={closeButtonRef}
              type="button"
              aria-label="Close navigation drawer"
              onClick={() => closeMobileDrawer(true)}
              className="rounded p-1 text-ink-muted hover:bg-surface-2 hover:text-ink-primary focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-brand md:hidden"
            >
              <X className="h-4 w-4" aria-hidden="true" />
            </button>
          </div>
        </div>

        <nav
          aria-label="Main navigation"
          className="flex flex-1 flex-col overflow-y-auto px-3 py-4"
        >
          <div>
            <h2 className="px-2.5 pb-1.5 text-[11px] font-semibold uppercase tracking-wider text-ink-muted">
              Research
            </h2>
            <div className="flex flex-col gap-1">
              {RESEARCH_NAV_ITEMS.map(renderNavLink)}
            </div>
          </div>

          <div className="mt-5">
            <h2 className="px-2.5 pb-1.5 text-[11px] font-semibold uppercase tracking-wider text-ink-muted">
              System Ops
            </h2>
            <div className="flex flex-col gap-1">
              {SYSTEM_OPS_NAV_ITEMS.map(renderNavLink)}
            </div>
          </div>

          <div className="mt-auto border-t border-border-subtle pt-3">
            {renderNavLink(FOOTER_NAV_ITEM)}
          </div>
        </nav>
      </aside>
    </>
  );
}

export default AppSidebar;
