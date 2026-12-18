import { Component, type ErrorInfo, type ReactNode } from 'react';
import { AlertCircle, RefreshCw, RotateCcw } from 'lucide-react';
import { logError } from '@/monitoring';
import { Button } from './button';
import { TechnicalDetails } from './collapsible';

export interface WorkspaceErrorFallbackProps {
  error: unknown;
  onReset?: () => void;
  onReload?: () => void;
}

function getErrorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  if (typeof error === 'string') {
    return error;
  }
  return error != null ? String(error) : '';
}

/** Accessible Quiet Health error state shown when a workspace fails to load or render. */
export function WorkspaceErrorFallback({
  error,
  onReset,
  onReload = () => window.location.reload(),
}: WorkspaceErrorFallbackProps) {
  const errorMessage = getErrorMessage(error);
  return (
    <div
      role="alert"
      className="flex min-h-[260px] flex-col justify-center rounded-xl border border-status-danger/40 bg-status-danger/10 p-6 text-ink-primary"
    >
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="flex min-w-0 flex-1 items-start gap-3">
          <AlertCircle
            className="mt-0.5 h-5 w-5 shrink-0 text-status-danger"
            aria-hidden="true"
          />
          <div className="min-w-0 space-y-1">
            <h2 className="text-base font-semibold text-ink-primary">
              Unable to render this view
            </h2>
            <p className="text-sm text-ink-secondary">
              An unexpected view error occurred. Your navigation remains
              available, or you can retry this workspace below.
            </p>
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          {onReset && (
            <Button variant="primary" size="sm" onClick={onReset}>
              <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
              Retry view
            </Button>
          )}
          <Button variant="secondary" size="sm" onClick={onReload}>
            <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
            Reload page
          </Button>
        </div>
      </div>
      {errorMessage && (
        <TechnicalDetails label="Technical Details" className="mt-4">
          <p className="min-w-0 break-words font-mono text-ink-primary">
            {errorMessage}
          </p>
        </TechnicalDetails>
      )}
    </div>
  );
}

export interface WorkspaceErrorBoundaryProps {
  children: ReactNode;
  resetKey?: string;
  onReset?: () => void;
  onReload?: () => void;
}

interface WorkspaceErrorBoundaryState {
  error: Error | null;
}

/** Isolates workspace render and lazy-chunk errors inside the main pane so sidebar navigation survives. */
export class WorkspaceErrorBoundary extends Component<
  WorkspaceErrorBoundaryProps,
  WorkspaceErrorBoundaryState
> {
  override state: WorkspaceErrorBoundaryState = { error: null };

  static getDerivedStateFromError(error: unknown): WorkspaceErrorBoundaryState {
    return {
      error: error instanceof Error ? error : new Error(String(error)),
    };
  }

  override componentDidCatch(error: Error, errorInfo: ErrorInfo): void {
    logError('workspace.render_error', {
      path: this.props.resetKey,
      error,
      componentStack: errorInfo.componentStack,
    });
  }

  override componentDidUpdate(prevProps: WorkspaceErrorBoundaryProps): void {
    if (this.state.error && prevProps.resetKey !== this.props.resetKey) {
      this.setState({ error: null });
    }
  }

  private handleReset = (): void => {
    this.setState({ error: null });
    this.props.onReset?.();
  };

  override render(): ReactNode {
    if (this.state.error) {
      return (
        <WorkspaceErrorFallback
          error={this.state.error}
          onReset={this.handleReset}
          onReload={this.props.onReload}
        />
      );
    }
    return this.props.children;
  }
}
