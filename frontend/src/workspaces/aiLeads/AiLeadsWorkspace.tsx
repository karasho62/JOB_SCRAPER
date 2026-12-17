import * as React from 'react';
import {
  Badge,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@/components/ui';
import { EmployerEnrichmentTab } from './EmployerEnrichmentTab';
import { JobEnrichmentTab } from './JobEnrichmentTab';
import { LeadInboxTab } from './LeadInboxTab';
import { useLeadsQuery } from './useAiLeads';
import type { AiLeadsTab } from './types';

export interface AiLeadsWorkspaceProps {
  initialTab?: AiLeadsTab;
  initialRunId?: string | null;
  onTabChange?: (tab: string) => void;
  pollIntervalMs?: number;
}

function normalizeTab(value?: string): AiLeadsTab {
  if (value === 'employers' || value === 'leads' || value === 'jobs') {
    return value;
  }
  return 'jobs';
}

export function AiLeadsWorkspace({
  initialTab = 'jobs',
  initialRunId = null,
  onTabChange,
  pollIntervalMs,
}: AiLeadsWorkspaceProps = {}) {
  const [activeTab, setActiveTab] = React.useState<AiLeadsTab>(() =>
    normalizeTab(initialTab),
  );

  React.useEffect(() => {
    setActiveTab(normalizeTab(initialTab));
  }, [initialTab]);

  // Lightweight pending count badge on the LinkedIn Lead Inbox tab
  const pendingLeadsQuery = useLeadsQuery({
    status: 'pending_review',
    page: 1,
    pageSize: 1,
  });
  const pendingLeadsCount =
    pendingLeadsQuery.data?.counts_by_status?.pending_review ??
    pendingLeadsQuery.data?.total ??
    0;

  const handleTabChange = (next: string) => {
    const normalized = normalizeTab(next);
    setActiveTab(normalized);
    onTabChange?.(normalized);
  };

  return (
    <section className="flex flex-col gap-5">
      <header className="flex flex-col gap-1 border-b border-border-subtle pb-4">
        <h1 className="text-2xl font-bold tracking-tight text-ink-primary">
          AI &amp; Leads
        </h1>
        <p className="text-sm text-ink-secondary">
          Run job and canonical employer enrichment, or review LinkedIn hiring
          leads before promoting them to Jobs.
        </p>
      </header>

      <Tabs value={activeTab} onValueChange={handleTabChange}>
        <TabsList
          aria-label="AI and Leads sections"
          className="grid w-full grid-cols-3 items-stretch lg:inline-flex lg:w-fit"
        >
          <TabsTrigger value="jobs">Job AI Enrichment</TabsTrigger>
          <TabsTrigger value="employers">Canonical Employer AI</TabsTrigger>
          <TabsTrigger value="leads" className="flex-wrap gap-1 lg:gap-2">
            <span>LinkedIn Lead Inbox</span>
            {pendingLeadsCount > 0 && (
              <Badge variant="default" className="px-1.5 py-0 text-[11px]">
                {pendingLeadsCount}
              </Badge>
            )}
          </TabsTrigger>
        </TabsList>

        <TabsContent value="jobs">
          <JobEnrichmentTab
            initialRunId={initialRunId}
            pollIntervalMs={pollIntervalMs}
          />
        </TabsContent>

        <TabsContent value="employers">
          <EmployerEnrichmentTab pollIntervalMs={pollIntervalMs} />
        </TabsContent>

        <TabsContent value="leads">
          <LeadInboxTab />
        </TabsContent>
      </Tabs>
    </section>
  );
}

export default AiLeadsWorkspace;
