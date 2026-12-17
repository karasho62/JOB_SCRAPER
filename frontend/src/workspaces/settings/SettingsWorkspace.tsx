import * as React from 'react';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui';
import { LeadPolicySection } from './LeadPolicySection';
import { LlmProvidersSection } from './LlmProvidersSection';
import { ProxyPolicySection } from './ProxyPolicySection';
import { SearchOrchestrationSection } from './SearchOrchestrationSection';
import type { SettingsSection } from './types';

export interface SettingsWorkspaceProps {
  initialSection?: SettingsSection;
  onSectionChange?: (section: string) => void;
}

function normalizeSection(value?: string): SettingsSection {
  if (
    value === 'llm' ||
    value === 'proxy' ||
    value === 'search' ||
    value === 'leads'
  ) {
    return value;
  }
  return 'llm';
}

export function SettingsWorkspace({
  initialSection = 'llm',
  onSectionChange,
}: SettingsWorkspaceProps = {}) {
  const [section, setSection] = React.useState<SettingsSection>(() =>
    normalizeSection(initialSection),
  );

  React.useEffect(() => {
    setSection(normalizeSection(initialSection));
  }, [initialSection]);

  const handleSectionChange = (next: string) => {
    const normalized = normalizeSection(next);
    setSection(normalized);
    onSectionChange?.(normalized);
  };

  return (
    <section className="flex flex-col gap-5">
      <header className="flex flex-col gap-1 border-b border-border-subtle pb-4">
        <h1 className="text-2xl font-bold tracking-tight text-ink-primary">
          Settings
        </h1>
        <p className="text-sm text-ink-secondary">
          Manage LLM providers, proxy routing policies, search &amp; workflow
          orchestration, and lead triage automation.
        </p>
      </header>

      <Tabs value={section} onValueChange={handleSectionChange}>
        <TabsList
          aria-label="Settings sections"
          className="grid w-full auto-rows-fr grid-cols-2 items-stretch lg:inline-flex lg:w-fit"
        >
          <TabsTrigger value="llm">LLM Providers</TabsTrigger>
          <TabsTrigger value="proxy">Proxy Policy</TabsTrigger>
          <TabsTrigger value="search">Search &amp; Orchestration</TabsTrigger>
          <TabsTrigger value="leads">Lead Inbox Policy</TabsTrigger>
        </TabsList>

        <TabsContent value="llm">
          <LlmProvidersSection />
        </TabsContent>

        <TabsContent value="proxy">
          <ProxyPolicySection />
        </TabsContent>

        <TabsContent value="search">
          <SearchOrchestrationSection />
        </TabsContent>

        <TabsContent value="leads">
          <LeadPolicySection />
        </TabsContent>
      </Tabs>
    </section>
  );
}

export default SettingsWorkspace;
