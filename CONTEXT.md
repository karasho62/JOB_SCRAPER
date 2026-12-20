# Job Scraper Domain

This context describes how the system scopes work against external job sources and distinguishes source-owned classifications from the project's normalized job language.

## Source taxonomy

**Source**:
An external job platform from which listings and details are collected.
_Avoid_: Site when referring to the domain owner rather than a URL

**Source Group**:
An operational grouping of Sources (`boards`, `ecosystems`, or `agencies`) used for capability metadata and grouped UI navigation. A Source Group organizes operator workflows without merging Source Taxonomies or replacing individual Source identity.
_Avoid_: Composite Source, shared taxonomy, global board group

**Source Taxonomy**:
The current classification hierarchy owned by one Source. Its labels, identifiers, depth, and coverage are independent from every other Source Taxonomy.
_Avoid_: Global taxonomy, shared sector list

**Source Classification**:
One identifiable node in a Source Taxonomy. Its identity is meaningful only together with its Source and must not be inferred from its display name. Source Classifications remain Source-owned and are never combined into a cross-Source Job hierarchy.
_Avoid_: Sector, global category

**Source Classification Registry**:
The ordinary current collection of Source Classifications known for one Source. Newly observed classifications are registered directly, top-level classifications may be active or inactive for new crawl authoring, and records are not physically deleted when a Source stops returning them.
_Avoid_: Source Catalog, published catalog, catalog release

**Source Classification Path**:
A Source-provided classification path assigned to a collected Job. A Job may retain zero or more paths, including every classification and subclassification returned by its Source.
_Avoid_: Primary category, canonical path

**Primary Source Classification Path**:
A Source Classification Path that the Source explicitly designates as primary. When the Source makes no such declaration, the Job has no primary path.
_Avoid_: First classification, inferred primary category

**Crawl Scope**:
The explicit Source Classifications, or explicit all-classifications rule, that bound one Automation or One-off Run.
_Avoid_: Selected sectors, category names

**Authored Crawl Scope**:
The operator's persisted crawl intent: one Source and either all active top-level Source Classifications or an explicit set of active top-level Source Classification identities.
_Avoid_: Catalog scope, child-classification scope, resolved query payload

**Resolved Run Scope**:
The Source Classification snapshots and Source-specific Query Targets frozen for one run from an Authored Crawl Scope.
_Avoid_: Current categories, live scope, catalog revision

**Query Target**:
An executable Source-specific query produced by resolving a top-level Crawl Scope through the owning Source adapter. An adapter may use a dedicated query or a broader collection-and-filter strategy.
_Avoid_: Selected category, crawl task

**Classification Keyword Sweep**:
A Source-specific deterministic set of hybrid Query Targets that pairs one selected Source Classification with each approved keyword while retaining that classification in every request. It is explicit frozen run scope, not a categoryless keyword search or hidden runner expansion.
_Avoid_: Keyword pack, global keyword crawl, implicit supplement

**Source Classification Keyword Pack**:
An operator-maintained set of supplemental search terms owned by one top-level Source Classification. A run may freeze its approved terms into Query Targets, but the pack does not redefine the operator's authored Crawl Scope.
_Avoid_: Global keyword list, generated keywords, Source Classification

**Non-Job Listing Card**:
A source-returned row inside a listing cohort that is structurally identifiable as advertisement or interface content rather than a Job. It may be ignored with recorded evidence and is distinct from a job-shaped row with a missing identity.
_Avoid_: Broken Job, identity issue, listing

**Page Depth**:
The maximum listing pages requested for each Query Target in a run.
_Avoid_: Total page limit, max depth

**Run Page Cap**:
The maximum aggregate listing pages that one run may request across all Query Targets.
_Avoid_: Pages per sector, batch size

**Evidence-Bounded Coverage**:
The state in which every planned collection route has stopped producing new listing identities under the run's recorded coverage policy. It does not claim knowledge of the Source's absolute inventory.
_Avoid_: All Jobs, absolute completeness, expected job count

**Stalled Query Target**:
A Query Target for which the Source still reports continuation but three consecutive pages contribute no new listing identities. It is degraded rather than exhausted.
_Avoid_: Completed partition, natural exhaustion, duplicate page

**Detail Run Cap**:
The maximum distinct job details that one detail run may attempt before completing normally.
_Avoid_: Detail batch size, segment size

**Recovery Segment**:
An internal execution partition used to process part of a detail run without changing its Detail Run Cap.
_Avoid_: Detail run, user batch limit

**Backlog Snapshot**:
The fixed set of items eligible for one detail run at dispatch time. Items becoming eligible later belong to a later run.
_Avoid_: Live backlog, entire database backlog

**Detail Backlog Scope**:
The explicit population from which a detail run may freeze its Backlog Snapshot: the Source backlog, a source-classification Crawl Scope, or one named listing batch.
_Avoid_: Detail category IDs, latest batch

**Feed-Hydrated Detail**:
A detail-phase execution path for feed-complete Sources whose listing payload already carries complete job facts, hydrating directly into the Published Job Corpus from the frozen Backlog Snapshot without issuing a second per-job source request.
_Avoid_: Listing-only publish, skipped detail phase

## Job attributes

**Manual Job**:
A Job entered directly by an operator rather than collected from an external Source. It participates in the Published Job Corpus and shared intelligence workflows without making manual intake a Source.
_Avoid_: Manual Source Job, fourth Source

**Job Origin**:
The route by which a Job entered the Published Job Corpus: collection from a Source, Manual Entry by an operator, or promotion from a Social Hiring Lead.
_Avoid_: Source when the value may be Manual Entry or Social Hiring Post

**Social Hiring Post**:
An unstructured public post from an external social network that may announce zero, one, or multiple vacancies. It is raw discovery evidence outside the Published Job Corpus.
_Avoid_: Source listing, LinkedIn Job, scraped Job

**Social Hiring Lead**:
One candidate vacancy extracted from a Social Hiring Post and held in an operator triage inbox outside the Published Job Corpus until promoted or dismissed. Once promoted, only attributes explicitly edited by the operator become Operator-Authored Job Facts.
_Avoid_: Draft Manual Job, unpublished Source Job

**Canonical Employer**:
A real-world employing organization that groups one or more Source-scoped Company records so shared employer intelligence—such as description and Company Industry—is maintained once without merging raw Source Company identities.
_Avoid_: Merged Company, global Source Company

**Source Salary Currency**:
A currency explicitly evidenced in a Job's raw salary label or structured Source metadata. Bare dollar signs without an explicit regional prefix remain unknown rather than assumed.
_Avoid_: Inferred currency, default country currency

**Effective Salary Currency**:
The derived currency projection used for structured salary filtering, equal to Source Salary Currency when present or a flagged country-based inference from bare-dollar evidence when unambiguous.
_Avoid_: Raw currency evidence, exchange-rate converted currency

**Operator-Authored Job Fact**:
A Job value explicitly supplied by the operator during manual intake. It is authoritative for that Job and is not silently replaced by automated enrichment.
_Avoid_: AI suggestion, inferred value

**Job Evidence Finding**:
An assessment of whether a retained source passage supports a stated Job attribute. It is review evidence, not a confirmed correction or proof of real-world truth.
_Avoid_: Verified Job fact, automatic correction

**Suspected Duplicate Association**:
A reviewable relationship between separately retained Job records that may describe the same vacancy. It does not establish shared identity or replace either source record.
_Avoid_: Merged Job, confirmed duplicate

**Related Job**:
A separately retained Job recommended because its work or requirements are relevant to another Job. Relatedness does not assert that the two records describe the same vacancy.
_Avoid_: Duplicate Job, same vacancy

**Stale Job Intelligence**:
Previously generated Job Intelligence whose supporting Job facts have since changed. It remains traceable but does not represent the current Job until successful replacement.
_Avoid_: Current enrichment, failed enrichment

**Company Enrichment Run Limit**:
The maximum number of eligible employers the operator selects for one Company-description run. Each Canonical Employer counts once across its linked Source Companies. An unlinked Company counts individually. The run freezes the selected identities before processing begins.
_Avoid_: Concurrency, page size, global maximum

**Employment Type**:
One governed value describing the employment relationship offered by a Job. A Job may have zero or more Employment Types from Full-time, Part-time, Permanent, Contract, Temporary, Internship, and Freelance.
_Avoid_: Job Type, role type

**Source Employment Label**:
An employment label or code reported by a Source and retained with its original order as evidence for Employment Type normalization.
_Avoid_: Employment Type, Other

**Work Arrangement**:
The place or mode in which work is performed, such as on-site, remote, or hybrid, independent from Employment Type.
_Avoid_: Employment Type, working days

**Company Industry Taxonomy**:
The project-owned two-level bilingual classification of modern job-market business sectors used to categorize Canonical Employers with stable identities.
_Avoid_: Role Classification, Source Classification, five-level HSIC census hierarchy, free-text industry list

**Company Industry**:
A governed business-sector concept from the Company Industry Taxonomy assigned to a Canonical Employer from Source Industry Labels or employer-level AI evidence. Assignments are usable immediately without a blocking review queue and remain subject to operator override.
_Avoid_: Job Industry, Source Classification, inferring industry from a job's function

**Source Industry Label**:
An industry label or code reported by an external Source's employer profile and retained as provenance for Company Industry classification.
_Avoid_: Company Industry, job classification

**Recruitment Agency**:
A Canonical Employer whose business is recruiting on behalf of third-party clients rather than hiring directly. Its staffing-sector classification does not propagate to client vacancies, allowing direct employers and agency listings to be filtered separately.
_Avoid_: Direct Employer, client company

**Normalized Monthly Salary**:
A derived monthly salary range projected from a Job's raw salary bounds and explicit pay period (for example, dividing annual pay by twelve) for cross-job comparison without altering the original raw salary evidence.
_Avoid_: Raw salary, currency-converted salary

**Hiring Contact Evidence**:
Structured poster and application-channel metadata—such as author name, headline, profile link, and application call to action—retained from a Social Hiring Post and surfaced alongside any promoted Job.
_Avoid_: Source advertiser profile, inferred recruiter

## Skill taxonomy

**AI Skill Projection**:
The complete Skill result produced within one ordinary AI Enrichment execution for a Job. It classifies retained evidence into governed Skill assignments, Unresolved Skill Evidence, Generic Skill Tags, or rejection without a separate correction pass. Existing operator-authored decisions remain authoritative.
_Avoid_: Skill baseline, second-pass correction, separately corrected Skills

**Skill**:
A governed technical capability accepted into the project's Skill Taxonomy. Only Skills participate in ordinary skill search, recommendations, and analytics.
_Avoid_: Provisional Skill, raw extracted term

**Skill Mention**:
One occurrence of a potential skill extracted from a Job. A Skill Mention is evidence that may resolve to a Skill, Unresolved Skill Evidence, a Generic Skill Tag, or rejection.
_Avoid_: Skill, review item

**Generic Skill Tag**:
A governed non-Skill disposition for a broad activity or workplace concept retained as Skill Mention evidence but excluded from the Skill Taxonomy, ordinary skill assignments, and Skill analytics.
_Avoid_: Skill, rejected mention, provisional Skill

**Unresolved Skill Evidence**:
An unknown technical term retained from one or more Skill Mentions when ordinary AI Enrichment cannot map it to an existing governed Skill. It is non-searchable internal evidence, not a review queue and not authority to create a new Skill.
_Avoid_: Skill Candidate, provisional Skill, review item, governed Skill

**Matched Canonical Skill**:
A Skill attached to a Job after extracted evidence resolves to an active governed Skill. It excludes unresolved candidates, generic tags, and rejected mentions.
_Avoid_: Requested Skill, extracted term, provisional Skill

**Canonical Skill Match Coverage**:
The share of successfully enriched Jobs in a stated population that have at least one Matched Canonical Skill. Jobs awaiting enrichment are outside this denominator rather than treated as failed matches.
_Avoid_: Skill demand coverage, all-jobs Skill coverage

**Canonical Skill Prevalence**:
The share of successfully enriched Jobs in a stated population that have one particular Matched Canonical Skill. Because a Job may have multiple Skills, prevalence values are independent and do not form a 100% composition.
_Avoid_: Skill share, market demand share

**Taxonomy Operator**:
A human using the trusted local product for occasional direct correction when automated classification cannot produce an acceptable result.
_Avoid_: Routine queue reviewer, release publisher

## Operations

**Operations Dashboard**:
The internal operator surface for observing collection, enrichment, and governed Skill health. Its Skill distribution describes the Published Job Corpus and is not labor-market trend analytics.
_Avoid_: Labor market dashboard, market intelligence dashboard

**Dashboard Corpus Snapshot**:
A current operational summary of the retained Jobs in the Published Job Corpus, including source listings that may have expired. It excludes deleted Jobs and does not claim to represent the active labor market.
_Avoid_: Active jobs, current openings, market sample

**Job Intelligence Projection**:
A rebuildable representation derived from preserved Job or Company evidence for classification, governed attributes, search, analytics, or recommendations.
_Avoid_: Core Job data, Published Job Corpus

**Crawl Control Data**:
Operational definitions and records used to configure, dispatch, stage, and observe crawl work. It can be rebuilt without redefining the identity of already published jobs.
_Avoid_: Job data, all crawler data

**Published Job Corpus**:
The accepted job records and attached business enrichment retained for search and analysis after collection.
_Avoid_: Crawl history, staging backlog

**Automation**:
A recurring crawl definition that creates runs on a schedule.
_Avoid_: Scheduled task, cron job

**Archived Automation**:
An Automation retained for history and possible restoration but prohibited from future dispatch.
_Avoid_: Deleted automation, paused automation

**One-off Run**:
A crawl requested for immediate execution without changing an Automation.
_Avoid_: Direct Override, immediate scrape

**Dispatch Plan**:
A short-lived, single-use server-reviewed plan that freezes the exact Resolved Run Scope, execution limits, readiness evidence, and any Backlog Snapshot that a confirmed run will consume.
_Avoid_: UI preview, mutable request payload

**Isolated Crawl Worker**:
One concurrent execution lane within a crawl run that maintains a completely separate session identity—never sharing browser context, cookies, storage, cache, or HTTP connection state with sibling workers.
_Avoid_: Thread, shared-session tab, Detail Run Cap

**Multi-Source Launch**:
An operator-initiated batch action that prepares, confirms, and dispatches independent single-Source Dispatch Plans concurrently without merging their Crawl Scopes or coupling their pause, recovery, or cancellation lifecycles.
_Avoid_: Multi-Source Dispatch Plan, composite crawl, global automation

**Global Browser Worker Budget**:
The hard cross-Source ceiling on concurrent browser-backed Isolated Crawl Workers permitted to run at the same time; HTTP-only sources do not consume it, and excess browser workers wait until capacity frees.
_Avoid_: Per-source concurrency cap, soft warning, worker pool size

**Manual Action Recovery**:
The operator action for a paused Crawl Job (`manual_action_required`). Interactive verification and expired authentication retain their checkpoints indefinitely under Source Verification. A local Helper or browser connection failure has its own recovery guidance. Isolated Crawl Workers keep separate browser profiles.
_Avoid_: Auto-bypass, CAPTCHA solver, permanent active lock

**Source Verification**:
The single active operator alert for a Source. Its original listing and detail runs retain their Dispatch Plans, checkpoints and detail claims after worker exit. A second independently challenged profile requires its own confirmation before work on that profile continues.

**Deferred Schedule**:
The most recent missed scheduled trigger for one automation, Source and crawl phase. After original work drains, an eligible automation can run once with its current configuration. A detail trigger with an empty Backlog Snapshot waits for any pending listing catch-up on the same Source. If the backlog is still empty, the trigger is acknowledged without creating a run. A disabled, deleted or repurposed rule relinquishes its pending trigger.

**Automatic Job Reservation**:
The immutable number of jobs admitted for one automatic enrichment run on a Hong Kong calendar day. The reservation includes items later completed by reuse or left unfinished. Manual Job Enrichment and Company Enrichment remain independent of this item limit.

**Manual Exact Reuse**:
An operator-initiated Job Enrichment run that only accepts pristine Source jobs with an existing, directly generated result for the same posting. It freezes both job identities and their evidence at admission. Changed or missing matches stay outside the completed count. The run never requests generation and never admits more jobs on recovery.
