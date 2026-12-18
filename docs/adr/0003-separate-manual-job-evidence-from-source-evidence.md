# Keep Manual Job evidence separate from Source evidence

Status: accepted

Manual Jobs participate in shared Job enrichment through a dedicated Manual evidence adapter, not by adding `manual` to Source Attribute Projection tables or Source Taxonomy identities. Manual Entry is a Job Origin rather than an external Source; keeping the evidence models separate preserves Source-owned classification invariants while one shared enrichment inspection interface supports both origins.

## Considered Options

- Treat Manual Entry as a fourth Source: rejected because it would weaken Source-only database checks, invent Source Classification semantics, and leak fake Source identities into taxonomy mapping and filters.
- Keep Manual Jobs on a private one-record enrichment path: rejected because it duplicates eligibility and processing behavior and prevents unified batch operations.
