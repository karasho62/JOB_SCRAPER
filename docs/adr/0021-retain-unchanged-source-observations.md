# Retain an unchanged source observation during collection

Accepted 2026-12-20

## Context

The published Job’s source attribute fingerprint includes the capture times of its classification paths and employment labels. Updating these times alone changes the persisted enrichment input and makes an existing AI result stale. A repeat import can rewrite an unchanged set of labels, paths and employment assignments and consume future enrichment capacity.

## Decision

A collected Job retains the exact observation that established its current attributes when the only differences in the incoming evidence are capture times. After locking the Job, check the current projection. Compare the full incoming payload a second time using the original capture times for each evidence kind and source order. Require all rows and the full original hash to match. Preserve the existing evidence, fingerprints and row identities on a match. The listing completion and source classification observations still record the latest collection.

For Labour Department vacancies, an owned skip-existing detail may confirm the same printed order number on two observations where the portal has issued a different opaque `order` parameter. Require matching employer identity, title, description, printed order and Job facts. Only the known HTTPS job card path with the same list page, reference type, parser mapping and source ID qualifies. Keep each actual URL on its own listing. Use the previously captured URL only on the detached comparison payload, then require the complete original evidence hash. Missing printed numbers, alternate URL shapes and changes to other parameters fall back to ordinary comparison.

Always keep the original incoming data for a changed projection. Changes to paths, labels, ordering, work arrangements, working days, mapping or any other evidence reference invalidate the comparison. Changes to Job fields continue to use the existing enrichment input contract. Explicit repair and rebuild operations retain control of capture times.

## Consequences

A repeat collection can make one additional indexed lookup under the existing lock. The comparison avoids changing the fingerprint format or rewriting historical evidence. The counter `recaptured_evidence_matches` measures successful comparisons. It does not count avoided invoices or imply that the enclosing transaction committed.
