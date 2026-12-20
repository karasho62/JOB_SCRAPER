# Retain an unchanged source observation during collection

Accepted 2026-12-20

## Context

The published Job’s source attribute fingerprint includes the capture times of its classification paths and employment labels. Updating these times alone changes the persisted enrichment input and makes an existing AI result stale. A repeat import can rewrite an unchanged set of labels, paths and employment assignments and consume future enrichment capacity.

## Decision

A collected Job retains the exact observation that established its current attributes when the only differences in the incoming evidence are capture times. After locking the Job, check the current projection. Compare the full incoming payload a second time using the original capture times for each evidence kind and source order. Require all rows and the full original hash to match. Preserve the existing evidence, fingerprints and row identities on a match. The listing completion and source classification observations still record the latest collection.

Always keep the original incoming data for a changed projection. Changes to paths, labels, ordering, work arrangements, working days, mapping or evidence references invalidate the comparison. Changes to Job fields continue to use the existing enrichment input contract. Explicit repair and rebuild operations retain control of capture times.

## Consequences

A repeat collection can make one additional indexed lookup under the existing lock. The comparison avoids changing the fingerprint format or rewriting historical evidence. The counter `recaptured_evidence_matches` measures successful comparisons. It does not count avoided invoices or imply that the enclosing transaction committed.
