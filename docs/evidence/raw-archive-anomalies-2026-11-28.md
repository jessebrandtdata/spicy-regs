# Raw-archive anomaly dispositions — 2026-11-28

This records the ss-q9ir custody review and completed Job 2. Job 2 backed up
7,268 broken symlinks from `~/Work/corpora` to
`scratch/ss-q9ir-pruned-symlinks-20261128.json` before unlinking them. Its
post-unlink scan found 0 remaining within the same maximum depth of 4, excluding
`.git`, `.venv`, and `objects` directories.

The full `spicy_docs.storage.raw_archive verify --root ~/Work/corpora/spicyregs/raw`
pass reported `verified: true` at `2026-11-28T21:05:27.615574+00:00` for
105,191 acquisition receipts, 2,245,675 base records, and 3,806,851 objects,
with 0 pending files and 0 uncommitted objects. The verification covered index
pins, references, paths and stored sizes; it was not a fresh rehash of every
object. Job 2 atomically updated `VERIFIED.json` with that result and these pins:

- `acquisition_receipt_set_sha256`: `7cae7bdd0cf67ea6582b91e61840d8da1ad1fadf8d8e80f1ae906eae9739ea82`
- `verifier_sha256`: `95d8b64033b40eba810b3ccaf93be85aa6e5e1fce79c364b5f37c04cef1b2b50`

| Historical anomaly | Observed custody and disposition |
| --- | --- |
| **Bill-subjects, historical R2 evidence `bbe51099…`** | The historical finding in ss-q9ir is 1,275 manifest members missing from that evidence artifact. Its exact historical member listing was not established here; **1,275 is the historical count, not a new scan**. No matching artifact-prefix records were found in the frozen local file, receipt or provisional-receipt indexes. The current public pointer instead selects bill-subjects artifact `7c28819eccaaaa21469380e8dfa6d633d206213be7aaa835d1c8c27befa1e209`. That is a different generation, not evidence that the historical members were repaired or that underlying publisher originals were lost. Treat the old evidence closure as incomplete; recover only with a verified original manifest and matching member hashes. Do not synthesize missing files or attribute the gap to a particular deletion or copy operation without evidence. |
| **GAO recommendations altered evidence copy** | Historical evidence artifact `027ddd171b7b3e936f5b55f85efc206029478ea2b5ef36545e8662658d92b2a2` lists the 6,726,601-byte member `f854020f6358c76ed737ee5305eaac7da9b7d9e17a2c8c6b02d57b4f7c052c88`; that exact object rehashes in raw. The retained 2026-09-30 `claude-recovery-20260930/gao-recommendations/source-redaction-check.json` names the same digest and 5,414 rows with the director-phone field deliberately empty. This is the redacted evidence derivative, not the publisher original. The independently retained CSV `0bca0a8d9c463d9b0010fbe807ab5950dab33775b474d5ad03ba4fe6cab15fee` rehashes to its own 6,771,912-byte address and is pinned by the original download's successful request log; never substitute one digest for the other. Preserve the derivative as evidence, exclude it from original-only selection. |
| **2026-10-26 executive-order evidence import** | The consolidation imported evidence artifact `994a0846f97f3f0dea7f482d6cd363fc562d35c5b077d3aa20436e54a217d746`. The frozen provisional index shows 239 entries marked `source-body` for that artifact; the retained, hash-verified journal `9630d5aa74c496fca71ae4f862abe0e142057a647984b956ed6aabe6b15c96fe` is separate from those bodies. A digest-set comparison matched all 239 indexed entries to the journal's build-written `executive-order-body-result` events, and zero to its 239 `executive-order-body` capture digests. The sampled derivative `031458967059d664c7153aab49a4aabdc2e0e1ed97dbbcd59ee97dc4f30f3425` rehashes at 1,111 bytes; the separately recorded publisher capture `00aa263dd90b4b4041a8020e26ff607c914f89c6338b894f7620717e1910647e` rehashes at 7,848 bytes. Keep the actual bytes and journal; treat build-written outputs as derivatives and use only positive original provenance for replay. Do not delete or re-label whole families based on this one import. |
| **CourtListener future filed date** | A read against published clusters generation `d493453869157cf37ef8eb6cf6d75b04c2357034f8732ef807145d29c28d3ce2` returned exactly one row with literal `2109-09-06`: cluster `10929933`, court `superctguam`, `date_filed_is_approximate=false`. The held October cluster Parquet independently returns the same cluster, literal, and court, with docket `73621005`. This is a source-literal date anomaly, not an inferred true filing date or evidence of corrupted archive bytes. Preserve the literal and flag it for chronological summaries; do not silently substitute 2019 or change raw custody. |
| **Expired SAM download tokens in historical journals** | These are time-limited request locators, not object identity or valid replay credentials. The retained, token-bearing historical journal `4ccf267fa3bf577e8b3a89ce087853fb89dc2f19bd740fceef4acfb762f31ac3` (30,720 bytes) and refused-request receipt `a50b165c82a8f27a9f2af3e908d4c0e56d85b4b5916eba3577f5d8df0a9ebc9a` (1,431 bytes) rehash to their addresses. The separate retained 2026c publisher download `47e99ca002a00a3422e493161de28a61fe0ecff47cbf12d0a2244c21d4e4f694` rehashes at 71,499,075 bytes and contains gzip wire bytes. The refusal is not a successful capture, and token expiry is not missing bytes for held objects. Replay by digest; omit query credentials from new exported metadata and use the approved workflow for genuinely missing captures. No historical token was retried. |

## Queued, not performed

All 20 owner-approved fake/placeholder receipt paths in the 2026-10-31
`fake-receipts-list.txt` still exist. The review receipt
`cb8ab84a77c204d6db40411070dbeb5e6c3de223f7e06455bd0ee4b0204d91a3`
(1,837 bytes) and the 12-byte object
`ed41915c09594a9cfbd60c7094cde97444d46c73277d2d84947f73edfc251742`
also rehash at their exact addresses. Removal of all these items and the
disposal receipt remain queued for the **next necessary shared raw-catalog
rebuild**. Do not trigger a rebuild for this alone or remove them outside the
coordinated rebuild. Job 2 verified inventory; it did not dispose of these items.
