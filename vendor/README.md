# Source reader wheels

Only the wheels `pyproject.toml` pins are kept here. A superseded wheel is deleted when its
successor is adopted (as `0.67.0` and `0.67.1` were at `0.68.0`). Entries below that call a wheel
"retained" describe the tree when they were written. To get a deleted wheel back,
`git log --diff-filter=D --format=%H -- vendor/<wheel>` names the commit that deleted it and
`git show <that commit>^:vendor/<wheel>` prints the bytes from its parent. `uv sync --frozen` holds
the pinned wheel to the hash in `uv.lock`; `tests/test_reader_wheel.py` holds its receipt to the wheel.

A wheel's receipt (`spicy_docs-<version>.json`) records its SHA-256 and the SpicyDocs commit it was
built from, and stays after the wheel goes. These 24 deleted wheels never had a receipt of that
name, so their digests are recorded here, hashed from the bytes at `000770ea`:

| Deleted wheel | SHA-256 | Bytes |
|---|---|---|
| `spicy_docs-0.53.0+scorecards.12167de41395-py3-none-any.whl` | `9ad1c08dddacca9346bb50ad62ae18cb3c5f497c1ed2f1d5a7b4cbc5f5396ee4` | 2,070,814 |
| `spicy_docs-0.53.0+scorecards.2d71c102b53e-py3-none-any.whl` | `33eedc1697ea5525a4f8e2463e908ccdc0802c17423fb2c644f15a461c247a5f` | 1,949,041 |
| `spicy_docs-0.53.0+scorecards.5e973eeabe60-py3-none-any.whl` | `1cbd8ee4f72c7f852e97f097813e01b8c8e22a9ca7b45013a3e1792dc7600fce` | 1,865,476 |
| `spicy_docs-0.53.0+scorecards.76fcb2d7a34c-py3-none-any.whl` | `a9e3532776b7818af8f55003dc895e1fed85616431aad860bf60a6b99c7eff4e` | 2,028,006 |
| `spicy_docs-0.53.0+scorecards.9916a2fc8473-py3-none-any.whl` | `e0123d4e093354d8c0781fd0a5cbdef700c01c89198692d205505388d2778f51` | 1,859,541 |
| `spicy_docs-0.53.0+scorecards.a58105418881-py3-none-any.whl` | `c7fb1097ebd06f59379ab92b8d1a0e0ea5b29a419233d1c48d75bc1bd3109983` | 2,102,024 |
| `spicy_docs-0.53.0+scorecards.fd38daf2d185-py3-none-any.whl` | `2caf2fc1cd4201bf57b0c772339a0b8837e2fd92702acee8ccbe3ea65e92337e` | 1,860,445 |
| `spicy_docs-0.53.0+scorecards.ff2797d34976-py3-none-any.whl` | `6dfd4cbb27df6dde64c785a60da065e6fd2fb2b0290a8fa34f1d0a3f6a9e2614` | 2,170,532 |
| `spicy_docs-0.54.0+chaos.a1b91ce28a2a-py3-none-any.whl` | `4ec97919319016d128b28b4d95db0ec795a6465c468b061ff6e9b7c80bd4ef08` | 1,865,157 |
| `spicy_docs-0.54.0+etl.cf9f88e8c4b7-py3-none-any.whl` | `5378139ed6ca03e75d8718cdccdea5fa5691d7ba5bc737e4bf6ffbd2f7cdfff7` | 2,273,559 |
| `spicy_docs-0.54.0+scorecards.0a04bc543988-py3-none-any.whl` | `12a64a15b02b323f5b933351c09206a67123c570a8ad88a220d1a9b3f323f66f` | 2,279,675 |
| `spicy_docs-0.54.0+scorecards.0bee5afcac95-py3-none-any.whl` | `acfead5a41fc1313c59e54063925a2430404b60bb7b78b568efee6c09ce56134` | 2,360,921 |
| `spicy_docs-0.54.0+scorecards.1a2bc6409221-py3-none-any.whl` | `8d9ab06ef48f20e4359a34299e93d20285a3feec033e4dba526e8d6c37b2cc23` | 2,291,352 |
| `spicy_docs-0.54.0+scorecards.9ea43ea7845d-py3-none-any.whl` | `670d168db3ca15609485e363f2179a3fa6ad73572b4aadd4245e01d11c421168` | 1,934,729 |
| `spicy_docs-0.54.0+scorecards.d42c3140cd83-py3-none-any.whl` | `7171c7c821668a4d72c0f9f331a90b51860b3224d2587c675cf2bf5170887198` | 2,337,042 |
| `spicy_docs-0.54.0+scorecards.dee48d34213a-py3-none-any.whl` | `b8313f3c8c7cde81c701ce79cc83f007ec748f8a240bfa0b3cbdc69ee2202c0e` | 2,376,708 |
| `spicy_docs-0.54.0+scorecards.e62a5197f70b-py3-none-any.whl` | `73a3ac78db94a46dc5bc3440f887ef8fc952d4b9ea62cbf239b4d844fa83dd2e` | 2,253,980 |
| `spicy_docs-0.56.0+scorecards.7aed167baa10-py3-none-any.whl` | `18834bee6645061301bd3532d51fa049fa5b455ac6aa9472040d2f7f0f125bf4` | 2,441,853 |
| `spicy_docs-0.56.0+scorecards.8253a8a31276-py3-none-any.whl` | `0af5441084e70d266e6baa6dc719f66c895c2a27f7508fef76f0472fc45864d9` | 2,431,016 |
| `spicy_docs-0.56.0+scorecards.ef0b64b3121f-py3-none-any.whl` | `d773a2cda22200ee6d49eb24b41c52964085396cde4adea17b25287047d0dc0c` | 2,411,018 |
| `spicy_docs-0.56.0-py3-none-any.whl` | `36d28dc6e3255224eed395cfa9dd097fc13872aa53c1625551d78ba71010a144` | 2,415,227 |
| `spicy_docs-0.57.0-py3-none-any.whl` | `4efc149a18f2222e53dee8e7588cc59fdbd33cadb9a9fcf1851e51329def1dc2` | 2,478,280 |
| `spicy_docs-0.63.0-py3-none-any.whl` | `7e5786e93d2bd8dc9773313b6b4dcc5f8d96513da02de734f9011097b44d82e4` | 2,587,129 |
| `spicy_docs-0.64.0-py3-none-any.whl` | `fbe34056c040b624c00b38117eb57f8b945e9ce5d188ec59de46454e2141ff0e` | 2,613,712 |

- **Current reader provider** `spicy_docs-0.85.0+readers.20261207.1` (paired with `spicy_docs_citations-1.2.3+ss.kew8.20261207.1`, `sha256:74d716bb...`) is built deterministically (`SOURCE_DATE_EPOCH=1700000000`) from `spicy-docs` `codex/ss-kew8-citation-parser` commit `168d8eec` (tree `60e9c773...`). It preserves the shared unpaginated DOCX, DOC, and RTF reader (`#104`) and adds the `ss-kew8` citation parser, enacted names, bill context, `source_segments`, and annual CFR parenthesized section join (`26-1.401(k)-1`). The reader wheel SHA-256 is `7210324ec541eea48f50a251851d56e4d6e4db7b2b545b2be666d1f3b5c1cd93`. [Reader receipt](spicy_docs-0.85.0+readers.20261207.1.json) · [Citations receipt](spicy_docs_citations-1.2.3+ss.kew8.20261207.1.json)

- **Prior reader provider** `spicy_docs-0.85.0+word.20261205.2` enables the shared unpaginated DOCX, DOC, and RTF reader in the Regulations.gov attachment backfill. The wheel SHA-256 is `557fb2fe92f3b7c81ec5dd74ec7490f437aaf0ca8f74b724f791a9792524d905`. [Build receipt](spicy_docs-0.85.0+word.20261205.2.json)

- **Prior reader provider** `spicy_docs-0.85.0+readers.20261203.5` (paired with `spicy_docs_citations-1.2.3-py3-none-any.whl`, `sha256:c43bff00...`, unchanged from `.4`) is built offline (`sha256:f8521e9b...`) from `spicy-docs` `fork/main` commit `223f0999`. It adds spicy-docs#103 (GPO `BGsddV01` bold minus mapped to hyphen-minus; body-text derivation `007`, with htm/xml/uslm/txt reading as `006`) atop `.4` (`28d74f90`: `spicy-docs-citations==1.2.3` `ss-h2fh`, `ss-paxv`, `ss-balb`, `ss-3u95`). CRPT/CHRG rule versions carry `text=007`, so PDF bodies re-read on their next rollup. Paired RefSpec wheel `refspec-0.1.0.dev31` (`sha256:56d1cf48...`) is built from RefSpec `60983de0`.

- **Optional DDK catalog bridge wheel** `data_design_kit-0.2.0-py3-none-any.whl` is built
  deterministically (`SOURCE_DATE_EPOCH=1700000000`) from `data-design-kit` commit
  `7ac376b7177cf9ea39ba0afbd2c8ba9d3f21e95c` (tree `02cdca06ef6fb16e55b1afea85b191c9e4133b17`,
  `sha256:90e58165fb4a9e36544cec09ce0b3d2739b24e339f54cc9979433f722ba9f120`,
  631,571 bytes). Pinned only under the optional `ddk-bridge` extra and dependency group so base
  CLI/MCP installs and `source-readers` remain untouched.

- **Selected OGE Integrity 278e & expanded public executive-disclosures reader provider** `spicy_docs-0.85.0+readers.20261128.8` is built from
  `28efde34b85e2366a8423c73f3245ddea098721d` (tree `b3661e1167f3401afa93b43159d58a7c83d000bc`,
  `mikewolfd/spicy-docs#69` on `fork/main`). It adds deterministic OGE Integrity Form 278e Part 2
  grid parsing with full page-width region checks and numbered asset/income value-note retention
  while preserving fail-closed refusals (`ss-rhsd`). Two clean `git archive` builds are
  byte-identical (`sha256:a38ddc51...`). See [the receipt](spicy_docs-0.85.0+readers.20261128.8.json)
  for source, wheel and RECORD identity. The superseded `.20261128.6` wheel is recoverable from
  this adoption commit's parent; its receipt remains.

- **Prior IRS 990 2019–2020 legacy-alias reader provider** `spicy_docs-0.85.0+readers.20261128.6` is built from
  `65e7f5af262c1c47d4b40777e9db3c84786e18dd` (tree `b3ec50b5655051f80ff912df019e20a07950b85b`,
  `mikewolfd/spicy-docs#66` and `#67` on `fork/main`). It adds reviewed 2019–2020 IRS TEOS legacy
  index return-type alias translation (`990O` → `990`, `990EO` → `990EZ`, `990PR` → `990PF`) via
  `canonical_index_return_type(..., submission_year=)` strictly gated on `2019` and `2020` while
  preserving verbatim raw `native_index["RETURN_TYPE"]` (`ss-umeo`). Two clean `git archive` builds
  are byte-identical (`sha256:8490681c...`). See [the receipt](spicy_docs-0.85.0+readers.20261128.6.json)
  for source, wheel and RECORD identity. The superseded `.20261128.5` wheel is recoverable from this
  adoption commit's parent; its receipt remains.

- **Prior Mirrulations reader provider** `spicy_docs-0.85.0+readers.20261128.5` is built from
  `7c32bdb4f0f88232419d0152ea50c1a4ba42e872` (tree `9ec0a1a45fddae1f98c248dbef551e27510c8184`,
  `mikewolfd/spicy-docs#65`), including the `#64` reader changes (ss-zznj / ss-r8rf A) and the
  exact Rulespec Artifacts 1.1.3 pin. The Mirrulations reader exposes the exact GET body on JSON
  records and derived-text attachments. See [the receipt](spicy_docs-0.85.0+readers.20261128.5.json)
  for source, wheel and RECORD identity. The superseded .20261128.3 wheel is recoverable from
  this adoption commit's parent; its receipt remains.

- **Prior Deflate64 IRS 990 & multi-part OGE 278e reader provider** `spicy_docs-0.85.0+readers.20261128.3` is built from
  `703c56c9804a95ee4a3e8386043974a3d9c5b594` (tree `e4f93d9a2a791e6814ea9f3423bddb3737ecde8c`,
  `mikewolfd/spicy-docs#62` and `mikewolfd/spicy-docs#63` on `fork/main`). It adds fail-closed streaming
  PKZIP method-9 (Deflate64 / Enhanced Deflate) ZIP support via `inflate64>=1.0.4` for May 2026+ IRS TEOS
  archives (`ss-umeo`) plus multi-part OGE Form 278e extraction (Parts 2/5/6/7 + Endnotes), cover reader,
  and Route A/B acquirer (`ss-rhsd`) atop `.20261128.2` (with wheel metadata version bumped to
  `0.85.0+readers.20261128.3` in clean `git archive` staging). Two clean `git archive` builds are byte-identical
  (`sha256:b348259b...`).
  See [the receipt](spicy_docs-0.85.0+readers.20261128.3.json) for source, wheel and RECORD identity.
  The superseded `.20261128.2` wheel is recoverable from this adoption commit's parent;
  its receipt remains.

- **Prior IRS Form 990 streaming reader provider** `spicy_docs-0.85.0+readers.20261128.2` is built from
  `96e6a824675d1e58fe36980f22df96db0ec44d45` (tree `83a9d62b6cc631e3dba0815a8a439e36d04022ca`,
  `mikewolfd/spicy-docs#61` on `fork/main`). It adds the single-pass Expat streaming IRS Form 990
  reader (`scan_form990_return`, `iter_archive_returns`, `load_index_map`, `parse_downloads_page`),
  expanded multi-GB TEOS archive/index bounds and 2019–2026 URL patterns, explicit `990T` and
  `redacted_fewer` `documentCnt` handling, and complete archive disposition accounting (`ss-umeo`)
  atop `.20261128.1` (with wheel metadata version bumped to `0.85.0+readers.20261128.2` in clean
  `git archive` staging). Two clean `git archive` builds are byte-identical (`sha256:e58cdf47...`).
  See [the receipt](spicy_docs-0.85.0+readers.20261128.2.json) for source, wheel and RECORD identity.
  The superseded `.20261128.1` wheel is recoverable from this adoption commit's parent;
  its receipt remains.

- **Prior House disbursements date-adjudication provider** `spicy_docs-0.85.0+readers.20261128.1` is built from
  `72ec8253a1c71752c391caa0f118c38452fef671` (tree `64498e5a39fdf222ca85a24e0191c005381a29eb`,
  `mikewolfd/spicy-docs#60` on `fork/main`). It applies the independently adjudicated `ss-9uvk`
  House CSV disbursement date rules (6 promoted `high`-confidence corrections across Pingree,
  Huizenga, Vasquez, Waltz, McCaul, and Frankel; 2 structured unapplied `moderate` proposals for
  Delgado and Maloney; and the Farenthold `date_reviews` prose refresh) atop `.20261127.7`. Two
  clean `git archive` builds are byte-identical (`sha256:fe98d265...`).
  See [the receipt](spicy_docs-0.85.0+readers.20261128.1.json) for source, wheel and RECORD identity.
  The superseded `.20261127.7` wheel is recoverable from this adoption commit's parent;
  its receipt remains.

- **Prior Senate PTR reader provider** `spicy_docs-0.85.0+readers.20261127.7` is built from
  `b66be93001801226705f174683ec9256750ca518` (tree `50962df1fb7ec7a0ee07148c85273ef7e83202b1`,
  `mikewolfd/spicy-docs#59` on `fork/main`). It handles the two authentic 2025 Senate eFD publisher
  formats observed across all 146 electronic PTRs (`ss-iw09`): strictly directional `+1 day`
  evening UTC-vs-US/Eastern listing-title date offsets and Former Senator role parentheticals
  (e.g. Carper `f9489b59`), atop `.20261127.6`. Two clean `git archive` builds are byte-identical
  (`sha256:a423b527...`).
  See [the receipt](spicy_docs-0.85.0+readers.20261127.7.json) for source, wheel and RECORD identity.
  The superseded `.20261127.6` wheel is recoverable from this adoption commit's parent;
  its receipt remains.

- **Prior CBO PDF-only reader provider** `spicy_docs-0.85.0+readers.20261127.6` is built from
  `de0cbb34143942ed9d0f0f6d736b9c4ecc7a9181` (tree `26d851eda87565229f567907ba68cdc05dc2f6b7`,
  `mikewolfd/spicy-docs#58` on `fork/main`). It adds `FEED_CONTENT_CORROBORATED_RULE` and
  `identity_from_feed_pdf` for PDF-only CBO cost cards (`ss-938z`), optional `generation` passthrough on
  `structured_pdf_reader`, explicit schema grounding in `CBO_ESTIMATE_CARD`, and the 241-pair /
  5-PDF-only Gemini parity record on top of `.20261127.5`. Two clean `git archive` builds are
  byte-identical (`sha256:f0e6a451...`).
  See [the receipt](spicy_docs-0.85.0+readers.20261127.6.json) for source, wheel and RECORD identity.
  The superseded `.20261127.5` wheel is recoverable from this adoption commit's parent;
  its receipt remains.

- **Prior Wave 2 reader provider** `spicy_docs-0.85.0+readers.20261127.5` is built from
  `6d82ca7f945323d5030e5a951aeac87d27839e94` (tree `59fb1aea906cc5b352ca51cc8afb629c6908fa99`,
  `mikewolfd/spicy-docs#57` on `fork/main`). It combines readable-text citation spans and
  `STATUTE-*.xml` native references (`ss-tdf4`, `#53` / `.20261127.4`), verified ZIP spool reuse in
  FEC agency-document parsing (`ss-6fuk`, `#55`), and the reviewed multi-cycle 2016–2024 FEC Federal
  Elections workbook reader (`ss-kmso`, `#56`) on top of `.20261127.3`.
  See [the receipt](spicy_docs-0.85.0+readers.20261127.5.json) for source, wheel and RECORD identity.
  The superseded `.20261127.3` wheel is recoverable from this adoption commit's parent;
  its receipt remains.

- **Prior combined CBO + Wave 1 reader provider** `spicy_docs-0.85.0+readers.20261127.3` is built from
  `481c6cac8ca0cc1f6e68f958fb6280f34b63c6cd` (tree `6a3bbbe7a252ea8fa046cc06ed79d8a7abc4495b`,
  `mikewolfd/spicy-docs#52` on `fork/main`). It combines `spicy_docs.sources.cbo_data` (`US-CBO/cbo-data`),
  `spicy_docs.sources.cbo_eval_projections` (`US-CBO/eval-projections`), CBO/JCT route research docs, and
  all Wave 1 reader/schema updates merged on `spicy-docs` `fork/main` (including `#51` `.20261127.2`).
  See [the receipt](spicy_docs-0.85.0+readers.20261127.3.json) for source, wheel and RECORD identity.
  The superseded `.20261125.3` wheel is recoverable from this adoption commit's parent;
  its receipt remains.

- **Prior OIRA + Wave B reader provider** `spicy_docs-0.85.0+readers.20261125.3` is built from
  `bd96a61f29ac560d7d7593b4dc0c45d7bcb30a13` (tree `5969590149ebead191731c99c1bd22a80e186af3`,
  `mikewolfd/spicy-docs#43` on `fork/main`). It adds `spicy_docs.sources.oira` for RegInfo.gov EO
  12866 bulk XML reviews and meetings with raw-byte capture hooks, dynamic flags, Cp1252/double-entity
  decoding, and strict XML/error-page validation on top of `.20261125.2`.
  See [the receipt](spicy_docs-0.85.0+readers.20261125.3.json) for source, wheel and RECORD identity.
  The superseded `.20261125.2` wheel is recoverable from this adoption commit's parent;
  its receipt remains.

- **Prior Wave B hardened reader provider** `spicy_docs-0.85.0+readers.20261125.2` is built from
  `fd122f600bf4b1b0d050b311e44003ac8a1204c3` (tree `923a5f3e757c7a97f7f68c2b170e8c91e7c226e0`). It
  hardens `spicy_docs.sources.irs_527` streaming transport retries, `ZYTE_SESSION` rung retries, and
  Senate eFD agreement refusals on top of `.20261125.1`.
  See [the receipt](spicy_docs-0.85.0+readers.20261125.2.json) for source, wheel and RECORD identity.
  The superseded `.20261125.1` wheel is recoverable from this adoption commit's parent;
  its receipt remains.

- **Prior Wave B batched reader provider** `spicy_docs-0.85.0+readers.20261125.1` is built from
  `bff71cc04c450012d5c907002e8d04e837a2c7fc` (tree `b918534c253cd640815538d5451f30015d33acee`). It
  adds `spicy_docs.sources.irs_527`, nationwide and congressional-district Census ACS profiles,
  Congress sessions and party divisions, streaming SEC EDGAR bulk ZIP readers, and multi-year
  House disclosure index/PTR batch support.
  See [the receipt](spicy_docs-0.85.0+readers.20261125.1.json) for source, wheel and RECORD identity.
  The superseded `.20261124.2` wheel is recoverable from this adoption commit's parent;
  its receipt remains.

- **Prior OLRC static Table III & Live reader provider** `spicy_docs-0.85.0+readers.20261124.2` is built from
  `1a2c3fafe481a1095a546037339b2172c50a0576` on `fork/main` (PRs #35, #36, #37). It adds
  `table3_lookup.json.gz` and static `.html` Table III act page support (`acquire_table3_lookup` /
  `acquire_table3_act(..., static=True)`), plus `live.yml` credential guards and fixture updates.
  See [the receipt](spicy_docs-0.85.0+readers.20261124.2.json) for source, wheel and RECORD identity.
  The superseded `.20261124.1` wheel is recoverable from this adoption commit's parent;
  its receipt remains.

- **Prior T06 OLRC link reader provider** `spicy_docs-0.85.0+readers.20261124.1` is built from
  `32c095212ad507d34bf2e466ad75a62432d423c5` on `fork/main` (`462bcb11`). It updates OLRC
  classification `_STAT_LINK` regex matching for `target="_blank"` and `.html?`/`.htm?` links
  without hiding Table III `table3-xml-bulk.zip` 404 refusals (`ss-uzaf`).
  See [the receipt](spicy_docs-0.85.0+readers.20261124.1.json) for source, wheel and RECORD identity.
  The superseded `.20261114.2` wheel is recoverable from this adoption commit's parent;
  its receipt remains.

- **Prior hearing provider** `spicy_docs-0.85.0+readers.20261114.2` is built from
  `bbdbe15b8648f7ec304dd336b87f9403d0c689e9`. It appends exact-rendition transcript text,
  independently dated Congress.gov detail evidence and all native MODS event IDs.
  A dated meeting join requires corroboration in that hearing's retained MODS.
  See [the receipt](spicy_docs-0.85.0+readers.20261114.2.json) for source, wheel and RECORD identity.
  The wheel uses the declared PEP 517 backend (uv 0.11.33); one clean-source build
  is recorded. Local hearing qualification and remaining source gaps are recorded
  on ss-d4q2 and the hearing milestone in ss-wxrf. Public `0.86` remains reserved.
  The superseded `.20261114.1` wheel is recoverable from this adoption commit's parent;
  its receipt remains.

- **Prior local integration provider** `spicy_docs-0.85.0+readers.20261113.5`
  is built from `5961c4f05d765be9bb6956402ac731075e674eb4`. It adds reviewed historical
  archive/Senate fallback readers, bill context and older bill child reads, GovInfo
  preservation/native budget evidence, and comment attachment metadata. Source inputs,
  intermediate records and actual outputs received bounded direct data reviews recorded
  on ss-uoid, ss-eskm, ss-zzij, ss-88ii, ss-0x5o, ss-v9y6, ss-flsg and ss-348x.
  Clean-tree and independent Git-archive builds are byte-identical; package sources,
  installed files and RECORD hashes match. See [the receipt](spicy_docs-0.85.0+readers.20261113.5.json).
  This is local adoption. Remaining source coverage, historical fills and hosted acceptance
  stay with those tickets; public `0.86` remains reserved. Focused installed-wheel checks
  qualify this receiving change; the full repository gates remain subject to the host's
  resource reserve. Native uv 0.13.7 emits the existing backend-bound warning for
  `uv_build<0.12`; this integration leaves that dependency bound unchanged.
  The superseded `.4` wheel is recoverable from this commit's parent; its receipt remains.

- **Prior combined local integration provider** `spicy_docs-0.85.0+readers.20261113.4`
  is built from `f83eead7274cc9102de036a15d7d310e809f9d11`. It adds the independently reviewed CBO
  primary-document link selection and native PDF layout corrections to the prior `.3` provider.
  Its full SpicyDocs gate passed at that exact source. Clean-worktree and independent
  Git-archive wheels are byte-identical; source members and RECORD hashes are verified.
  See [the receipt](spicy_docs-0.85.0+readers.20261113.4.json). This is local package adoption,
  not public release or acceptance of incomplete source populations. Public `0.86` remains reserved.
  The superseded `.3` wheel is recoverable from this adoption commit's parent;
  its receipt, `.3` build evidence and earlier `.2` integration evidence remain.

- **Prior combined local integration provider** `spicy_docs-0.85.0+readers.20261113.3`
  is built from `4b86983c1a71889c3b659096c84079edfa794e3c`, combining the independently reviewed
  reader repairs and source lanes. The full SpicyDocs gate passed at that exact source.
  Clean-worktree and independent Git-archive builds are byte-identical; all package sources
  and wheel RECORD hashes match. See [the receipt](spicy_docs-0.85.0+readers.20261113.3.json).
  This is local package adoption, not public release or acceptance of incomplete source populations.
  The reserved public `0.86` attachment release is untouched. The superseded `.2` wheel remains
  recoverable from the adoption commit's parent; its receipt and frozen reader integration branch remain.

- **Prior local integration provider** `spicy_docs-0.85.0+readers.20261113.2`
  is built from `837143fd864e56db24b840dd3b1ba78f015ca96f`. Its reader implementation is the independently reviewed
  `e247fc9b` candidate plus the independently reviewed `3ccb64d4` CFR spelling fix;
  the final integration commit changes only version and lock metadata.
  It adopts the OLRC route, markup normalization and XML evidence fixes and exports
  source-owned rendition equivalence. The public `0.86` attachment release is not
  consumed. Built twice from the clean worktree and a Git archive, byte-identical;
  see [the receipt](spicy_docs-0.85.0+readers.20261113.2.json). No public upload occurred.
- **Earlier provider** `spicy_docs-0.85.0` (ss-mbia, ss-i1gm, ss-348x). `members` appends
  `name_middle`, `name_suffix` and `name_official_full`, the legislators crosswalk's own name parts;
  `congress_subjects.INPUT_COLUMNS` classifies them and `members` moves to `congress-subjects/2`, whose
  ledger entry carries `/1` rows. On the two pinned roster files all 12,770 rows read, the 22 earlier
  columns are unchanged and each new column equals its source key. A presidential FRDOC marker split
  across `FRDOC` and `FILED` is read in the three shapes ten refused executive orders serve. A comment's
  attachment entry ends with `attachment_id`, which the comments struct already holds;
  `comment_fields_write.downloadable_attachments` takes it back out. Built from spicy-docs `14143003`
  (main `9597e195`, same tree), twice, byte-identical. See [the build receipt](spicy_docs-0.85.0.json).
- **Earlier provider** `spicy_docs-0.84.0` leaves script, CSS, `<noscript>` and `<template>` content out
  of an HTML body's text and breaks the line where a block element would glue two texts (ss-uxon). Its
  `BODY_TEXT_DERIVATION_VERSION` is `004`. Only the `htm` branch changed, so a held print read from PDF is
  not read again: `transforms/build_print_citations.DERIVATION_READS_AS` records that `004` reads `pdf`,
  `xml`, `uslm` and `txt` as `003`. An `htm` body reads the same only when it is one `<pre>` with nothing
  in those four elements; all 837 `htm` bodies the live hearing transcripts and committee reports hold
  have that shape and derive the same text under both wheels. Built from spicy-docs main `12baaaa0`,
  twice, byte-identical. See [the build receipt](spicy_docs-0.84.0.json), which states the measurements.
- **Earlier provider** `spicy_docs-0.83.0` reads a GovInfo HTML body whose literal, never-closed
  `<bullet>` tags outnumber the generic depth of 256 (CRPT-112hrpt747, CRPT-118hrpt963): the HTML
  reader matches end tags in linear time and the body reader bounds depth by its event bound. A
  package MODS that states its parts in a shape the reader refuses raises `GovInfoPartsRefusedError`,
  which the committee-reports rollup records as `refused_final` (CRPT-119hrpt853). Built on 0.82.0
  (owner decision 2026-11-09). See [the build receipt](spicy_docs-0.83.0.json).
- **Earlier provider** `spicy_docs-0.82.0` fixes the Congressional Directory reader (ss-d2ma); see
  [its build receipt](spicy_docs-0.82.0.json).
- **Earlier provider** `spicy_docs-0.81.0` adds an opt-in browser-session rung to the shared
  walled-fetch ladder (owner decision 2026-11-08): Zyte's browser opens a page on the target's
  origin, fetches the target same-origin, and the rung returns the network-captured raw response,
  never the rendered page. `capture_walled(..., session_rung=True)` enables it; on 2026-11-09 it
  served the Senate committee file byte-identical to a desktop browser's fetch. See
  [the build receipt](spicy_docs-0.81.0.json).
- **Earlier provider** `spicy_docs-0.80.0` makes the shared walled-fetch ladder try its next rung
  when a rung answers 2xx with an error, wall or interstitial page (owner decision 2026-11-08), and
  makes `spicy_docs.reading.error_pages` the one error-page classifier, which `content_checks.sniff`
  and the FEC context failed-page titles now use. It is built from spicy-docs main, so it also
  carries the fork-main OCR and extraction commits (owner decision 2026-11-08). See
  [the build receipt](spicy_docs-0.80.0.json).
- **Earlier provider** `spicy_docs-0.79.0` adds the Congressional Directory roster reader
  (`sources/govinfo/directory_rosters.py`), CDIR package-metadata acquisition, six
  `committee_assignments` columns, `committee_directory_entries` and archived chamber files (ss-ehci). It is built on 0.78.0's source, without the later fork-main OCR commits.
  See [the build receipt](spicy_docs-0.79.0.json).
- **Earlier provider** `spicy_docs-0.68.4` adds GovInfo modification dates to
  the existing budget, report-part and hearing-link identities. The matching
  consumer preserves dated revisions and selects current rows explicitly.
  It retains the qualified reader behavior below. See
  [the build receipt](spicy_docs-0.68.4.json) and
  [the revision rules](../docs/govinfo-revisions.md).
- **Previous provider** `spicy_docs-0.68.3` counts FCC filings from the
  documented query-wide `total` response header. It retains that header for
  replay and preserves absent or null flags without inventing a false value.
  It includes the dated CRS revisions below. See [the build receipt](spicy_docs-0.68.3.json).
- **Previous provider** `spicy_docs-0.68.2+crsrevisions.1` adds `update_date`
  to the existing CRS summary key so later revisions retain earlier rows.
  Its product changes are limited to the summary schema and family admission.
  See [the build receipt](spicy_docs-0.68.2+crsrevisions.1.json).
- **Previous provider** `spicy_docs-0.68.2` comes from
  `d3cdb4842ed535df0e4667e3272b28ffa900bb52`. It includes the reviewed CBO
  paragraph handling, roster code joins and Federal Register body receipt
  bytes. See [the build receipt](spicy_docs-0.68.2.json).
- **Previous release** `spicy_docs-0.68.1` comes from
  `65ba61939cc57572b5ed11dcc4b0c42143c2b9cd`. Its product files equal the
  independently qualified `0.68.0+rawguard.1` wheel byte for byte.
  See [the build receipt](spicy_docs-0.68.1.json).

`uv sync --frozen` installs these through the default `source-readers` group.
The optional `source-readers` extra enables the same readers for package installs;
its wheels must be supplied explicitly until they are published in a registry.
Base CLI and MCP installs do not require them.

- **Local reconciliation candidate** `spicy_docs-0.68.0+rawguard.1` includes
  the empty-setting archive guard. The private dependency pin is intended
  for installed validation. See its [build receipt](spicy_docs-0.68.0+rawguard.1.json).
- **Retained release candidate** `spicy_docs-0.68.0`. Built from local SpicyDocs `7d140262`
  (tag `v0.68.0`); SHA-256
  `b9dcfaaa86cb9ee756c3269f83029eb3d41ecb846cef1d269ad4863d052893db`
  ([package receipt](spicy_docs-0.68.0.json); two builds from clean archives are
  byte-identical). It ports `CentralRawArchiveStore` (`storage/raw_archive.py`,
  including `put_stream` and `receipt_keys` selection in
  `iter_acquisition_receipts`) and the `Path | SourceNativeBlobStore` refusal
  store API (`reading/refusals.py`) onto `main` (ss-z50t), bounds
  `verify_archive` memory to one packed entry per original (ss-zznj), refuses
  the shared raw archive root under pytest unless `SPICYGOV_RAW_ROOT` is set
  (ss-m5bh), and refuses unnamed House `<xml>` vote envelopes (ss-xus7), on top
  of `0.67.1` (`held_original` for FEC ZIP runs, ss-6fuk). Because the release
  wheel natively ships `storage/raw_archive.py` and the refusal store API, no
  `+centralraw` overlay wheel or `vendor/central_raw_reader` source copy is
  needed. The superseded `0.67.0` and `0.67.1` wheels and their `+centralraw`
  overlays were removed when `0.68.0` was adopted.

- `spicy_docs-0.67.0+centralraw.02cc4431e606`: the previous overlay. The same shared raw
  archive overlay over `spicy_docs-0.67.0`, the consolidated Layer 1 release
  (SpicyDocs fork main `3e68ec10`, tag `v0.67.0`). Only `storage/raw_archive.py`
  and the blob destination in `reading/refusals.py` differ from the base; the
  overlay modules are unchanged, so the identity is unchanged. The
  [build receipt](spicy_docs-0.67.0+centralraw.02cc4431e606-py3-none-any.json)
  pins both changed modules and wheel SHA-256
  `e3eecedfe268c630de671bb5eaff6ce0898e74172dcd6bcbf5ff81252e4702f3`.
  The script that built and checked these overlays, `scripts/package_central_raw_reader.py`,
  was deleted with the superseded wheels: no overlay has been needed since `0.68.0` ships
  the archive module natively. `tests/test_reader_wheel.py` still covers streaming captures,
  exact-byte reuse of raw and gzip storage, and interrupted-write cleanup.

- `spicy_docs-0.67.0`: built from SpicyDocs fork main `3e68ec10`; SHA-256
  `b4d147cf3ae2860509f0bda1cfba168e007cfe4f86798858983bdc5426c95545`; two builds
  from clean archives are byte-identical. It carries the CourtListener
  bankruptcy CSV dialect, the GPO symbol-font glyph table with unmapped-glyph
  routing (body text derivation 003; `ProcessingIssue.box`), Unified Agenda
  related RINs, the opinion Markdown converter, select-committee parent codes
  and SD bill files, the private-law version code, the CBO Common Crawl archive
  reader, FEC filing encoding decisions, `literal_sheets` number formats,
  `congress_sessions` party control and every CBO letter. Its `acquisition`
  extra adds `warcio`. See [package receipt](spicy_docs-0.67.0.json). Over the 13
  retained workbooks in the raw archive (the FEC IE tables among them), its
  `literal_sheets` equals the 0.66.9 gating build of the same reader change on
  every field of all 449,956 cells (number formats and date typing included; no
  refusals), and the FEC IE statistics, meetings, feed and source pages rebuild
  from their originals as they did under 0.66.9 (ss-j4vz).

- `spicy_docs-0.66.8+centralraw.02cc4431e606`: the previous overlay over
  `0.66.8`; SHA-256
  `1ae028e87696192b074103062bb819632b6a40209266606af4a1cb8e919d17ec`
  ([receipt](spicy_docs-0.66.8+centralraw.02cc4431e606-py3-none-any.json)). The
  0.66.8 base adds `nomination_id` on the nominations contract and on Senate PN
  entries of `roll_call_votes.documents_json` (ss-vhi2).

- `spicy_docs-0.66.8`: built from SpicyDocs fork main `c970f0ac`; SHA-256
  `1f7df1a064e7c478aad9d93549b5b08695da924f18ec93ca53d7dd27ebfd7961`; two builds
  from clean archives are byte-identical. See [package receipt](spicy_docs-0.66.8.json).

- `spicy_docs-0.66.7+centralraw.02cc4431e606`: the previous overlay over
  `0.66.7`; SHA-256
  `6b4344bee64a51ced4cff8c4d865e87be59ddf5ad2bf4bd22405c35d32f9304b`
  ([receipt](spicy_docs-0.66.7+centralraw.02cc4431e606-py3-none-any.json)). The
  0.66.7 base adds `cms_profile_for_policy`, which admits the retained CMS
  Part D and Medicaid releases under their declared acquisition policy 1.0.

- `spicy_docs-0.66.7`: built from SpicyDocs fork main `a87cc3d1`; SHA-256
  `ed0b69575364a0728fc3122ce20e557bd5f7ec4112c20ed4ecd92c65c7eab073`; two builds
  from clean archives are byte-identical, and the same method reproduces the
  0.66.6 wheel from `247bc77b`. See [package receipt](spicy_docs-0.66.7.json).

- `spicy_docs-0.66.6+centralraw.02cc4431e606`: the previous overlay over
  `0.66.6`; SHA-256
  `b9c65f65df036e37350a8f0bb2de768d04746ea5596c6f437f477747d0a6223c`
  ([receipt](spicy_docs-0.66.6+centralraw.02cc4431e606-py3-none-any.json)). The
  0.66.6 base adds the CMS, Grants.gov, OFAC and Treasury fiscal source
  profiles, executive order body captures and the source-native release reader
  that the CMS Part B/D and Medicaid, Grants, executive order, OFAC and Treasury
  tables read, and keeps the CourtListener traversal allocation of 0.66.3.

- `spicy_docs-0.66.6`: built from SpicyDocs fork main `247bc77b`; SHA-256
  `8b5d4d2144d269610ddf33595a1a4577cee217b1c51551fe313301022ee46471`; two builds
  from clean archives are byte-identical. A different build of the same version
  from `7cefbe92` (SHA-256 `af418de4…`) produced the live OFAC generation on an
  unmerged branch; main adds CMS, Grants.gov and body-capture shape checks and
  the Grants.gov profile registration over it. See [package receipt](spicy_docs-0.66.6.json).

- `spicy_docs-0.66.3+centralraw.02cc4431e606`: the previous overlay over
  `0.66.3`; SHA-256
  `b526dfae319cb5b5e2d91491b35bc3eb61f555b18ae02dde10bc376df943215b`
  ([receipt](spicy_docs-0.66.3+centralraw.02cc4431e606-py3-none-any.json)).

- `spicy_docs-0.66.3`: built from reviewed SpicyDocs commit `0950db0a`;
  SHA-256 `6df098b7f50f2e7d3b781e1987cb9ff5d37118334aa7ced23f6f603733916c96`. It bounds CourtListener requests
  and waits across a search and honors valid 429 Retry-After delays. Earlier
  wheels remain retained; see [package receipt](spicy_docs-0.66.3.json).

- `spicy_docs-0.66.2`: built from spicy-docs fork main at `bc371f52`; SHA-256
  `74094743267172439795e0ac53c5ee5a7798dabaeac794aac6f4699127884416`. It makes the
  OpenFEC traversal checkpoint append-only. Earlier wheels remain retained; see
  `spicy_docs-0.66.2.json`.

- `spicy_docs-0.66.0`: built from spicy-docs `simplify-20261016` at `3fc47e35`
  (base `743288d0`, 0.65.0); SHA-256
  `0ba69d888f5a8d8e918360407d4801d308317c465664d0f1d43a165839e428dc`. It adds
  bounded response reads, retained-capture reuse and resumable OpenFEC traversal.
  Earlier wheels remain retained; see `spicy_docs-0.66.0.json`.

- `spicy_docs-0.63.0`: complete release wheel built from the scorecard production
  refactor at `40927102`; SHA-256
  `7e5786e93d2bd8dc9773313b6b4dcc5f8d96513da02de734f9011097b44d82e4`.
  CPAC selects its GraphQL headers in the source reader; HRC reuses shared private
  qualification retention. Source shapes and existing publisher values remain
  unchanged. See [production operations](../docs/scorecards-production.md).
  Existing evidence pins and earlier wheels remain retained.

- `spicy_docs-0.65.0+centralraw.523052e8a6fe`: retained historical archive
  module provider; SHA-256
  `2049deea32da3460cbaf3eac78594dbcf9d092daa6bc2c24d22b762c834f74d4`.
  The current adapter reuses only `storage/raw_archive.py` from this capsule.
  Its older FEC client and other reader changes are not adopted.

- `spicy_docs-0.61.0`: tagged source `v0.61.0` at merge commit
  `76ec8628f608b1ed2080b8ef2a4a8c920af72c4f`. Its full tree equals the final
  CI-passed candidate `ceb3b7644f3d9af8ebf2d3f4c457873b15bb3e0f`.
  The exact qualified wheel was built at `9aac355e7fb9efc24d2a0717faef031e73377212`;
  the final guide-index repair changes no packaged runtime bytes, and the
  final rebuild matches that wheel. Independent source and installed-wheel
  reviews passed. The wheel has SHA-256
  `081cfb339b63d3ea6b396cea68f1ae3a2a5e339a10355325c64e07e295ae74ea`;
  see `spicy_docs-0.61.0.json` and the
  adoption evidence (deleted with `docs/research` on 2026-11-11; in git history).
  This adds only the named printed 2008 Freedom Index fourth installment.
  The existing New American registry stays disabled with `hash_only`,
  unreviewed rights and no historical backfill. Deployment and data publication
  remain separate. Prior wheels and proofs remain retained; no PyPI upload is
  claimed.

- `spicy_docs-0.60.0`: tagged source `v0.60.0` at merge commit
  `ec18a2665e2e7764e624cf17a4e718ab4217ae3a`. Its full tree equals the
  independently reviewed candidate `2d62f887ae9e4972d7abaa6e821387fa3504fc70`.
  The wheel has SHA-256
  `4e0bae7cbda92c1af4adbee87000b283c880451b68c8ff14e630f431762cb3f4`;
  see `spicy_docs-0.60.0.json` for installed replay and review pins. The local
  consumer adds one named UTU lifetime article assessment and two separately
  attributed ASCF chamber originals. Source entries stay disabled with
  `hash_only` retention, unreviewed rights and no historical backfill. Consumer
  deployment and data publication require separate approval. No PyPI upload is
  claimed; prior wheels and proofs remain retained.

- `spicy_docs-0.58.0`: release commit
  `ca3a9bd84ca01e296c54856ed20ea71339b6ce57`, tag `v0.58.0`. The exact
  coordinated release wheel has SHA-256
  `952bae11f8353caa8a367dc62f98cae94692a15d6b70f5c04a33ae1a8154b144`;
  see `spicy_docs-0.58.0.json` for the retained source receipt pin. It adds
  source-stated member nicknames and the separately qualified scorecard readers.
  The members policy classifies `name_nickname` as nullable source input.
  Native members must be built with this wheel and policy together; earlier
  native members bundles refuse schema-mismatched resume. Existing native
  subjects and receipts need an explicitly approved paired rebuild rather
  than an implicit schema change. Scheduled member writes keep exact source
  strings and retain row-level input evidence. Reader installation, scheduled
  source publication, native conversion and serving qualification are separate
  stages. This wheel is vendored; no public registry publication is claimed.

- `spicy_docs-0.57.0`: the SpicyDocs 0.57.0 release, from release commit
  `080762574c16e5eef2f3b56cfac876f5e09b00a3`. SHA-256
  `4efc149a18f2222e53dee8e7588cc59fdbd33cadb9a9fcf1851e51329def1dc2`, 2,478,280 bytes;
  two builds from a clean archive of that commit are byte-identical, and every packaged
  source file matches the commit. It replaces the local `0.56.0+scorecards.7aed167baa10`
  build below, an overlay whose scorecard modules came from SpicyDocs `39dbd8a`, an ancestor
  of the release. The release is a superset: 454 of that build's 464 package files are
  byte-identical (every scorecard reader and the registry among them), none is removed, one
  is added (GAO's `report_requesters`, which nothing here imports yet) and ten move forward
  to later commits of the same files. `bill_stage`, `bill_family` and the bill table
  contract read a measure both chambers passed as `cleared` where its BILLSTATUS document
  lists an enrolled text (`stage_rule` `enrolled_text_listed`), so
  `transforms/build_bill_family.py` passes each bill's published `bill_versions` rows to the
  stage rule wherever it reads stored rows again; the wheel without that change puts a
  rebuilt bill back to `passed_both`. `bill_version_tables` declares the four values
  `bill_versions.source` takes, and its writer and the stage rule refuse any other, a native
  `printing_id` named `source` among them. GAO's `native`, `listing`, `month_in_review`,
  `major_rule_reports` and `product_metadata` read a topic-less page's unlabeled date beside
  the number that names the page (acquisition policy 1.3, page rule `/3`; no value read
  under the earlier versions changes), and `product_details`, which nothing here imports
  yet, refuses a page that may not be whole (rule `/2`). Table contract columns and
  identities, dependencies and entry points are unchanged; eight stage column descriptions
  change. Earlier wheels and receipts stay as the records of their adoptions. This is a
  release build, vendored rather than uploaded to a package index.

- `spicy_docs-0.56.0+scorecards.7aed167baa10`: reviewed Drum Major Institute
  readers on the previously qualified scorecard package. The baseline receipt
  remains in `spicy_docs-scorecards-8253a8a31276.json`. See the
  adoption evidence (deleted with `docs/research` on 2026-11-11; in git history)
  for named source renditions, independent original-source review, installed
  replay and consumer checks. Data publication and scheduled refresh remain
  separate stages.
- `spicy_docs-0.56.0+scorecards.8253a8a31276`: SMART and CWA readers on
  the previously qualified scorecard package. The baseline receipt is retained
  as `spicy_docs-scorecards-ef0b64b3121f.json`. See the
  adoption status (deleted with `docs/research` on 2026-11-11; in git history)
  for installed replay, independent source checks and complete consumer gates.
- `spicy_docs-0.56.0+scorecards.ef0b64b3121f`: the released `0.56.0` baseline
  with the qualified AGC, CGS and Environment America readers from SpicyDocs
  `554dfba52246773a103601d3987d46a7755ef7ae`. The
  [package receipt](spicy_docs-scorecards.json) records identical repeated builds,
  exact module pins and unchanged baseline runtime files and dependencies.
  The adoption evidence (deleted with `docs/research` on 2026-11-11; in git history)
  records fresh installed replay and consumer checks. Earlier wheels and
  receipts remain available for their historical inputs. Data publication and
  scheduled refresh are separate stages.

- `spicy_docs-0.56.0`: the SpicyDocs 0.56.0 release, from release commit
  `1e56604a28883ea90dda68351daca10a3149b96c`. SHA-256
  `36d28dc6e3255224eed395cfa9dd097fc13872aa53c1625551d78ba71010a144`, 2,415,227 bytes;
  two builds from a clean archive of that commit are byte-identical, and every packaged
  source file matches the commit. It replaces the local `0.54.0+scorecards.0bee5afcac95`
  build, an overlay whose scorecard modules came from SpicyDocs `7358ba8`, an ancestor of
  the release. The release is a superset: 447 of that build's 451 package files are
  byte-identical (every scorecard module among them), none is removed, five are added
  (GAO's `listing`, `major_rule_reports`, `major_rule_letters`, `major_rule_old_index` and
  `product_details`) and four move forward to later commits of the same files (Senate
  expenditure rows accept a table without geometry; GAO's `month_in_review`,
  `decision_pages` and `product_metadata` carry the listing refactor and the Congressional
  Review Act work, their exported names kept). Table contracts, dependencies and entry
  points are unchanged. This is a release build, vendored rather than uploaded to a
  package index.

- `spicy_docs-0.54.0+etl.cf9f88e8c4b7`: merged native ETL, source-reader, and scorecard work from
  SpicyDocs commit `cf9f88e8c4b7967b73edc190d326650306af9308`. Two archive
  builds produced identical wheels and every packaged source file matches the commit.
  The receipt in `spicy_docs-etl.json` records its digest. The complete source gate passed.

- `spicy_docs-0.54.0+scorecards.9ea43ea7845d`: additive scorecard adoption over the
  current main reader `0.54.0+chaos.a1b91ce28a2a`, preserving its newer source readers
  and body-text derivation exports. SHA-256
  `670d168db3ca15609485e363f2179a3fa6ad73572b4aadd4245e01d11c421168`,
  1,934,729 bytes. It includes the qualified scorecard readers, historical member
  crosswalk fields, structured Gemini page extraction and HRC's exact standalone
  rating `NA` to `N/A` rule. The raw HRC asset remains unchanged. Independent builds
  are byte-identical; the merge build recipe (deleted with `docs/research` on 2026-11-11; in git history)
  checks all package changes against the current main wheel. Consumer adoption is
  separate from a package-registry release or deployment.

- `spicy_docs-0.54.0+chaos.a1b91ce28a2a`: the round-6 bills-lane build (2026-10-03), from branch
  `chaos/2026-10-03-bills-lane-r6` at `a1b91ce28a2ac254d4f2301e5abb48a025dac198`: the round-5 build below plus round
  6's three spicy-docs branches. SHA-256 `4ec97919319016d128b28b4d95db0ec795a6465c468b061ff6e9b7c80bd4ef08`,
  1,865,157 bytes; two committed-archive builds produced identical bytes, and the body-text derivation digest read
  from the wheel equals its pin (`sha256:91fa3ee5…`, unchanged). It adds the `cleared` stage, stage rule F (a mention
  is no step; codes first) and a private law's signing date; the Register's regulations.gov link and four more stated
  fields (acquisition policy 1.4, raw schema 1.2); GAO's listing number split with a cut flag and the decision-page
  caption reader; the classification-table reader fix, the bare section key and `usc_place` on both OLRC tables, a
  law's last Statutes page (`laws-uslm-v3`), the committee codes a hearing's MODS states, and one placeholder
  predicate for FEC name fields. This is a vendored branch build, not a registry release. Build receipt:
  `mcp-chaos-2026-10-02/round6/wheel-r6/` (`README.md`, `wheel.json`, `smoke.out`).


- `spicy_docs-0.53.0+scorecards.fd38daf2d185`: local scorecard and historical identity candidate,
  over the reviewed FEC baseline `69964fe27c6ddc437e817041a3c5cca57a02723c`.
  SHA-256 `2caf2fc1cd4201bf57b0c772339a0b8837e2fd92702acee8ccbe3ea65e92337e`.
  Independent builds are byte-identical with pinned uv/uv_build and recorded
  Python versions; the explicit overlay preserves every
  baseline package file, including FEC candidate history. It adds scorecard
  readers, pinned GovTrack discovery, member crosswalk fields, and the requested
  existing Docling/OvisOCR2 extraction infrastructure, plus schema-validated Gemini
  page outcomes, retained paired input images, and explicit HRC source-fact
  schemas that separate vacant seats from members. IJM additionally supports its
  explicitly identified browser-rendered API JSON. Reconstruction remains at
  the native-only baseline; the receipt lists the scoped extraction tests. The `yaml` extra is now
  selected for discovery; PDF model configuration remains explicit at the host.
  See build recipe (deleted with `docs/research` on 2026-11-11; in git history)
  and hash/overlay receipt (deleted with `docs/research` on 2026-11-11; in git history).
  This is local package adoption, not a registry release or source qualification.

- `spicy_docs-0.53.0+fec.69964fe27c6d`: reviewed FEC source at
  commit `69964fe27c6ddc437e817041a3c5cca57a02723c`.
  SHA-256 `824296eed3c333277feaa4dca03a2dc8faec437d803c374186d61c8761bf8c7b`. Repeated committed-archive
  builds are byte-identical. Production package files are identical to
  `0.53.0+fec.bcdde5431fac`; this repin includes the reviewed PostgreSQL
  rejection/cleanup and API shape-refusal regression tests. Build and comparison
  receipts: `hosted-release-20261001/reviewed-release/source/`.

- The superseded `spicy_docs-0.54.0+chaos.16c2285ef63e` (the round-5 build of `chaos/2026-10-03-bills-lane-r4` at
  `16c2285`, SHA-256 `21ece738…1ac8`, receipt `mcp-chaos-2026-10-02/round5/wheel-r5b/`) was removed on October 3,
  2026, when the round-6 build was adopted. Restore it with `git show b43e86f:vendor/<wheel> > vendor/<wheel>`.

- The superseded SpicyDocs 0.53.0 wheels were removed on October 3, 2026, when 0.54.0+chaos was adopted:
  `0.53.0`, `+printing.11189d72bd29`, `+fec.14b98e9db916`, `+fec.3fc8388b368b`, `+fec.69964fe27c6d`,
  `+fec.bcdde5431fac` and `+laws.f8431033f626` (fork main `d2b5f53` holds each, with its record in this file), and
  the development stand-in `+votes.8d7f3fe3b489` (the votes lister alone, receipt `mcp-chaos-2026-10-02/round5/wheel/`).
  Restore one with `git show d2b5f53:vendor/<wheel> > vendor/<wheel>`.

- Previously adopted `spicy_docs-0.52.0`: released from SpicyDocs `main` at `b08ac1b`, September 28, 2026:
  **1,757,380 bytes**, SHA-256 `374b8c208018d1964007b9e78c4c9ab6beedaafab2cca96fb93a4acbc2b26684`,
  byte-identical across the release's two builds and rechecked against its `SHA256SUMS` on
  adoption. It adopts 0.51.0 (never vendored here) with it: 0.51.0 reads bill stage in
  publisher order and adds two citation spellings and the administration-policy and
  Inspector General readers; 0.52.0 reads CBO's feed for every Congress, puts the native
  legal-reference tables under contract, spells every digest `sha256:`, reads the Clerk's
  archive whole, keys a Record issue on its first book's stem, and adds the comment fields and
  GAO's listing (its `docs/decisions.md` 0.51.0 and 0.52.0 entries). The extras used here are
  unchanged. Its two new extras are not installed, since no spicy-regs table reads through
  them yet: `record-speeches` (the pinned congressionalrecord fork) and `yaml` (the
  administration-policy reader's loader). The 0.50.1 wheel (`211bc6a`, `08a0afaa`) and its
  record are at `16b0683`. Vendored adoption only; no package-registry upload is asserted.

- `rulespec_artifacts-1.1.3`: exact dependency of the selected SpicyDocs wheel, built from
  `5f5c5f1c98d20df79cb5eb27f18247f7382a25cd` (`Formspec-Labs/rulespec#3`). It uses the indexed
  location key for both SQL admission updates (ss-g5ut). **99,338 bytes**, SHA-256
  `c551f489c54ef912fdc33fb056d37e5f079bbeb1a8cb4e6f6e52844aecb333ca`;
  see [the receipt](rulespec_artifacts-1.1.3.json).

- Prior `rulespec_artifacts-1.1.2`: exact dependency of SpicyDocs 0.39.2, built from Rulespec
  `23d5f2d98973b2a7f1bf7ce4c9c7a786a4f369ab` (`packages/rulespec-artifacts` of a whole-repo
  archive, since it force-includes repository files, with hatchling's default reproducible
  timestamp). **99,323 bytes**, SHA-256
  `7d547cd432b1d533b93dcfd3802e4a0e179de6e89301fd6faa8bb917b99830ef`. Code, schemas and
  canonical encoder equal 1.1.1's; it carries the platform-fixture corpus under its own
  version. The same method reproduces the 1.1.1 wheel (99,315 bytes, `63ad763f…c8c8`) byte
  for byte; 1.1.1's record is at `13f3831`.

- The unreferenced SpicyDocs 0.47.0, 0.48.0, 0.48.1 and 0.49.0 wheels were removed on
  September 27, 2026; restore one with `git show 8350352:vendor/<wheel> > vendor/<wheel>`.
  This file at `8350352` holds the 0.46.0, 0.47.0 (`f549c16`, `ff3d9bb0`) and 0.48.0 records;
  0.48.1 and 0.49.0 were vendored without one. Earlier wheels (SpicyDocs
  0.25.0–0.33.2, Rulespec Artifacts 1.0.14 and 1.1.0) were
  removed on September 25, 2026. Their build records are in this file at `e4840d9`; restore a
  wheel with `git show e4840d9:vendor/<wheel> > vendor/<wheel>`. Two were kept for replay:
  the published comment release under acquisition policy 1.2 (the six-agency cohort)
  replays with `spicy_docs-0.28.0` or earlier, and `spicy_docs-0.26.5`/`0.26.6` reproduce
  the generations built on them.

- `deltatrack-0.1.0`: built with `uv build --wheel` from `civictechdc/DeltaTrack`
  commit `c636448ba08d55bba7cb8c884aad0f5ac1ccf2f6`, 2026-09-19.
  SHA-256: `7f060e30af9702f4e45c305fa93c53d1e3e59bd70858d3c6717f6fc9cf825197`.
  DeltaTrack is a git dependency (SpicyDocs' `bill-diff` extra pins
  `git+https://github.com/civictechdc/DeltaTrack?rev=c636448…`), not a
  registry package, so it is vendored the same way as the other source-reader
  wheels here rather than resolved transitively. It exists for the bill-diff
  tables (`section_diffs`, `section_diff_items`, `financial_changes`) that
  `docs/research/table-contracts-2026-09-19.md` §5.4 describes, and the 0.21.x
  pin reaches them. `[tool.uv.sources]` alone was
  not enough: a uv source binds a dependency the project declares, and
  DeltaTrack arrives only through spicy-docs' `bill-diff` extra, so uv looked
  for it in the registry and failed the resolve. `deltatrack==0.1.0` is
  therefore also declared directly in both `source-readers` lists — the same
  shape `rulespec-artifacts` already had for the same reason.
- `uv.lock` records every wheel SHA-256 above. Replace the wheel and refresh the
  lock together, then run receiver tests against the installed wheel.

PDF enrichment (`transforms/pdf_text.py::extract_pdf_text`, the regulations.gov
attachment path) uses the narrow `pdf-pypdf` provider extra through
`source-readers`. SpicyRegs additionally pins pypdf `6.14.2` and checks that
version before parsing; package installs and checkouts therefore use the same
qualified PDF behavior.

The GovInfo *body* path is different: `extraction.body_text`'s PDF branch
(both `build_bill_family.py` and `build_committee_reports.py`) runs through
`body_text`'s default extractor, `DocumentExtractor(NativeText())`, whose
default reader opens PDFs with PyMuPDF — now installed via the `pdf` extra —
rather than through a pypdf adapter. This is not a licensing call; the user's
ruling is that results decide, not licensing (PyMuPDF is AGPL/commercial
dual-licensed; pypdfium2, which DeltaTrack itself uses, is BSD/Apache — the
same spicy-docs research doc measured it too and found it handles the two
genuinely GPO-numbered fixtures as well as PyMuPDF, but introduces false
hyphen rejoins on non-numbered layouts that spicy-docs's own extractor
declines; adopting it is a spicy-docs-side question, out of scope here). It is
a correctness one: `extraction/gpo_normalize.py`'s layout detector was derived
against PyMuPDF's line-grouped text, where a GPO gutter line number comes back
as its own physical line immediately after its content line. pypdf glues that
number onto the end of the content line instead (`Representa-1`), so the
detector's adjacency check never fires — measured on real GovInfo PDFs in
spicy-docs `docs/research/gpo-normalizer-vs-upstream-2026-09-19.md`: 0 of 6,
then 0 of 12, real gutter numbers correctly detected under pypdf, against 6 of
6 and 12 of 12 under PyMuPDF, on the same two documents. Under pypdf, three of
the normalizer's rules — layout detection, hyphen rejoin, and the
gutter-evidenced half of the bare-digit strip gate — are structurally
unreachable on every PDF-derived GovInfo body, not just occasionally
degraded. Routing this path through spicy-docs's default extractor instead of
`transforms/pdf_text.py::PypdfPageExtractor` (removed) is what restores it.
`pdf-pypdf` stays in `source-readers` only because `extract_pdf_text` still
needs it for the unrelated attachment path above.

CourtListener listing, pins and raw rows use the shared provider directly. Run
`uv run pytest tests/test_courtlistener_bulk.py tests/test_courtlistener_shared.py tests/test_court_scope.py`
for this receiving change. Before replacing the provider wheel, also run the
BILLSTATUS, Unified Agenda and PDF reader tests (`test_bill_subjects.py`,
`test_unified_agenda*.py`, `test_pdf_text*.py`).

The body-text reader owns `DERIVATION_READS_AS`, exported beside its version.
Adopt a reader change together with its consumer import. The House Record check
in `house_record_enrichment.py` is a refusal path: replay its held HTML inputs
whenever the HTML derivation changes, even when PDF equivalence permits reuse.
