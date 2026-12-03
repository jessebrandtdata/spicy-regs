"""Hermetic tests for GovInfo Statute Compilations (COMPS) transform, rollup, and hash_only evidence."""

from __future__ import annotations

from datetime import date
import hashlib
import io
import json
from pathlib import Path
import zipfile

import httpx
import pyarrow.parquet as pq
import pytest
import yaml
from spicy_docs.sources.govinfo.uslm import UslmSourceError, statute_compilations_archive_locator

from scripts import check_rollup_freshness as freshness
from spicy_regs import data_dictionary as dd, generations, local_publication
from spicy_regs.pipelines import statute_compilations as comps_pipeline
from spicy_regs.pipelines.rollups.source_refreshes import StatuteCompilationsRollup
from spicy_regs.source_evidence import JOURNAL
from spicy_regs.sources import publication as pub, r2
from spicy_regs.transforms import build_statute_compilations as comps_transform
from spicy_regs.transforms.build_statute_compilations import (
    COMPILATIONS,
    COMPILATIONS_SCHEMA,
    READER_VERSION,
    SCHEMAS,
    SECTIONS,
    SECTIONS_SCHEMA,
    _enacted_public_law,
    _statutes_at_large_cite,
    build_statute_compilations,
)
from tests.generation_fakes import Store

REPO_ROOT = Path(__file__).resolve().parents[1]
OBSERVED_AT = "2026-12-03T19:00:00Z"

STANDARD_ACT_XML = b"""<?xml version="1.0" encoding="UTF-8"?>
<statuteCompilation xmlns="http://schemas.gpo.gov/xml/uslm"
    xmlns:dc="http://purl.org/dc/elements/1.1/"
    xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
    xsi:schemaLocation="http://schemas.gpo.gov/xml/uslm https://www.govinfo.gov/schemas/xml/uslm/uslm-2.0.10.xsd">
  <meta>
    <dc:title>Hydropower Regulatory Efficiency Act of 2013</dc:title>
    <citableAs>Public Law 113\xe2\x80\x9323</citableAs>
    <citableAs>127 Stat. 493, as amended</citableAs>
    <citableAsShortTitle>Hydropower Regulatory Efficiency Act of 2013</citableAsShortTitle>
    <containsShortTitle>Hydropower Regulatory Efficiency Act of 2013</containsShortTitle>
    <containsShortTitle>HREA</containsShortTitle>
    <docNumber>23</docNumber>
    <currentThroughPublicLaw>118\xe2\x80\x9342</currentThroughPublicLaw>
    <dc:type>Statute Compilation</dc:type>
    <processedBy>GPO Statute Compilations USLM converter, version 20240419</processedBy>
    <processedDate>2026-11-27</processedDate>
    <property role="fileId">10542</property>
    <congress>113</congress>
    <approvedDate>2013-08-09</approvedDate>
  </meta>
  <preface>
    <property role="compShortTitle">Hydropower Regulatory Efficiency Act of 2013</property>
    <editionNote>[As Amended Through <currentThroughPublicLaw>P.L. 118\xe2\x80\x9342</currentThroughPublicLaw>, Enacted <date date="2024-03-09">March 9, 2024</date>]</editionNote>
  </preface>
  <main>
    <enactingFormula>Be it enacted by the Senate and House of Representatives of the United States of America in Congress assembled,</enactingFormula>
    <title identifier="/us/scomp/113/23/tI">
      <num value="I">TITLE I</num>
      <heading>HYDROPOWER</heading>
      <section identifier="/us/scomp/113/23/tI/s1">
        <num value="1">SECTION 1.</num>
        <heading>SHORT TITLE.</heading>
        <content>This Act may be cited as the <shortTitle>Hydropower Regulatory Efficiency Act of 2013</shortTitle>.</content>
      </section>
      <section identifier="/us/scomp/113/23/tI/s2">
        <num value="2">SEC. 2.</num>
        <heading>AMENDMENT.</heading>
        <content>Section 5 is amended by inserting the following:
          <quotedContent>
            <section identifier="/us/scomp/113/23/tI/s2/q1">
              <num value="5A">SEC. 5A.</num>
              <heading>QUOTED RULE.</heading>
              <content>Small conduit hydropower applies.</content>
            </section>
          </quotedContent>
        </content>
      </section>
    </title>
  </main>
</statuteCompilation>
"""

DTD_APPROPRIATIONS_XML = b"""<?xml version="1.0" encoding="UTF-8"?>
<statuteCompilation xmlns="http://schemas.gpo.gov/xml/uslm"
    xmlns:dc="http://purl.org/dc/elements/1.1/"
    xmlns:c="http://schemas.gpo.gov/xml/comps-dtd">
  <meta>
    <dc:title>DEPARTMENT OF DEFENSE APPROPRIATIONS ACT, 1987</dc:title>
    <citableAs>Public Law 99\xe2\x80\x93591</citableAs>
    <citableAs>100 STAT. 3341</citableAs>
    <docNumber>591</docNumber>
    <currentThroughPublicLaw>99\xe2\x80\x93591</currentThroughPublicLaw>
    <currentThroughPublicLaw>3341\xe2\x80\x93109</currentThroughPublicLaw>
    <dc:type>Statute Compilation</dc:type>
    <processedBy>GPO Statute Compilations USLM converter, version 20210527.1</processedBy>
    <processedDate>2021-10-15</processedDate>
    <property role="fileId">1442</property>
    <congress>99</congress>
    <approvedDate>1986-10-30</approvedDate>
  </meta>
  <preface>
    <editionNote>[As Amended Through P.L. 99\xe2\x80\x93591]</editionNote>
  </preface>
  <main>
    <c:account id="ACC1">
      <c:header>OPERATIONS</c:header>
      <c:section id="S101">
        <c:enum>101.</c:enum>
        <c:header>LIMITATION</c:header>
        <c:text>Funds are subject to the following schedule:</c:text>
        <c:table>
          <c:tgroup>
            <c:tbody>
              <c:row><c:entry>Account</c:entry><c:entry>Amount</c:entry></c:row>
              <c:row><c:entry>Operations</c:entry><c:entry>$10,000</c:entry></c:row>
            </c:tbody>
          </c:tgroup>
        </c:table>
      </c:section>
    </c:account>
  </main>
</statuteCompilation>
"""

STUB_ACT_XML = b"""<?xml version="1.0" encoding="UTF-8"?>
<statuteCompilation xmlns="http://schemas.gpo.gov/xml/uslm"
    xmlns:dc="http://purl.org/dc/elements/1.1/">
  <meta>
    <dc:title>PAPERWORK REDUCTION ACT</dc:title>
    <dc:type>Statute Compilation</dc:type>
    <processedBy>GPO Statute Compilations USLM converter, version 20210527.1</processedBy>
    <processedDate>2021-10-15</processedDate>
    <containsShortTitle>Paperwork Reduction Act of 1980</containsShortTitle>
    <property role="fileId">3101</property>
    <congress>96</congress>
    <approvedDate>1980-12-11</approvedDate>
  </meta>
  <preface>
    <editionNote>[As Amended Through <currentThroughPublicLaw>P.L. 119\xe2\x80\x93103</currentThroughPublicLaw>, Enacted <date date="2026-09-02">September 2, 2026</date>]</editionNote>
    <editorialNote>[As Contained in Subchapter I of Chapter 35 of Title 44, United States Code]</editorialNote>
  </preface>
  <main />
</statuteCompilation>
"""

UNSECTIONED_QUIRKS_XML = b"""<?xml version="1.0" encoding="UTF-8"?>
<statuteCompilation xmlns="http://schemas.gpo.gov/xml/uslm"
    xmlns:dc="http://purl.org/dc/elements/1.1/">
  <meta>
    <dc:title>MITCHELL ACT EXCERPT</dc:title>
    <citableAs>Chapter 883 of the 75th Congress</citableAs>
    <citableAs>52 Stat. 345</citableAs>
    <docNumber>ch883</docNumber>
    <currentThroughPublicLaw>ch883</currentThroughPublicLaw>
    <dc:type>Statute Compilation</dc:type>
    <processedBy>GPO Statute Compilations USLM converter, version 20210527.1</processedBy>
    <processedDate>2021-10-15</processedDate>
    <property role="fileId">5356</property>
    <congress></congress>
    <approvedDate>--</approvedDate>
  </meta>
  <preface>
    <editionNote>[This law has not been amended]</editionNote>
  </preface>
  <main>
    <content>Repealed provisions retained as editorial text.</content>
  </main>
</statuteCompilation>
"""


def _make_comps_zip(members: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, data in members.items():
            zf.writestr(zipfile.ZipInfo(name, date_time=(2026, 11, 27, 16, 28, 10)), data)
    return buf.getvalue()


SAMPLE_ZIP = _make_comps_zip({
    "COMPS-10542.xml": STANDARD_ACT_XML,
    "COMPS-1442.xml": DTD_APPROPRIATIONS_XML,
    "COMPS-3101.xml": STUB_ACT_XML,
    "COMPS-5356.xml": UNSECTIONED_QUIRKS_XML,
})


def test_build_statute_compilations_extracts_uslm_dtd_stub_and_quirks(tmp_path: Path):
    c_path, s_path, stats = build_statute_compilations(
        SAMPLE_ZIP,
        tmp_path,
        source_url=statute_compilations_archive_locator(),
        observed_at=OBSERVED_AT,
    )
    assert stats == {"compilations": 4, "sections": 4, "parsed": 2, "unsectioned": 1, "stub": 1}
    assert pq.read_schema(c_path).equals(COMPILATIONS_SCHEMA)
    assert pq.read_schema(s_path).equals(SECTIONS_SCHEMA)

    comps = {row["compilation_id"]: row for row in pq.read_table(c_path).to_pylist()}
    # Deterministic file_id ascending order.
    assert [row["file_id"] for row in pq.read_table(c_path).to_pylist()] == [1442, 3101, 5356, 10542]

    # Standard USLM Act: citations, short titles, dates, PL join keys, nested quoted section.
    hrea = comps["COMPS-10542"]
    assert hrea["enacted_law_number"] == "113-23"
    assert hrea["enacted_law_id"] == "113-public-23"
    assert hrea["current_through_law_number"] == "118-42"
    assert hrea["current_through_law_id"] == "118-public-42"
    assert hrea["statutes_at_large_cite"] == "127 Stat. 493"
    assert hrea["citable_as"] == ["Public Law 113–23", "127 Stat. 493, as amended"]
    assert hrea["contains_short_titles"] == ["Hydropower Regulatory Efficiency Act of 2013", "HREA"]
    assert hrea["approved_date"] == date(2013, 8, 9)
    assert hrea["current_through_date"] == date(2024, 3, 9)
    assert hrea["processed_date"] == date(2026, 11, 27)
    assert hrea["text_outcome"] == "parsed" and hrea["section_count"] == 3
    assert "Be it enacted" in hrea["body_remainder"]

    # COMPS DTD Act: uppercase 'STAT.' canonicalized; out-of-range typo '3341–109' rejected while kept raw.
    dtd = comps["COMPS-1442"]
    assert dtd["statutes_at_large_cite"] == "100 Stat. 3341"
    assert dtd["current_through_public_laws"] == ["99–591", "3341–109"]
    assert dtd["current_through_law_number"] == "99-591"
    assert dtd["current_through_law_id"] == "99-public-591"
    assert dtd["section_count"] == 1

    # Stub compilation: empty <main/>, preface pointer preserved, preface currentThroughPublicLaw fallback works.
    stub = comps["COMPS-3101"]
    assert stub["body_present"] is False
    assert stub["text_outcome"] == "stub"
    assert stub["section_count"] == 0
    assert stub["current_through_public_laws"] == []
    assert stub["current_through_law_number"] == "119-103"
    assert stub["current_through_law_id"] == "119-public-103"
    assert stub["current_through_date"] == date(2026, 9, 2)
    assert "Title 44, United States Code" in (stub["preface_text"] or "")
    assert "empty_main_stub" in stub["text_issues"]

    # Unsectioned compilation with blank congress, placeholder date '--', and chapter currency 'ch883'.
    unsec = comps["COMPS-5356"]
    assert unsec["congress"] is None
    assert unsec["approved_date_raw"] == "--" and unsec["approved_date"] is None
    assert unsec["enacted_law_number"] is None and unsec["enacted_law_id"] is None
    assert unsec["current_through_public_laws"] == ["ch883"]
    assert unsec["current_through_law_number"] is None
    assert unsec["statutes_at_large_cite"] == "52 Stat. 345"
    assert unsec["text_outcome"] == "unsectioned" and unsec["section_count"] == 0
    assert "Repealed provisions retained as editorial text." in unsec["body_remainder"]

    # Verify extracted sections across USLM + COMPS DTD.
    sections = pq.read_table(s_path).to_pylist()
    by_comp = {}
    for sec in sections:
        by_comp.setdefault(sec["compilation_id"], []).append(sec)

    hrea_secs = by_comp["COMPS-10542"]
    assert [s["seq"] for s in hrea_secs] == [0, 1, 2]
    assert hrea_secs[0]["section_namespace"] == "uslm"
    assert hrea_secs[0]["section_number_value"] == "1"
    assert hrea_secs[0]["hierarchy"][0]["element"] == "title"
    assert hrea_secs[2]["is_quoted"] is True and hrea_secs[2]["parent_seq"] == 1
    assert "nested_section_text_excluded" in hrea_secs[1]["issues"]
    assert "Small conduit hydropower applies." not in hrea_secs[1]["body"]
    assert "Small conduit hydropower applies." in hrea_secs[2]["body"]
    assert all(s["source_sha256"] == hrea["member_sha256"] for s in hrea_secs)

    (dtd_sec,) = by_comp["COMPS-1442"]
    assert dtd_sec["section_namespace"] == "comps-dtd"
    assert dtd_sec["publisher_id"] == "S101"
    assert dtd_sec["section_number"] == "101."
    assert dtd_sec["heading"] == "LIMITATION"
    assert "Account | Amount" in dtd_sec["body"]
    assert "Operations | $10,000" in dtd_sec["body"]
    assert "table_structure_rendered_as_text" in dtd_sec["issues"]
    assert not any(i.startswith("unknown_element:") for s in sections for i in s["issues"])


def test_build_statute_compilations_refuses_corrupt_zip_duplicate_file_id_mismatch_and_digest(tmp_path: Path):
    # Corrupt / non-ZIP bytes refused fail-closed.
    with pytest.raises(UslmSourceError):
        build_statute_compilations(
            b"not-a-valid-zip-archive",
            tmp_path / "corrupt",
            source_url=statute_compilations_archive_locator(),
            observed_at=OBSERVED_AT,
        )

    # Duplicate basename across subdirectories refused by zip_archive.archive_members().
    dup_name_zip = _make_comps_zip({
        "a/COMPS-10542.xml": STANDARD_ACT_XML,
        "b/COMPS-10542.xml": STANDARD_ACT_XML,
    })
    with pytest.raises(UslmSourceError, match="repeats an entry name"):
        build_statute_compilations(
            dup_name_zip,
            tmp_path / "dup-name",
            source_url=statute_compilations_archive_locator(),
            observed_at=OBSERVED_AT,
        )

    # Distinct filenames resolving to the same numeric file_id refused fail-closed.
    dup_id_zip = _make_comps_zip({
        "COMPS-10542.xml": STANDARD_ACT_XML,
        "COMPS-010542.xml": STANDARD_ACT_XML,
    })
    with pytest.raises(UslmSourceError, match="Duplicate COMPS fileId 10542"):
        build_statute_compilations(
            dup_id_zip,
            tmp_path / "dup-id",
            source_url=statute_compilations_archive_locator(),
            observed_at=OBSERVED_AT,
        )

    bad_zip = _make_comps_zip({"COMPS-99999.xml": STANDARD_ACT_XML})
    with pytest.raises(UslmSourceError, match="file identifier"):
        build_statute_compilations(
            bad_zip,
            tmp_path / "mismatch",
            source_url=statute_compilations_archive_locator(),
            observed_at=OBSERVED_AT,
        )

    with pytest.raises(UslmSourceError, match="digest"):
        build_statute_compilations(
            SAMPLE_ZIP,
            tmp_path / "digest",
            source_url=statute_compilations_archive_locator(),
            observed_at=OBSERVED_AT,
            archive_sha256="sha256:" + "0" * 64,
        )


def test_table_cells_render_xhtml_and_cals_with_furniture_exclusion_block_separation_and_unknown_elements(
    tmp_path: Path,
):
    table_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
<statuteCompilation xmlns="http://schemas.gpo.gov/xml/uslm"
    xmlns:dc="http://purl.org/dc/elements/1.1/"
    xmlns:c="http://schemas.gpo.gov/xml/comps-dtd"
    xmlns:xhtml="http://www.w3.org/1999/xhtml">
  <meta>
    <dc:title>TABLE RENDERING AND CURRENCY MAX ACT</dc:title>
    <citableAs>Public Law 102\xe2\x80\x93232</citableAs>
    <citableAs>76a Stat. 123, as amended</citableAs>
    <docNumber>232</docNumber>
    <currentThroughPublicLaw>104\xe2\x80\x93208</currentThroughPublicLaw>
    <currentThroughPublicLaw>115\xe2\x80\x939</currentThroughPublicLaw>
    <currentThroughPublicLaw>115\xe2\x80\x93141</currentThroughPublicLaw>
    <currentThroughPublicLaw>110\xe2\x80\x9399</currentThroughPublicLaw>
    <dc:type>Statute Compilation</dc:type>
    <processedBy>GPO Statute Compilations USLM converter</processedBy>
    <processedDate>2026-11-27</processedDate>
    <property role="fileId">1381</property>
    <congress>102</congress>
    <approvedDate>1991-12-12</approvedDate>
  </meta>
  <main>
    <section identifier="/us/scomp/102/232/s1">
      <num value="1">SEC. 1.</num>
      <heading>XHTML TABLE WITH FURNITURE AND UNKNOWN ELEMENT.</heading>
      <content>
        <xhtml:table>
          <xhtml:thead>
            <xhtml:tr>
              <xhtml:th>Item<page>99</page></xhtml:th>
              <xhtml:th>Value</xhtml:th>
            </xhtml:tr>
          </xhtml:thead>
          <xhtml:tbody>
            <xhtml:tr>
              <xhtml:td><xhtml:p>Alpha</xhtml:p><xhtml:p>Beta</xhtml:p></xhtml:td>
              <xhtml:td>Amount<xhtml:mysteryTag>42</xhtml:mysteryTag></xhtml:td>
            </xhtml:tr>
          </xhtml:tbody>
        </xhtml:table>
      </content>
    </section>
    <c:section id="S2">
      <c:enum>2.</c:enum>
      <c:header>CALS TABLE WITH FURNITURE AND UNKNOWN ELEMENT.</c:header>
      <c:table>
        <c:tgroup>
          <c:tbody>
            <c:row>
              <c:entry><c:para>First line</c:para><c:para>Second line</c:para><c:page-num>p.7</c:page-num></c:entry>
              <c:entry>Clean<c:pagebreak/><c:alienWidget>Extra</c:alienWidget></c:entry>
            </c:row>
          </c:tbody>
        </c:tgroup>
      </c:table>
    </c:section>
  </main>
</statuteCompilation>
"""
    c_path, s_path, stats = build_statute_compilations(
        _make_comps_zip({"COMPS-1381.xml": table_xml}),
        tmp_path,
        source_url=statute_compilations_archive_locator(),
        observed_at=OBSERVED_AT,
    )
    assert stats == {"compilations": 1, "sections": 2, "parsed": 1, "unsectioned": 0, "stub": 0}
    (comp,) = pq.read_table(c_path).to_pylist()
    # Multi-entry currentThroughPublicLaw picks numeric max (115, 141), not lexical '115-9'.
    assert comp["current_through_public_laws"] == ["104–208", "115–9", "115–141", "110–99"]
    assert comp["current_through_law_number"] == "115-141"
    assert comp["current_through_law_id"] == "115-public-141"
    # Lowercase volume suffix canonicalized to uppercase.
    assert comp["statutes_at_large_cite"] == "76A Stat. 123"

    xhtml_sec, cals_sec = pq.read_table(s_path).to_pylist()
    # XHTML table: print furniture <page> excluded, block <p> separated by space, unknown element reported.
    assert "Item | Value" in xhtml_sec["body"]
    assert "99" not in xhtml_sec["body"]
    assert "Alpha Beta | Amount 42" in xhtml_sec["body"]
    assert "table_structure_rendered_as_text" in xhtml_sec["issues"]
    assert "print_furniture_excluded:page" in xhtml_sec["issues"]
    assert "unknown_element:xhtml:mysteryTag" in xhtml_sec["issues"]

    # CALS table: <c:page-num>/<c:pagebreak> excluded, <c:para> blocks separated, unknown element reported.
    assert "First line Second line | Clean Extra" in cals_sec["body"]
    assert "p.7" not in cals_sec["body"]
    assert "table_structure_rendered_as_text" in cals_sec["issues"]
    assert "print_furniture_excluded:page-num" in cals_sec["issues"]
    assert "print_furniture_excluded:pagebreak" in cals_sec["issues"]
    assert "unknown_element:comps-dtd:alienWidget" in cals_sec["issues"]


def test_enacted_public_law_defends_against_private_law_and_stat_volume_upper():
    assert _enacted_public_law("115", "1", ("Private Law 115–1",)) == (None, None)
    assert _enacted_public_law("115", "1", ("Pvt. L. 115-1",)) == (None, None)
    assert _enacted_public_law("115", "1", ("Public Law 115–1",)) == ("115-1", "115-public-1")
    assert _statutes_at_large_cite(("76a stat. 999, as amended",)) == "76A Stat. 999"


def test_parser_version_changes_with_reader_version_and_source_modules(monkeypatch):
    baseline = comps_pipeline._parser_version()
    assert baseline.startswith(f"{READER_VERSION}:sha256:")

    monkeypatch.setattr(comps_transform, "READER_VERSION", "statute-compilations-uslm-v2")
    bumped_reader = comps_pipeline._parser_version()
    assert bumped_reader != baseline
    assert bumped_reader.startswith("statute-compilations-uslm-v2:sha256:")


def _wire_remote_store(monkeypatch: pytest.MonkeyPatch, store: Store, base_url: str = "https://example.test") -> None:
    """Wire R2 client + public HTTP reads against an in-memory ``Store``."""
    monkeypatch.setenv("R2_PUBLIC_URL", base_url)
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "fake")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "fake")
    monkeypatch.setenv("R2_BUCKET_NAME", "spicy-regs")
    monkeypatch.setattr(r2, "get_r2_client", lambda: store)
    monkeypatch.setattr(r2, "verified_target_client", lambda: (store, "spicy-regs"))

    def _bounded_get(url: str, *, allow_missing: bool = True, **_kwargs):
        key = url.removeprefix(base_url.rstrip("/") + "/")
        if key not in store.objects:
            if allow_missing:
                return None
            raise pub.PublicationError(f"Missing remote object: {key}")
        return store.objects[key]

    def _fetch_member(url: str, member: pub.Member, dest: Path, label: str = ""):
        key = member.path
        if key not in store.objects:
            return None
        raw = store.objects[key]
        digest = "sha256:" + hashlib.sha256(raw).hexdigest()
        if (member.sha256 is not None and digest != member.sha256) or (
            member.byte_size is not None and len(raw) != member.byte_size
        ):
            raise pub.PublicationError(f"Digest mismatch fetching {label or key}")
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(raw)
        from spicy_regs.local_data import file_state_from_stat

        return pub.DownloadedMember(sha256=digest, byte_size=len(raw), state=file_state_from_stat(dest.lstat()))

    monkeypatch.setattr(pub, "_bounded_get", _bounded_get)
    monkeypatch.setattr(pub, "fetch_member", _fetch_member)


def test_statute_compilations_rollup_dry_run_enforces_hash_only_and_receipts_free(tmp_path: Path, monkeypatch):
    url = statute_compilations_archive_locator()
    expected_sha = "sha256:" + hashlib.sha256(SAMPLE_ZIP).hexdigest()

    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == url
        return httpx.Response(200, headers={"content-type": "application/zip"}, stream=httpx.ByteStream(SAMPLE_ZIP))

    transport = httpx.MockTransport(handler)
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))

    out_dir = tmp_path / "run1"
    rollup = StatuteCompilationsRollup(output_dir=out_dir, skip_upload=True)
    rollup.transport = transport
    rollup.run()

    # Outputs exist with exact schemas, strictly receipts-free.
    assert not list(out_dir.rglob("*etl_receipts*"))
    gen_parquets = {p.name: p for p in (out_dir / "generations").rglob("*.parquet")}
    assert set(gen_parquets) == {f"{COMPILATIONS}.parquet", f"{SECTIONS}.parquet"}
    assert pq.read_schema(gen_parquets[f"{COMPILATIONS}.parquet"]).equals(SCHEMAS[COMPILATIONS])
    assert pq.read_schema(gen_parquets[f"{SECTIONS}.parquet"]).equals(SCHEMAS[SECTIONS])

    # Evidence journal enforces policy='hash_only' with zero retained blobs in source-evidence/blobs/.
    journals = list((out_dir / "source-evidence").rglob(JOURNAL))
    assert len(journals) == 1
    events = [json.loads(line) for line in journals[0].read_text().splitlines() if line.strip()]
    (cap,) = [e for e in events if e["event"] == "capture" and e.get("stage") == comps_pipeline.STAGE]
    assert cap["evidence_policy"] == comps_pipeline.EVIDENCE_POLICY
    assert cap["parser_version"] == comps_pipeline._parser_version()
    assert cap["body_retained"] is False
    assert cap["sha256"] == expected_sha
    assert "blob_member" not in cap
    assert not list((out_dir / "source-evidence").rglob("blobs/sha256/*"))

    (built_ev,) = [e for e in events if e["event"] == "statute-compilations-built"]
    assert (built_ev["compilations"], built_ev["sections"], built_ev["reader_version"]) == (4, 4, READER_VERSION)


def test_statute_compilations_rollup_full_publish_lifecycle_unchanged_impl_and_parser_bumps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """End-to-end Store lifecycle:
    1. First publish: 0 source-evidence blobs, etlReceipts absent.
    2. Unchanged rerun: 0 writes, 0 new generations.
    3. implementation_id() bump on unchanged COMPS.zip: fresh rebuild without calling r2.download_members.
    4. parser_version bump on unchanged COMPS.zip: fresh rebuild without calling r2.download_members.
    """
    url = statute_compilations_archive_locator()
    comps_sha_hex = hashlib.sha256(SAMPLE_ZIP).hexdigest()
    store = Store()
    _wire_remote_store(monkeypatch, store)
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))

    def forbid_download_members(key: str, directory: Path):
        pytest.fail(f"r2.download_members({key!r}) must never be called for statute-compilations rebuild/unchanged")

    monkeypatch.setattr(r2, "download_members", forbid_download_members)

    build_calls = 0
    real_build_tables = comps_pipeline.build_tables

    def counted_build_tables(*args, **kwargs):
        nonlocal build_calls
        build_calls += 1
        return real_build_tables(*args, **kwargs)

    monkeypatch.setattr(comps_pipeline, "build_tables", counted_build_tables)

    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == url
        return httpx.Response(200, headers={"content-type": "application/zip"}, stream=httpx.ByteStream(SAMPLE_ZIP))

    transport = httpx.MockTransport(handler)
    impl_v1 = "urn:spicy-regs:implementation:sha256:" + "1" * 64
    impl_v2 = "urn:spicy-regs:implementation:sha256:" + "2" * 64
    monkeypatch.setattr(generations, "implementation_id", lambda: impl_v1)

    # (1) First publish
    run1 = StatuteCompilationsRollup(output_dir=tmp_path / "run1", skip_upload=False)
    run1.transport = transport
    run1.run()

    assert build_calls == 1
    index1 = pub.parse_index(store.objects[pub.INDEX_V2_KEY])
    fam1 = index1["families"][comps_pipeline.FAMILY]
    assert set(fam1["tables"]) == {f"{COMPILATIONS}.parquet", f"{SECTIONS}.parquet"}
    assert "etlReceipts" not in fam1
    assert not any("etl_receipts" in key for key in store.objects)
    assert not any(key.startswith("source-evidence/blobs/") for key in store.objects)
    root1 = json.loads(store.objects[f"{fam1['prefix']}/artifact.json"])
    assert root1["producer"]["implementationId"] == impl_v1
    writes_after_run1 = len(store.writes)
    gen_prefixes_after_run1 = {
        key.split("/")[2] for key in store.objects if key.startswith(f"generations/{comps_pipeline.FAMILY}/")
    }
    assert len(gen_prefixes_after_run1) == 1

    # (2) Unchanged rerun -> 0 writes, 0 new generations, build_tables not called
    run2 = StatuteCompilationsRollup(output_dir=tmp_path / "run2", skip_upload=False)
    run2.transport = transport
    run2.run()

    assert build_calls == 1
    assert len(store.writes) == writes_after_run1
    index2 = pub.parse_index(store.objects[pub.INDEX_V2_KEY])
    assert index2["families"][comps_pipeline.FAMILY]["artifactDigest"] == fam1["artifactDigest"]
    gen_prefixes_after_run2 = {
        key.split("/")[2] for key in store.objects if key.startswith(f"generations/{comps_pipeline.FAMILY}/")
    }
    assert gen_prefixes_after_run2 == gen_prefixes_after_run1

    # (3) implementation_id() bump on unchanged COMPS.zip -> fresh rebuild directly from ZIP, never download_members
    monkeypatch.setattr(generations, "implementation_id", lambda: impl_v2)
    run3 = StatuteCompilationsRollup(output_dir=tmp_path / "run3", skip_upload=False)
    run3.transport = transport
    run3.run()

    assert build_calls == 2
    assert len(store.writes) > writes_after_run1
    index3 = pub.parse_index(store.objects[pub.INDEX_V2_KEY])
    fam3 = index3["families"][comps_pipeline.FAMILY]
    assert fam3["artifactDigest"] != fam1["artifactDigest"]
    root3 = json.loads(store.objects[f"{fam3['prefix']}/artifact.json"])
    assert root3["producer"]["implementationId"] == impl_v2
    # COMPS.zip itself is NEVER uploaded to source-evidence/blobs/ (only prior artifact.json lineage metadata is).
    assert f"source-evidence/blobs/sha256/{comps_sha_hex}" not in store.objects
    ev3_pin = next(item for item in root3["inputs"] if item["role"] == "source-evidence")
    ev3_events = [json.loads(line) for line in pub.load_evidence_journal("https://example.test", ev3_pin).splitlines() if line.strip()]
    (cap3,) = [e for e in ev3_events if e["event"] == "capture" and e.get("stage") == comps_pipeline.STAGE]
    assert cap3["body_retained"] is False and "blob_member" not in cap3
    writes_after_run3 = len(store.writes)

    # (4) parser_version bump on unchanged COMPS.zip (same implementation_id) -> fresh rebuild, never download_members
    bumped_parser = f"{READER_VERSION}:sha256:" + "f" * 64
    monkeypatch.setattr(comps_pipeline, "_parser_version", lambda: bumped_parser)
    run4 = StatuteCompilationsRollup(output_dir=tmp_path / "run4", skip_upload=False)
    run4.transport = transport
    run4.run()

    assert build_calls == 3
    assert len(store.writes) > writes_after_run3
    index4 = pub.parse_index(store.objects[pub.INDEX_V2_KEY])
    fam4 = index4["families"][comps_pipeline.FAMILY]
    assert fam4["artifactDigest"] != fam3["artifactDigest"]
    assert f"source-evidence/blobs/sha256/{comps_sha_hex}" not in store.objects
    # Confirm published run4 evidence journal records the bumped parser_version and hash_only non-retention.
    root4 = json.loads(store.objects[f"{fam4['prefix']}/artifact.json"])
    ev_pin = next(item for item in root4["inputs"] if item["role"] == "source-evidence")
    ev_journal_bytes = pub.load_evidence_journal("https://example.test", ev_pin)
    ev4_events = [json.loads(line) for line in ev_journal_bytes.splitlines() if line.strip()]
    (cap4,) = [e for e in ev4_events if e["event"] == "capture" and e.get("stage") == comps_pipeline.STAGE]
    assert cap4["parser_version"] == bumped_parser
    assert cap4["evidence_policy"] == comps_pipeline.EVIDENCE_POLICY
    assert cap4["body_retained"] is False and "blob_member" not in cap4


def test_statute_compilations_wiring_workflow_freshness_and_dictionary():
    assert comps_pipeline.FAMILY not in local_publication.LOCAL_FAMILIES
    assert {COMPILATIONS, SECTIONS} <= set(dd.TABLES)
    assert {COMPILATIONS, SECTIONS} <= dd.MCP_QUERYABLE
    assert comps_pipeline.FAMILY in freshness.FAMILY_CADENCE

    wf_path = REPO_ROOT / ".github" / "workflows" / "rollup-statute-compilations.yml"
    wf = yaml.safe_load(wf_path.read_text())
    assert wf["permissions"] == {"contents": "read", "actions": "read"}
    assert wf["jobs"]["run"]["with"]["command"] == "run-rollup-statute-compilations"
    triggers = wf.get("on", wf.get(True))
    # Dispatch-only until a hosted rehearsal passes (enforced by test_source_refresh_rollups.py too).
    assert set(triggers) == {"workflow_dispatch"}
    assert triggers["workflow_dispatch"]["inputs"]["skip_upload"]["default"] is True
