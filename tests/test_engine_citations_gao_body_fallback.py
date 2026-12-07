"""Verify GAO field precedence through the normal Parquet reader and writer."""

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms import build_engine_citations as engine


ID_COLUMNS = {"gao_reports": "report_id", "gao_decisions": "decision_number"}
PREFERRED_QUOTE = "42 U.S.C. 7411"
FALLBACK_QUOTE = "5 U.S.C. 706"
TITLE_QUOTE = "31 U.S.C. 3553"
ABSTRACT_QUOTE = "28 U.S.C. 1491"
PREFERRED = f"Café finding cites {PREFERRED_QUOTE}."
FALLBACK = f"Café analysis cites {FALLBACK_QUOTE}."
TITLE = f"Consideration of {TITLE_QUOTE}"
ABSTRACT = f"The abstract cites {ABSTRACT_QUOTE}."


def _input_rows(table, schema_kind):
    is_report = table == "gao_reports"
    cases = [(None, FALLBACK, "body", FALLBACK_QUOTE, "5-706")]
    if schema_kind == "both-columns":
        cases = [
            (PREFERRED, FALLBACK, "body", PREFERRED_QUOTE, "42-7411"),
            (None, FALLBACK, "body", FALLBACK_QUOTE, "5-706"),
            ("", FALLBACK, "body", FALLBACK_QUOTE, "5-706"),
            ("\t \x00\n", FALLBACK, "body", FALLBACK_QUOTE, "5-706"),
        ]
    cases.append(("", "", "summary", TITLE_QUOTE, "31-3553"))
    for index, (preferred, fallback, role, quote, key) in enumerate(cases, 1):
        identity = f"gao-26-10790{index}" if is_report else f"B-42690{index}"
        yield (
            {
                ID_COLUMNS[table]: identity,
                "body_text": preferred,
                "text_content": fallback,
                "title": TITLE,
                "abstract": None,
            },
            (identity, role, quote, key, preferred if preferred == PREFERRED else fallback or None),
        )
    if is_report:
        yield (
            {
                "report_id": "gao-26-107999",
                "body_text": "\t",
                "text_content": "",
                "title": TITLE,
                "abstract": ABSTRACT,
            },
            ("gao-26-107999", "summary", ABSTRACT_QUOTE, "28-1491", None),
        )


@pytest.mark.parametrize("rigor", ["strict", "balanced", "permissive"])
@pytest.mark.parametrize("schema_kind", ["both-columns", "legacy-only"])
def test_gao_body_column_precedence(tmp_path, rigor, schema_kind):
    expected = {}
    for table, id_column in ID_COLUMNS.items():
        cases = list(_input_rows(table, schema_kind))
        columns = [id_column, "title", "text_content"]
        if schema_kind == "both-columns":
            columns.append("body_text")
        if table == "gao_reports":
            columns.append("abstract")
        schema = pa.schema([(name, pa.string()) for name in columns])
        pq.write_table(
            pa.Table.from_pylist([row for row, _ in cases], schema=schema),
            tmp_path / f"{table}.parquet",
        )
        expected.update({(table, item[0]): item[1:] for _, item in cases})

    result = engine.build_engine_citations(
        engine.iter_selected_corpora(corpora=tuple(ID_COLUMNS), input_dir=tmp_path),
        tmp_path / "indexes",
        citation_rigor=rigor,
        workers=1,
    )
    docs = {
        (row["source_id"], row["member_key"]): row
        for row in pq.read_table(result.documents_path).to_pylist()
    }
    assert result.passages_path is not None
    passages = pq.read_table(result.passages_path).to_pylist()

    assert set(docs) == set(expected)
    assert len(expected) == (11 if schema_kind == "both-columns" else 5)
    for identity, (role, quote, key, expected_body) in expected.items():
        row = docs[identity]
        assert (row["body"] or None) == expected_body
        source = expected_body if role == "body" else ABSTRACT if quote == ABSTRACT_QUOTE else TITLE
        assert row[role] == source
        start = source.index(quote)
        end = start + len(quote)
        selector = f"usc_section:{key}"
        assert row["cited_reference"] == [selector]
        occurrence, = json.loads(row["citation_occurrences"])
        assert (occurrence["cited_reference"], occurrence["source_field"]) == (selector, role)
        assert (occurrence["span_start"], occurrence["span_end"], occurrence["matched_text"]) == (start, end, quote)
        assert row[role][start:end] == quote
        matching_passages = [
            passage for passage in passages
            if (passage["source_id"], passage["member_key"]) == identity and selector in passage["cited_reference"]
        ]
        assert len(matching_passages) == 1
        assert matching_passages[0]["source_field"] == role
        assert matching_passages[0]["char_start"] <= start < end <= matching_passages[0]["char_end"]
