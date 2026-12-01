"""Build and query a deterministic v3 pack with the installed RefSpec wheel."""

import json
import sqlite3
from contextlib import closing
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory

from spicy_regs.refspec_tools import explain_identifier

AGENCIES_SCHEME = "urn:ref:atlas-resource-scheme:us-civic-agencies"
TOPICS_SCHEME = "https://example.invalid/vocab/topics"
AGENCY_LABEL = "Food and Nutrition Service"
AGENCY_ID = "urn:ref:federal-register-agency:200"
TRANSITION = {"id": "urn:fixture:successor", "label": "Fixture successor", "effectiveDate": "2000-01-01"}


def build_fixture_pack(path: Path) -> None:
    """Use the pinned wheel's SQL schema without its offline build dependencies."""
    schema = import_module("refspec.atlas.vocabulary_pack_build")
    with closing(sqlite3.connect(path)) as conn, conn:
        schema._build_schema(conn)
        conn.executemany("INSERT INTO pack_meta VALUES (?, ?)", {
            "record_type": "AtlasVocabularyPack",
            "schema_version": "3",
            "policy_version": "3",
            "pack_profile": "us-civic-core",
            "pack_id": "urn:fixture:pack",
            "source_view_id": "urn:fixture:view",
            "source_manifest_digest": "sha256:" + "1" * 64,
            "schemes_json": json.dumps([AGENCIES_SCHEME, TOPICS_SCHEME]),
            "languages_json": '["en"]',
            "supplemental_sha256_json": json.dumps({"agencyRegistryView": "sha256:" + "2" * 64}),
        }.items())
        conn.executemany("INSERT INTO schemes VALUES (?, ?)", [(1, AGENCIES_SCHEME), (2, TOPICS_SCHEME)])
        conn.execute("INSERT INTO releases VALUES (1, 'urn:fixture:release')")
        conn.execute("INSERT INTO uri_prefixes VALUES (0, '')")
        conn.executemany(
            "INSERT INTO resources VALUES (?, ?, ?, 1, ?, 0, ?, NULL, ?, ?, 1)",
            [(1, AGENCY_ID, 1, "Administers nutrition programs.", "urn:fixture:agency", AGENCY_LABEL, 2),
             (2, "urn:fixture:school-meals", 2, "Meals served at school.", "urn:fixture:topic", "School meals", 1)],
        )
        for rid, rank, label, role in [
            (1, 0, AGENCY_LABEL, "preferred"), (1, 1, "FNS", "alternate"), (2, 0, "School meals", "preferred"),
        ]:
            conn.execute("INSERT INTO labels VALUES (?, ?, ?, ?, 0, ?, ?, 'en')",
                         (rid, rank, label.lower(), label, f"urn:fixture:label:{rid}:{rank}", role))
            conn.execute("INSERT INTO label_exact VALUES (?, ?, ?)", (label.lower(), rank, rid))
        conn.executemany(
            "INSERT INTO concepts_bm25(rowid, pref_text, alt_text, def_text) VALUES (?, ?, ?, ?)",
            [(1, AGENCY_LABEL, "FNS", "Administers nutrition programs."),
             (2, "School meals", "", "Meals served at school.")],
        )
        conn.executemany("INSERT INTO vocab_terms(term, doc_freq) VALUES (?, 1)",
                         [(term,) for term in ("and", "fns", "food", "meals", "nutrition", "school", "service")])
        conn.execute("INSERT INTO vocab_terms_trigram(vocab_terms_trigram) VALUES ('rebuild')")
        conn.execute("ALTER TABLE agency_change_events ADD COLUMN successor_org TEXT")
        conn.execute("ALTER TABLE agency_change_events ADD COLUMN successor_label TEXT")
        conn.execute(
            """INSERT INTO agency_change_events
            VALUES ('urn:fixture:event', ?, 'successor', ?, '[]', NULL, NULL, ?, ?)""",
            (AGENCY_ID, TRANSITION["effectiveDate"], TRANSITION["id"], TRANSITION["label"]),
        )


def main() -> None:
    runtime = import_module("refspec.atlas.vocabulary_pack")
    with TemporaryDirectory() as directory:
        path = Path(directory) / "pack.sqlite"
        build_fixture_pack(path)
        with runtime.AtlasVocabularyPack.open(path) as reader:
            assert reader.schema_version == "3"
            found = reader.lookup_with_meta_sync(AGENCY_LABEL, schemes=(AGENCIES_SCHEME,), limit=1)
            assert found["tier"] == "exact" and [row["id"] for row in found["concepts"]] == [AGENCY_ID]
            assert not reader.lookup_sync(AGENCY_LABEL, schemes=(TOPICS_SCHEME,))
    omb = explain_identifier("OMB Control No. 0581-0006")
    assert omb["status"] == "explained"
    assert [row["reference"] for row in omb["omb_inventory"]["requests"]] == ["202308-0581-004"]
    assert explain_identifier("OMB No. 1615-0040")["subject"] == "1615-0040"
    assert explain_identifier("OMB No.1615-0047")["subject"] == "1615-0047"
    assert explain_identifier("0581-0006")["status"] == "ambiguous"
    assert explain_identifier("OMB Control No. 0000-0000")["status"] == "not_in_inventory"


if __name__ == "__main__":
    main()
