"""Build a version-specific attachment sidecar from a checked comment read stage."""

import argparse
import hashlib
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic

import duckdb

from spicy_regs.parquet_layout import write_query


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def build(stage, receipt, destination):
    started = monotonic()
    control = json.loads(receipt.read_bytes())
    if (
        control["profile"] != "attachments"
        or control["record_shape"] != "s5"
        or not all(control["checks"].values())
        or digest(stage) != control["file"]["sha256"]
    ):
        raise ValueError("Input differs from the checked attachment stage")
    if destination.exists():
        raise FileExistsError(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with (
        TemporaryDirectory(dir=destination.parent) as temp,
        duckdb.connect(config={"threads": 2, "memory_limit": "1500MB"}) as con,
    ):
        work = Path(temp)
        release = work / "release"
        release.mkdir()
        con.execute("SET temp_directory=?", [str(work / "spill")])
        con.execute("SET preserve_insertion_order=false")
        con.read_parquet(str(stage)).create_view("source")
        con.execute(
            """COPY (SELECT comment_id, modify_date, attachments_json, hash(comment_id)%128 AS bucket
                       FROM source) TO ? (FORMAT PARQUET, PARTITION_BY(bucket), COMPRESSION ZSTD)""",
            [str(work / "input")],
        )
        for folder in ("coverage", "attachments"):
            (work / folder).mkdir()
        for part in sorted((work / "input").iterdir()):
            con.read_parquet(str(part / "*.parquet")).create_view("copies", replace=True)
            con.execute("""CREATE OR REPLACE TEMP TABLE versions AS
                SELECT comment_id, modify_date, count(*) AS source_copies,
                       count(DISTINCT attachments_json) + (count(*) > count(attachments_json))::INT AS variants,
                       min(attachments_json) AS payload FROM copies GROUP BY comment_id, modify_date""")
            if con.sql("""SELECT 1 FROM versions WHERE nullif(comment_id,'') IS NULL OR nullif(modify_date,'') IS NULL
                          OR (payload IS NOT NULL AND json_type(payload) <> 'ARRAY') LIMIT 1""").fetchone():
                raise ValueError("Invalid identity, version or attachment list")
            coverage = work / "coverage" / (part.name + ".parquet")
            attachments = work / "attachments" / (part.name + ".parquet")
            con.sql("""SELECT comment_id, modify_date, source_copies, CASE WHEN variants>1 THEN 'conflict'
                       WHEN payload IS NULL THEN 'unstated' WHEN json_array_length(payload)=0 THEN 'empty'
                       ELSE 'present' END AS observation,
                       CASE WHEN variants=1 THEN json_array_length(payload) END AS attachment_count
                       FROM versions ORDER BY comment_id, modify_date""").write_parquet(
                str(coverage), compression="zstd"
            )
            con.sql("""WITH items AS (SELECT comment_id, modify_date, generate_subscripts(items,1)-1 AS attachment_index, unnest(items) AS a
                       FROM (SELECT comment_id,modify_date,from_json(payload, '["JSON"]') AS items FROM versions WHERE variants=1 AND payload IS NOT NULL))
                       SELECT comment_id, modify_date, attachment_index, a->>'attachment_id' AS attachment_id,
                       a->>'title' AS title, (a->>'docOrder')::BIGINT AS doc_order, a->>'modifyDate' AS attachment_modify_date,
                       a->>'restrictReason' AS restrict_reason, a->>'restrictReasonType' AS restrict_reason_type,
                       a->>'agencyNote' AS agency_note, from_json(a->'authors','["VARCHAR"]') AS authors,
                       a->>'description' AS description, a->>'docAbstract' AS doc_abstract, a->>'publication' AS publication,
                       list_transform(from_json(a->'formats','[{"url":"VARCHAR","format":"VARCHAR","size":"BIGINT"}]'),
                           f -> struct_pack(url:=f.url,format:=f.format,size:=nullif(f.size,-1))) AS formats,
                       a::VARCHAR AS attachment_json FROM items ORDER BY comment_id,modify_date,attachment_index
                       """).write_parquet(str(attachments), compression="zstd")
            con.read_parquet(str(attachments), hive_partitioning=False).create_view("written", replace=True)
            if con.sql("""WITH lists AS (SELECT comment_id,modify_date,to_json(list(attachment_json::JSON
                        ORDER BY attachment_index)) AS payload FROM written GROUP BY ALL)
                        SELECT 1 FROM (SELECT * FROM versions WHERE variants=1 AND json_array_length(payload)>0) v
                        FULL JOIN lists l USING(comment_id,modify_date)
                        WHERE json(v.payload) IS DISTINCT FROM l.payload LIMIT 1""").fetchone():
                raise ValueError("Sidecar readback differs from stage")
        files = {}
        for folder, filename in (
            ("attachments", "comment_attachments.parquet"),
            ("coverage", "comment_attachment_coverage.parquet"),
        ):
            source = con.read_parquet(str(work / folder / "*.parquet"), hive_partitioning=False)
            path = release / filename
            write_query(source, path)
            con.read_parquet(str(path)).create_view("final_" + folder)
            if source.count("*").fetchone() != con.table("final_" + folder).count("*").fetchone():
                raise ValueError("Consolidated row count differs")
            files[filename] = {"bytes": path.stat().st_size, "sha256": digest(path)}
        stats = con.sql("""SELECT observation,count(*) AS versions,sum(source_copies) AS copies,
                           sum(attachment_count) AS attachments FROM final_coverage GROUP BY observation""").fetchall()
        [(count,)] = con.sql("SELECT count(*) FROM final_attachments").fetchall()
        if sum(row[2] for row in stats) != control["rows"] or sum(row[3] or 0 for row in stats) != count:
            raise ValueError("Coverage totals differ from stage or attachments")
        result = {
            "source_sha256": control["file"]["sha256"],
            "staging_sha256": digest(receipt),
            "source_copies": control["rows"],
            "coverage": {k: {"versions": v, "copies": c, "attachments": a} for k, v, c, a in stats},
            "attachment_rows": count,
            "files": files,
            "build_and_check_seconds": round(monotonic() - started, 2),
        }
        (release / "manifest.json").write_text(json.dumps(result, indent=2) + "\n")
        os.rename(release, destination)
        print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("stage", "receipt", "destination"):
        parser.add_argument(arg, type=Path)
    opts = parser.parse_args()
    build(opts.stage, opts.receipt, opts.destination)
