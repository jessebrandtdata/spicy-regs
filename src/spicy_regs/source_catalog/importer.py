"""Offline corpus import without acquisition, source mutation, or guessed mappings."""

from __future__ import annotations

import csv
import hashlib
import json
import os
import re
from datetime import datetime
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from .storage import Inputs, array_items, connect, schema, stable, stored_path


def encoded(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


class Importer:
    def __init__(
        self,
        db,
        inputs: Inputs,
        config: dict,
        *,
        catalog_input: Path | None = None,
        table_inputs_input: Path | None = None,
    ):
        self.db, self.inputs, self.root = db, inputs, inputs.root
        self.catalog_input = catalog_input
        self.table_inputs_input = table_inputs_input
        self.bindings: dict[str, str] = {}
        self.families: dict[str, str] = {}
        self.artifacts: dict[str, set[str]] = {}
        self.expected_files: set[str] = set()
        self.config = config
        self.generated_at = "1970-01-01T00:00:00Z"
        for entry in config.get("collections", []):
            self.collection(entry["id"], entry.get("title", entry["id"]), entry)
            for name in entry.get("source_names", []):
                if name in self.bindings and self.bindings[name] != entry["id"]:
                    raise ValueError(f"Ambiguous source binding: {name}")
                self.bindings[name] = entry["id"]
            for family in entry.get("families", []):
                if family in self.families and self.families[family] != entry["id"]:
                    raise ValueError(f"Ambiguous family binding: {family}")
                self.families[family] = entry["id"]
        for route in config.get("routes", []):
            self.route(route)
        for kind in ["planned", "relationships", "periods", "observations"]:
            for entry in config.get(kind, []):
                self.evidence(entry.get("collection_id"), kind, entry)

    def collection(self, ident: str, title: str, data: dict | None = None) -> str:
        self.db.execute("INSERT OR IGNORE INTO collections VALUES(?,?,?)", (ident, title, encoded(data or {})))
        return ident

    def resolve(self, name: str, *, family: bool = False) -> str:
        mapping = self.families if family else self.bindings
        ident = mapping.get(name) or self.bindings.get(name) or "corpus:" + name
        self.collection(ident, name, {"mapping_status": "unresolved"} if ident.startswith("corpus:") else {})
        return ident

    def route(self, entry: dict) -> None:
        cid = entry["collection_id"]
        self.collection(cid, cid)
        self.db.execute("INSERT OR REPLACE INTO routes VALUES(?,?,?)", (entry["id"], cid, encoded(entry)))

    def evidence(self, cid: str | None, kind: str, entry: dict, *, retained_id: str | None = None) -> None:
        if cid:
            self.collection(cid, cid)
        ident = retained_id or entry.get("id") or kind + ":" + stable(cid, entry)
        if retained_id:
            existing = self.db.execute("SELECT collection_id,kind,data FROM evidence WHERE id=?", (ident,)).fetchone()
            if existing and tuple(existing) != (cid, kind, encoded(entry)):
                raise ValueError("Historical evidence ID already names different data")
        self.db.execute("INSERT OR IGNORE INTO evidence VALUES(?,?,?,?)", (ident, cid, kind, encoded(entry)))

    def file(self, cid: str, name: str, row: dict, *, context: str, reference: str | None = None) -> None:
        sha = row.get("sha256") or row.get("blobRef")
        if sha and not sha.removeprefix("sha256:").isalnum():
            sha = None
        if sha:
            sha = "sha256:" + sha.removeprefix("sha256:")
        size = row.get("bytes", row.get("byteSize"))
        path = stored_path(self.root, reference or "", sha) if reference or sha else None
        status = row.get("status", "held")
        if status in ["advertised", "discovered", "listed"]:
            status = "known-not-acquired"
        if path is None and status not in ["external-by-choice", "known-not-acquired", "receipt-only"]:
            status = "missing-bytes"
        if sha and size is not None:
            existing = self.db.execute("SELECT bytes FROM objects WHERE sha256=?", (sha,)).fetchone()
            if existing and existing[0] != int(size):
                raise ValueError(f"Conflicting decoded sizes for {sha}")
            self.db.execute("INSERT OR IGNORE INTO objects VALUES(?,?)", (sha, int(size)))
        else:
            sha = None
        ident = "file:" + stable(cid, context, name)
        self.expected_files.add(ident)
        data = dict(row, verification="retained-manifest;presence-checked;not-rehashed")
        if path:
            stat = path.stat()
            data["encoded_bytes"] = stat.st_size
            data["presence_mtime_ns"] = stat.st_mtime_ns
        self.db.execute(
            "INSERT OR REPLACE INTO files VALUES(?,?,?,?,?,?,?,?,?)",
            (ident, cid, row.get("route_id"), name, status, sha, size, str(path) if path else reference, encoded(data)),
        )

    def tsv(self, name: str):
        override = self.table_inputs_input if name == "table-inputs.tsv" else None
        with self.inputs.pin(override or self.root / name).open(encoding="utf-8", newline="") as stream:
            reader = csv.DictReader(stream, delimiter="\t", strict=bool(override))
            if override:
                fields = reader.fieldnames or []
                if (
                    len(fields) != len(set(fields))
                    or any(not field.strip() for field in fields)
                    or not {"table", "family"}.issubset(fields)
                ):
                    raise ValueError("Table-inputs overlay requires unique headers including table and family")
            for row in reader:
                if override and (
                    None in row
                    or any(value is None for value in row.values())
                    or not row["table"].strip()
                    or not row["family"].strip()
                ):
                    raise ValueError("Malformed table-inputs overlay row")
                yield row

    def run(self) -> None:
        catalog = self.inputs.json(self.catalog_input or self.root / "catalog.json")
        if self.catalog_input:
            if not isinstance(catalog, dict) or not isinstance(catalog.get("families"), dict):
                raise ValueError("Catalog overlay requires an object with a families object")
            if ("format" in catalog or "version" in catalog) and (
                catalog.get("format") != "spicyregs-local-source-collection" or catalog.get("version") != 2
            ):
                raise ValueError("Unsupported catalog overlay format/version")
            for family, data in catalog["families"].items():
                if not isinstance(family, str) or not family.strip() or not isinstance(data, dict):
                    raise ValueError("Malformed catalog overlay family")
                for field in ["tables", "source_artifacts"]:
                    values = data.get(field, [])
                    if not isinstance(values, list) or any(
                        not isinstance(value, str) or not value.strip() for value in values
                    ):
                        raise ValueError(f"Malformed catalog overlay {field}")
        self.generated_at = catalog.get("updated_at") or catalog.get("assembled_at") or self.generated_at
        for family, data in catalog.get("families", {}).items():
            cid = self.resolve(family, family=True)
            self.evidence(cid, "family", dict(data, family=family))
            for table in data.get("tables", []):
                row = {
                    "id": table.removesuffix(".parquet"),
                    "family": family,
                    "artifact_digest": data.get("current_generation"),
                    "status": "published-with-baseline" if data.get("baselines") else "publication-pinned",
                    "coverage_note": data.get("source_coverage_note"),
                }
                self.db.execute("INSERT OR REPLACE INTO tables VALUES(?,?,?,?)", (row["id"], cid, family, encoded(row)))
            for artifact in data.get("source_artifacts", []):
                self.artifacts.setdefault(artifact, set()).add(cid)
        for row in self.tsv("sources.tsv"):
            cid = self.resolve(row["identity"]) if row["kind"] == "download-collection" else self.resolve(row["name"])
            self.evidence(cid, "source_inventory", row)
            if row.get("identity", "").startswith("sha256:"):
                self.artifacts.setdefault(row["identity"], set()).add(cid)
            if row["kind"] == "processing-receipt":
                self.file(
                    cid, row.get("path") or row["name"], row, context="source-inventory", reference=row.get("path")
                )
        for row in self.tsv("table-inputs.tsv"):
            cid = self.resolve(row["family"], family=True)
            self.evidence(cid, "table_input", row)
            for parent in row.get("parent_tables", "").split(";"):
                if parent:
                    self.evidence(
                        cid, "relationships", {"kind": "derived-from", "from_id": row["table"], "to_id": parent}
                    )
            for baseline in row.get("baseline_paths", "").split(";"):
                if baseline:
                    self.evidence(cid, "baseline", {"path": baseline, "table": row["table"]})
            for receipt in row.get("receipt_paths", "").split(";"):
                if receipt:
                    self.evidence(cid, "processing_receipt", {"path": receipt, "table": row["table"]})
        for item in catalog.get("lineage", []):
            cid = self.resolve(item["family"], family=True)
            self.db.execute(
                "INSERT OR IGNORE INTO lineage VALUES(?,?,?)", ("lineage:" + stable(item), cid, encoded(item))
            )
        for item in catalog.get("missing_historical_roots", []):
            cid = self.resolve(item["family"], family=True)
            self.file(cid, item["digest"], {"status": "receipt-only", **item}, context="missing-historical-root")
        for path in sorted((self.root / "collections").glob("*/files.json")):
            manifest = self.inputs.json(path)
            cid = self.bindings.get(manifest["id"]) or self.resolve(manifest["id"])
            collection_data = json.loads(
                self.db.execute("SELECT data FROM collections WHERE id=?", (cid,)).fetchone()[0]
            )
            if manifest.get("label") and collection_data.get("mapping_status") == "unresolved":
                self.db.execute("UPDATE collections SET title=? WHERE id=?", (manifest["label"], cid))
            self.evidence(cid, "collection_manifest", {k: v for k, v in manifest.items() if k != "files"})
            for position, item in enumerate(manifest.get("files", [])):
                self.file(
                    cid,
                    item["path"],
                    item,
                    context=f"{manifest['id']}:{position}",
                    reference=item.get("object") or str(path.parent.relative_to(self.root) / item["path"]),
                )
        # The cached member DB is only a cross-check. Authoritative current roots and
        # every current member manifest drive the import, including post-cache additions.
        for base in ["source-evidence", "source-native"]:
            for path in sorted((self.root / base).glob("*/artifact.json")):
                artifact = self.inputs.json(path)
                aid = artifact["artifactDigest"]
                family = artifact.get("spec", {}).get("family") or artifact.get("spec", {}).get("sourceFamily")
                route_id = self.config.get("source_routes", {}).get(artifact.get("spec", {}).get("sourceSystemId"))
                linked = self.artifacts.get(aid) or {self.resolve(family, family=True) if family else self.resolve(aid)}
                cid = min(linked)
                if route_id:
                    route_owner = self.db.execute("SELECT collection_id FROM routes WHERE id=?", (route_id,)).fetchone()
                    if not route_owner:
                        raise ValueError(f"Unknown configured source route: {route_id}")
                    cid = route_owner[0]
                for linked_cid in sorted(linked):
                    self.evidence(
                        linked_cid,
                        "artifact_input_link",
                        {
                            "artifact_digest": aid,
                            "holdings_collection_id": cid,
                            "basis": "catalog-source-artifact-binding",
                        },
                    )
                self.evidence(cid, "source_artifact", artifact)
                scopes = path.parent / "records/scopes.jsonl"
                if scopes.is_file():
                    with self.inputs.pin(scopes).open() as stream:
                        for line in stream:
                            if not line.strip():
                                continue
                            scope = json.loads(line)
                            self.evidence(cid, "scope", dict(scope, artifact_digest=aid))
                            fields = scope.get("fields", scope)
                            if fields.get("publishedFrom") or fields.get("publishedThrough"):
                                self.evidence(
                                    cid,
                                    "periods",
                                    {
                                        "id": "period:" + stable(aid, scope),
                                        "kind": "publication-date",
                                        "label": str(fields.get("publishedFrom", "?"))
                                        + " to "
                                        + str(fields.get("publishedThrough", "?")),
                                        "start": fields.get("publishedFrom"),
                                        "end": fields.get("publishedThrough"),
                                        "basis": "requested-scope",
                                        "artifact_digest": aid,
                                        "route_id": route_id,
                                    },
                                )
                for descriptor in artifact.get("memberManifests", []):
                    member_path = stored_path(path.parent, descriptor["objectKey"], descriptor.get("sha256"))
                    if not member_path:
                        self.evidence(
                            cid, "import_error", {"status": "missing-bytes", "artifact": aid, "descriptor": descriptor}
                        )
                        continue
                    for position, item in enumerate(array_items(self.inputs, member_path, "members")):
                        object_key = (
                            item.get("objectKey") or item.get("blobRef") or item.get("sha256") or f"member-{position}"
                        )
                        reference = str(path.parent.relative_to(self.root) / object_key)
                        self.file(
                            cid,
                            object_key,
                            dict(item, route_id=route_id) if route_id else item,
                            context=f"{aid}:{descriptor['objectKey']}:{position}",
                            reference=reference,
                        )
        for key, kind in [
            ("local_artifact_index", "local_artifact"),
            ("download_collections", "download_collection"),
            ("retained_processing_receipts", "processing_receipt"),
        ]:
            if catalog.get(key) and (self.root / catalog[key]).is_file():
                value = self.inputs.json(self.root / catalog[key])
                rows = value if isinstance(value, list) else value.get("artifacts", value.get("collections", []))
                for item in rows:
                    cid = self.resolve(
                        item.get("family") or item.get("id") or item.get("digest", "unclassified"),
                        family=bool(item.get("family")),
                    )
                    self.evidence(cid, kind, item)
                    if kind == "processing_receipt" and item.get("relative_path"):
                        self.file(cid, item["relative_path"], item, context=kind, reference=item["relative_path"])
        for extra in ["metadata/baseline-files.json", "metadata/external-dependencies.json"]:
            extra_path = self.root / extra
            if extra_path.is_file():
                value = self.inputs.json(extra_path)
                self.evidence(None, extra_path.stem, {"value": value})
                rows = value if isinstance(value, list) else value.get("files", value.get("dependencies", []))
                if extra_path.stem == "external-dependencies" and isinstance(value, dict):
                    rows = [
                        dict(item, id=key, status="external-by-choice")
                        for key, item in value.items()
                        if isinstance(item, dict)
                    ]
                for item in rows:
                    if not isinstance(item, dict):
                        continue
                    cid = self.resolve(
                        item.get("family") or item.get("id") or "external", family=bool(item.get("family"))
                    )
                    self.evidence(cid, extra_path.stem, item)
                    if item.get("status") == "external-by-choice":
                        self.file(cid, item.get("upstream", item.get("id", "external")), item, context=extra)
                    reference = item.get("relative_path") or item.get("path")
                    if reference and item.get("sha256"):
                        self.file(cid, reference, item, context=extra, reference=reference)
        self.evidence(None, "corpus_catalog", {k: v for k, v in catalog.items() if k not in ["families", "lineage"]})

    def publication_observation(self, selection: dict) -> None:
        """Retain a digest-bound publication capture without replacing historical inventory or measurements."""
        if selection.get("format") != "spicy-retained-publication-selection" or selection.get("version") != 1:
            raise ValueError("Unsupported retained publication selection")

        def pinned(pin):
            path = self.inputs.pin(Path(pin["path"]))
            if self.inputs.pins[str(path)] != {"sha256": pin["sha256"], "bytes": pin["bytes"]}:
                raise ValueError("Retained publication input pin mismatch")
            return path

        def timestamp(value):
            if (
                not isinstance(value, str)
                or not re.fullmatch(
                    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:Z|[+-][0-9]{2}:[0-9]{2})",
                    value,
                )
                or datetime.fromisoformat(value.replace("Z", "+00:00")).tzinfo is None
            ):
                raise ValueError("Timezone-qualified publication timestamp required")
            return value

        def digest(value):
            if not isinstance(value, str) or not re.fullmatch(r"sha256:[a-f0-9]{64}", value):
                raise ValueError("Invalid publication digest")
            return value

        def relative(value):
            if (
                not isinstance(value, str)
                or not value
                or re.search(r"[\\%?#:]", value)
                or any(part in ("", ".", "..") for part in value.split("/"))
            ):
                raise ValueError("Invalid publication member path")
            return value

        def count(value):
            if type(value) is not int or value < 0:
                raise ValueError("Invalid publication member count")
            return value

        publication_url = selection["publication_url"]
        parsed_url = urlsplit(publication_url)
        if (
            parsed_url.scheme not in ["http", "https"]
            or not parsed_url.netloc
            or parsed_url.username
            or parsed_url.password
            or parsed_url.query
            or parsed_url.fragment
        ):
            raise ValueError("Credential-free publication URL required")
        publication_pin = selection["publication"]
        publication = self.inputs.json(pinned(publication_pin))
        capture = self.inputs.json(pinned(selection["capture"]))
        bindings = self.inputs.json(pinned(selection["row_bindings"]))
        headers = pinned(selection["headers"]).read_text()
        for pin in selection.get("evidence_inputs", []):
            pinned(pin)
        if publication.get("format") != "spicy-regs-publication" or publication.get("version") != 2:
            raise ValueError("Unsupported retained publication response")
        captured_at = timestamp(capture["observed_at"])
        matches = [
            item
            for item in capture["observations"]
            if item.get("exit_code") == 0
            and item.get("url") == publication_url
            and "sha256:" + item.get("sha256", "").removeprefix("sha256:") == publication_pin["sha256"]
            and item.get("bytes") == publication_pin["bytes"]
        ]
        if len(matches) != 1:
            raise ValueError("Publication capture must bind one successful digest-matched response")
        dates = re.findall(r"^date:\s*(.+)$", headers, re.I | re.M)
        if len(dates) != 1:
            raise ValueError("One retained HTTP Date required")
        server_date = timestamp(parsedate_to_datetime(dates[0].strip()).isoformat())
        if bindings.get("format") != "B-successor-retained-publication-row-bindings" or bindings.get("version") != 1:
            raise ValueError("Unsupported publication row bindings")
        if (
            bindings.get("publication_input") != publication_pin
            or bindings.get("header_input") != selection["headers"]
            or bindings.get("response_http_date", {}).get("utc") != server_date
        ):
            raise ValueError("Publication binding response identity mismatch")
        if bindings.get("client_capture_at") != captured_at:
            raise ValueError("Publication binding capture time mismatch")
        rows = {(row["publication_family"], row["table"]): row for row in bindings["rows"]}
        if len(rows) != len(bindings["rows"]):
            raise ValueError("Duplicate publication row binding")
        seen = set()
        for family, data in publication["families"].items():
            artifact = digest(data["artifactDigest"])
            prefix = relative(data["prefix"])
            published_at = timestamp(data["publishedAt"])
            tables = []
            for table, descriptor in data["tables"].items():
                relative(table)
                key = (family, table)
                seen.add(key)
                row = rows.get(key)
                expected = {
                    "artifact_digest": artifact,
                    "artifact_prefix": prefix,
                    "member_sha256": descriptor.get("sha256"),
                    "member_bytes": descriptor["byteSize"],
                    "member_rows": descriptor["rows"],
                    "partition_members": descriptor.get("members"),
                    "partition_columns": descriptor.get("partitionColumns"),
                    "family_published_at": published_at,
                    "descriptor_locator": ["families", family, "tables", table],
                }
                if row is not None and (
                    "memberManifest" in descriptor
                    or "memberCount" in descriptor
                    or "member_manifest" in row
                    or "member_count" in row
                ):
                    expected["member_manifest"] = descriptor.get("memberManifest")
                    expected["member_count"] = descriptor.get("memberCount")
                if row is None or any(row.get(field) != value for field, value in expected.items()):
                    raise ValueError("Publication row binding does not match retained descriptor")
                current = [
                    {
                        "collection_id": item["collection_id"],
                        "inventory_family": item["family"],
                        "artifact_digest": json.loads(item["data"]).get("artifact_digest"),
                    }
                    for item in self.db.execute(
                        "SELECT * FROM tables WHERE id=? ORDER BY collection_id", (table.removesuffix(".parquet"),)
                    )
                ]
                if row.get("v4_inventory_bindings") != current:
                    raise ValueError("Publication binding does not match selected historical inventory")
                member = {"table": table, "bytes": count(descriptor["byteSize"]), "rows": count(descriptor["rows"])}
                if "members" in descriptor:
                    if "sha256" in descriptor or not descriptor["members"]:
                        raise ValueError("Partitioned publication must identify individual members")
                    columns = descriptor["partitionColumns"]
                    if (
                        not isinstance(columns, list)
                        or not columns
                        or len(set(columns)) != len(columns)
                        or any(not isinstance(column, str) or not column for column in columns)
                    ):
                        raise ValueError("Invalid publication partition columns")
                    for part in descriptor["members"]:
                        if set(part["partition"]) != set(columns) or any(
                            not isinstance(value, str) for value in part["partition"].values()
                        ):
                            raise ValueError("Invalid publication partition values")
                    member["partitionColumns"] = columns
                    member["members"] = [
                        {
                            "key": relative(part["key"]),
                            "sha256": digest(part["sha256"]),
                            "partition": part["partition"],
                            "bytes": count(part["byteSize"]),
                            "rows": count(part["rows"]),
                        }
                        for part in descriptor["members"]
                    ]
                    if len({part["key"] for part in member["members"]}) != len(member["members"]):
                        raise ValueError("Duplicate publication partition member")
                    if (
                        sum(part["bytes"] for part in member["members"]) != member["bytes"]
                        or sum(part["rows"] for part in member["members"]) != member["rows"]
                    ):
                        raise ValueError("Publication partition totals do not reconcile")
                elif "memberManifest" in descriptor:
                    if "sha256" in descriptor:
                        raise ValueError("Partitioned publication must not declare a single-file sha256")
                    columns = descriptor["partitionColumns"]
                    if (
                        not isinstance(columns, list)
                        or not columns
                        or len(set(columns)) != len(columns)
                        or any(not isinstance(column, str) or not column for column in columns)
                    ):
                        raise ValueError("Invalid publication partition columns")
                    manifest = descriptor["memberManifest"]
                    if (
                        not isinstance(manifest, dict)
                        or set(manifest) != {"key", "sha256", "byteSize"}
                        or type(descriptor.get("memberCount")) is not int
                        or descriptor["memberCount"] < 1
                    ):
                        raise ValueError("Invalid externalized publication memberManifest")
                    member["partitionColumns"] = columns
                    member["memberCount"] = descriptor["memberCount"]
                    member["memberManifest"] = {
                        "key": relative(manifest["key"]),
                        "sha256": digest(manifest["sha256"]),
                        "byteSize": count(manifest["byteSize"]),
                    }
                else:
                    member["sha256"] = digest(descriptor["sha256"])
                tables.append(member)
            cid = self.families.get(family)
            family_rows = [row for row in bindings["rows"] if row["publication_family"] == family]
            associated = (
                bool(cid)
                and bool(family_rows)
                and all(
                    row["v4_inventory_bindings"]
                    and all(
                        item["inventory_family"] == family and item["collection_id"] == cid
                        for item in row["v4_inventory_bindings"]
                    )
                    for row in family_rows
                )
            )
            if not associated:
                cid = "publication:" + family
                self.collection(
                    cid, "Retained publication: " + family, {"mapping_status": "unqualified-publication-association"}
                )
            self.evidence(
                cid,
                "publication_observation",
                {
                    "id": "publication:" + stable(cid, publication_pin["sha256"], family, captured_at),
                    "family": family,
                    "captureAt": captured_at,
                    "familyPublishedAt": published_at,
                    "serverDate": server_date,
                    "responseSha256": publication_pin["sha256"],
                    "artifactDigest": artifact,
                    "artifactPrefix": prefix,
                    "associationStatus": "exact-family" if associated else "unqualified",
                    "tables": tables,
                },
            )
        if seen != set(rows):
            raise ValueError("Publication bindings must cover the complete retained response")

    def discovery(self, value: dict) -> None:
        if value.get("format") != "spicy-source-discovery" or value.get("version") != 1:
            raise ValueError("Unsupported discovery format")
        # Exact prior catalog rows retain IDs even when original JSON key order is lost.
        # This fixed metadata kind never reimports files or qualifies processing.
        history = value.get("baseline_history", [])
        if not isinstance(history, list):
            raise ValueError("Historical baseline metadata must be an array")
        for baseline in history:
            if not isinstance(baseline, dict) or not isinstance(baseline.get("value"), (dict, list)):
                raise ValueError("Historical baseline metadata requires a retained value")
            data = {"value": baseline["value"]}
            if (
                not re.fullmatch(r"baseline-files:[a-f0-9]{64}", str(baseline.get("evidence_id", "")))
                or not re.fullmatch(r"sha256:[a-f0-9]{64}", str(baseline.get("prior_catalog_generation", "")))
                or baseline.get("data_sha256") != "sha256:" + hashlib.sha256(encoded(data).encode()).hexdigest()
                or not isinstance(baseline.get("source_locator"), dict)
                or not isinstance(baseline["source_locator"].get("database"), str)
                or not baseline["source_locator"]["database"].strip()
                or baseline["source_locator"].get("table") != "evidence"
                or baseline["source_locator"].get("id") != baseline["evidence_id"]
            ):
                raise ValueError("Historical baseline metadata identity/provenance mismatch")
            self.evidence(None, "baseline-files", data, retained_id=baseline["evidence_id"])
        for item in value.get("collections", []):
            self.collection(item["id"], item.get("title", item["id"]), item)
            self.evidence(item["id"], "publisher_collection_observation", item)
        for item in value.get("routes", []):
            self.route(item)
        for item in value.get("items", []):
            cid = item.get("collection_id")
            if not cid and item.get("route_id"):
                found = self.db.execute("SELECT collection_id FROM routes WHERE id=?", (item["route_id"],)).fetchone()
                cid = found[0] if found else None
            cid = cid or self.resolve("unresolved-discovery")
            self.collection(cid, cid)
            self.file(
                cid,
                item.get("name") or item.get("native_id") or item["id"],
                dict(item, status=item.get("status", "known-not-acquired")),
                context=item.get("version_id") or item["id"],
            )
        observations = {item["id"]: item for item in value.get("observations", []) if item.get("id")}
        observation_targets = {}
        for kind in ["observations", "periods", "errors", "relationships", "planned"]:
            for item in value.get(kind, []):
                cid = item.get("collection_id")
                if not cid and item.get("route_id"):
                    found = self.db.execute(
                        "SELECT collection_id FROM routes WHERE id=?", (item["route_id"],)
                    ).fetchone()
                    cid = found[0] if found else None
                parent_observation = observations.get(item.get("observation_id"), {})
                targets = item.get("collection_ids") or ([cid] if cid else [])
                if kind == "planned" and not targets:
                    raise ValueError("Planned discovery evidence requires a collection or route binding")
                if kind == "errors" and not targets:
                    targets = observation_targets.get(item.get("observation_id"), [])
                if kind in ["observations", "errors"] and not targets:
                    observation_id = item.get("observation_id") or item.get("id") or stable(item)
                    unresolved_id = "inventory-observation:" + observation_id
                    self.collection(
                        unresolved_id,
                        "Unresolved inventory observation",
                        {
                            "mapping_status": "unresolved-observation",
                            "description": "This entry records a discovery scope or parsing failure. It does not establish that a dataset exists.",
                        },
                    )
                    targets = [unresolved_id]
                if kind == "observations" and item.get("id"):
                    observation_targets[item["id"]] = targets
                observation_ref = None
                if kind in ["observations", "errors"] and (
                    item.get("raw") is not None or item.get("raw_xml") is not None
                ):
                    observation_ref = item.get("id") or kind + ":" + stable(item)
                    self.db.execute(
                        "INSERT OR IGNORE INTO evidence VALUES(?,?,?,?)",
                        ("snapshot:" + stable(observation_ref), None, "discovery_snapshot", encoded(item)),
                    )
                for target in targets:
                    entry = {
                        key: value for key, value in item.items() if key not in ["raw", "raw_xml", "collection_ids"]
                    }
                    if kind == "errors":
                        entry.setdefault("status", parent_observation.get("status", "discovery-error"))
                        entry["note"] = (
                            item.get("message")
                            or item.get("error")
                            or item.get("reason")
                            or "Discovery error; see retained evidence."
                        )
                        if parent_observation.get("observed_at"):
                            entry.setdefault("observed_at", parent_observation["observed_at"])
                    if observation_ref:
                        entry["observation_ref"] = observation_ref
                    if len(targets) > 1 and entry.get("id"):
                        entry["id"] += ":" + stable(target)[:16]
                    self.evidence(target, kind, entry)


def build(
    corpus: Path,
    output: Path,
    *,
    config: Path | None = None,
    discovery: Sequence[Path] = (),
    publication_observations: Sequence[Path] = (),
    catalog_input: Path | None = None,
    table_inputs_input: Path | None = None,
    temp_store: str = "file",
    publication_reconciliation: Path | None = None,
    acquisition_receipts: Sequence[str] | None = None,
    include_hosted_acquisitions: bool = False,
) -> dict:
    """Validate and install a local index; a receipt selection indexes only those captures."""
    if temp_store not in {"file", "memory"}:
        raise ValueError("temp_store must be 'file' or 'memory'")
    if (corpus / "raw/snapshot.json").is_file() or (corpus / "raw/acquisitions/sha256").is_dir():
        corpus = corpus / "raw"
    is_raw_archive = (corpus / "snapshot.json").is_file() or (corpus / "acquisitions/sha256").is_dir()
    if include_hosted_acquisitions and not is_raw_archive:
        raise ValueError("Hosted acquisitions require an existing local raw archive")
    if acquisition_receipts is not None and (
        not is_raw_archive or not acquisition_receipts or discovery or publication_observations
        or publication_reconciliation is not None or include_hosted_acquisitions
    ):
        raise ValueError("Selected acquisition receipts require a raw archive and a holdings-only build")
    if is_raw_archive and output.resolve().is_relative_to(corpus.resolve()):
        raise ValueError("The rebuildable catalog must live outside the raw archive")
    if is_raw_archive and (catalog_input or table_inputs_input):
        raise ValueError("Raw archive builds use retained source manifests, not corpus overlays")
    # A selected local index changes only through the coordinated selector.
    # Unmanaged disposable outputs retain their existing rebuild behavior.
    control = output.resolve().parent / 'current.json'
    if control.is_file():
        selected_name = json.loads(control.read_text()).get('index')
        if selected_name:
            selected = control.parent / selected_name
            if (output.resolve() == selected.resolve()
                    or (output.exists() and selected.exists() and os.path.samefile(output, selected))):
                raise ValueError('Build output is a selected catalog; prepare a separate candidate')
    if include_hosted_acquisitions:
        from .hosted_receipts import hosted_connection, import_hosted_receipts

        client, bucket = hosted_connection()
        import_hosted_receipts(corpus, client=client, bucket=bucket)
    output.parent.mkdir(parents=True, exist_ok=True)
    retained_output = output.exists()
    inputs = Inputs(corpus)
    for source in Path(__file__).parent.glob("*.py"):
        inputs.pin(source)
    default = Path(__file__).parent / "config/registry.v1.json"
    configuration = inputs.json(config or default) if (config or default.is_file()) else {}
    descriptor, temporary = tempfile.mkstemp(prefix=output.name + ".", suffix=".tmp", dir=output.parent)
    os.close(descriptor)
    path = Path(temporary)
    report: dict[str, Any] = {
        "format": "spicy-source-reconciliation",
        "version": 1,
        "status": "building",
        "temp_store": temp_store,
    }
    if acquisition_receipts is not None:
        report["scope"] = "selected-acquisition-receipts"
    db = connect(path)
    try:
        # Choose resource use before any schema or temporary cache is created.
        db.execute("PRAGMA temp_store=" + temp_store.upper())
        schema(db)
        importer_type = Importer
        if is_raw_archive:
            from .raw_archive import RawImporter

            importer_type = RawImporter
        importer = importer_type(
            db,
            inputs,
            configuration,
            catalog_input=catalog_input,
            table_inputs_input=table_inputs_input,
        )
        if is_raw_archive:
            assert isinstance(importer, RawImporter)
            importer.run(receipt_keys=acquisition_receipts)
        else:
            importer.run()
        for discovery_path in discovery:
            importer.discovery(inputs.json(discovery_path))
        for selection_path in publication_observations:
            importer.publication_observation(inputs.json(selection_path))
        if publication_reconciliation is not None:
            from .publication import import_publications

            report["publication"] = import_publications(db, inputs, publication_reconciliation)
        if configuration.get("catalog_scope") is not None:
            from .scope import install_scope

            install_scope(db, configuration["catalog_scope"])
        for row in db.execute("""SELECT id FROM collections WHERE EXISTS
            (SELECT 1 FROM files WHERE files.collection_id=collections.id)
            AND NOT EXISTS (SELECT 1 FROM tables WHERE tables.collection_id=collections.id)
            AND NOT EXISTS (SELECT 1 FROM evidence WHERE evidence.collection_id=collections.id AND kind='planned')"""):
            importer.evidence(
                row[0],
                "planned",
                {
                    "id": "unassigned:" + stable(row[0]),
                    "status": "unassigned",
                    "reason": "No reviewed destination mapping or recorded table lineage for these inputs.",
                },
            )
        actual = {r[0] for r in db.execute("SELECT id FROM files")}
        if actual != importer.expected_files:
            raise RuntimeError("File identity reconciliation failed")
        inputs.check()
        for row in db.execute("SELECT * FROM files"):
            facts = json.loads(row["data"])
            reference = row["local_path"]
            current = stored_path(corpus, reference, row["sha256"]) if reference else None
            if "encoded_bytes" in facts:
                if (
                    not current
                    or current.stat().st_size != facts["encoded_bytes"]
                    or current.stat().st_mtime_ns != facts["presence_mtime_ns"]
                ):
                    raise RuntimeError(f"Retained object presence changed during build: {row['id']}")
            elif current and row["status"] == "missing-bytes":
                raise RuntimeError(f"Missing object appeared during build: {row['id']}")
        logical = hashlib.sha256()
        for table in ["collections", "routes", "objects", "files", "evidence", "tables", "lineage"]:
            for row in db.execute(f"SELECT * FROM {table} ORDER BY 1"):
                logical.update(encoded(tuple(row)).encode())
                logical.update(b"\n")
        for input_path, pin in inputs.pins.items():
            db.execute("INSERT INTO inputs VALUES(?,?,?)", (input_path, pin["sha256"], pin["bytes"]))
        generation = "sha256:" + stable(
            "source-catalog", 1, logical.hexdigest(), sorted((p, v["sha256"]) for p, v in inputs.pins.items())
        )
        report.update(
            status="validated",
            generation=generation,
            inputs=inputs.pins,
            files=len(actual),
            collections=db.execute("SELECT count(*) FROM collections").fetchone()[0],
        )
        if is_raw_archive:
            assert isinstance(importer, RawImporter)
            report["raw_archive"] = importer.summary(complete_inventory=acquisition_receipts is None)
        metadata = {
            "generation": generation,
            "generatedAt": importer.generated_at,
            "reconciliation": report,
        }
        if "publication" in report:
            metadata["publication_reconciliation"] = {
                "format": "spicy-publication-reconciliation-result",
                "version": 1,
                "generation": generation,
                "phaseInputs": inputs.pins,
                **report["publication"],
            }
        for key, value in metadata.items():
            db.execute("INSERT INTO metadata VALUES(?,?)", (key, encoded(value)))
        if db.execute("PRAGMA foreign_key_check").fetchall():
            raise RuntimeError("Catalog references failed validation")
        db.commit()
        if db.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise RuntimeError("SQLite integrity check failed")
        db.close()
        os.replace(path, output)
    except BaseException as error:
        db.close()
        path.unlink(missing_ok=True)
        report.update(status="failed", error=str(error), inputs=inputs.pins)
        raise
    finally:
        receipt = output.with_suffix(output.suffix + ".reconciliation.json")
        if retained_output and report['status'] == 'failed':
            receipt = output.with_suffix(output.suffix + '.failed-reconciliation.json')
        receipt.write_text(json.dumps(report, indent=2) + "\n")
    return report
