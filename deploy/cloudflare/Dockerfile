# Container image for the Spicy Regs MCP server (deployed to Cloudflare
# Containers; also runs anywhere that serves an $PORT HTTP container).
#
# Runs the CANONICAL server (src/spicy_regs/mcp_server.py:build_app) directly —
# not the Vercel copy. The server needs only the runtime packages below, never
# the other ETL deps (boto3, polars), so we install the package with --no-deps
# and add just those, keeping the image small and cold starts fast. This is why
# the container can be the single source of truth once Vercel is retired.
FROM python:3.12-slim

# duckdb needs no system libs; keep the image minimal. Unbuffered stdout so the
# platform captures logs live.
ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Runtime deps only, each at uv.lock's version: pip resolves the roots below with
# the lock as constraints, and lock_pins.py check fails the build if any installed
# package differs from the lock or the separate RefSpec pin. Round 6 found the image running
# 22 packages the tests never ran (pydantic 2.13, starlette 1.7 against the
# lock's 2.12.5 and 0.52.1), because only mcp and duckdb were pinned; the server's
# argument errors and its HTTP retry schedule come from these packages.
# uvicorn serves the ASGI app; its [standard] extras (uvloop, httptools, websockets,
# watchfiles) are not in the lock, so the image runs uvicorn's default asyncio
# loop and h11, as the tests do. loguru: the publication index reader the server
# imports to resolve fork generations logs through it (found by the 2026-09-25
# local smoke). httpx: that reader's client, which mcp 2 (on httpx2) no longer
# brings. pytz: DuckDB imports it to return a TIMESTAMPTZ value (found by the
# 2026-09-28 persona re-run). pyarrow: a connection that selects a native
# document_citations or a native campaign-finance view input restores rows from
# receipts with the receipt writer's own code (citation_receipts,
# fec_receipt_adapter, etl_receipts), which imports it inside the call. Without
# it every request failed once such a family published (found 2026-10-05 by
# running those calls with only this image's packages); about 117 MB installed
# beside the 93 MB the others take. The lock and the check stay in the image,
# so the binding step can rerun the check inside the pushed image.
# marko: every ordinary discovery/query connection registers opinion text search.
# numpy: DuckDB requires it when registering that search's Arrow function.
# The ordinary-tool smoke below must run, not just import the calling module.
COPY uv.lock deploy/cloudflare/lock_pins.py deploy/cloudflare/runtime_readers.py /app/lock/
RUN python /app/lock/lock_pins.py constraints /app/lock/uv.lock > /app/lock/constraints.txt \
    && pip install -c /app/lock/constraints.txt mcp duckdb uvicorn loguru httpx pytz pyarrow marko numpy && pip check

# Install the package code without its declared (ETL) dependencies. mcp_server
# imports only the local _icon module plus mcp/duckdb, so this is sufficient and
# keeps boto3/polars/etc out of the image (so pip check runs before it).
COPY pyproject.toml README.md ./
COPY src ./src
COPY packaging ./packaging
COPY data_dictionary ./data_dictionary
COPY vendor/refspec-0.1.0.dev30+spicygov.4-py3-none-any.whl /app/vendor/
COPY vendor/spicy_docs_citations-0.2.1-py3-none-any.whl /app/vendor/
RUN python /app/lock/lock_pins.py local-wheel /app/lock/uv.lock spicy-docs-citations > /app/lock/citation-reader.txt \
    && pip install --require-hashes --no-deps -c /app/lock/constraints.txt -r /app/lock/citation-reader.txt
RUN python /app/lock/lock_pins.py verify-wheel /app/vendor/refspec-0.1.0.dev30+spicygov.4-py3-none-any.whl \
    && pip install --no-deps -c /app/lock/constraints.txt /app/vendor/refspec-0.1.0.dev30+spicygov.4-py3-none-any.whl
RUN pip install --no-deps . && python /app/lock/lock_pins.py check /app/lock/uv.lock
# Exercise receipt selection and ordinary MCP discovery/query/error/recovery
# before checking the other runtime imports. This uses only installed packages.
RUN python /app/lock/runtime_readers.py
# Fail the build, not the first request, when a module the server imports at
# request time needs a package this image does not install. pyarrow,
# etl_receipts and etl_policy_registry are imported inside calls, which
# importing the calling module does not run, so they are named here.
RUN python -c "import spicy_regs.mcp_server, spicy_regs.mcp_rule_tools, spicy_regs.sources.publication, spicy_regs.local_data; import pyarrow, spicy_regs.etl_receipts, spicy_regs.etl_policy_registry, spicy_regs.fec_receipt_adapter, spicy_regs.citation_receipts; import spicy_regs.subject_catalog; assert spicy_regs.subject_catalog.policies(); import spicy_regs.relationship_views, spicy_regs.citation_resolution, spicy_regs.acquisition_queue; from spicy_regs.vocabulary_mapping import lookup_agency; assert lookup_agency('regulations.gov:agency', 'OPM')['status'] == 'reviewed_mapping'; import duckdb; duckdb.sql(\"SELECT TIMESTAMPTZ '2026-01-01 00:00:00+00'\").fetchall()"
COPY deploy/cloudflare/refspec_smoke.py /app/lock/
RUN python /app/lock/refspec_smoke.py
RUN python -c "from spicy_regs.refspec_tools import explain_identifier; \
    from spicy_regs.vocabulary_mapping import lookup_agency; \
    nea = lookup_agency('name', 'National Endowment for the Arts'); \
    assert nea['publication']['schema_version'] == '1.5'; \
    assert nea['registry_evidence']['organization']['fr_id'] == 588 and nea['registry_evidence']['bridges']; \
    assert [lookup_agency('name', 'Food and Nutrition Service', as_of=d)['registry_evidence']['lineage_as_of']['agency']['fr_id'] for d in ('2024-01-01', '2026-07-01')] == [200, 625]; \
    assert explain_identifier('Docket No. CP26-20-000')['ferc_docket_prefix']['prefix'] == 'CP'"

# The platform sends traffic to $PORT (default 8080). build_app() mounts the MCP
# endpoint at /mcp; --factory because build_app is a callable returning the app.
ENV PORT=8080
EXPOSE 8080
# Shared with the Worker entrypoint override, including when an old image starts
# during rollout. The guard execs the server, preserving PID 1 stop signals.
COPY deploy/cloudflare/start_reader.py deploy/cloudflare/qualify_reader.py /app/lock/
CMD ["python", "/app/lock/start_reader.py"]
