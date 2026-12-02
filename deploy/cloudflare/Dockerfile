# Container image for the Spicy Regs MCP server (deployed to Cloudflare
# Containers; also runs anywhere that serves an $PORT HTTP container).
#
# Runs the CANONICAL server (src/spicy_regs/mcp_server.py:build_app) directly —
# not the Vercel copy. Uses a two-stage build so build-time copies of /app/src,
# /app/data_dictionary, /app/packaging, and /app/vendor wheels are NOT
# duplicated alongside site-packages in the final runtime image (ss-cn90).
#
# Runtime deps only, each at uv.lock's version: pip resolves the roots below
# with the lock as constraints, and lock_pins.py check fails the build if any
# installed package differs from the lock or the separate RefSpec pin.
# - uvicorn: serves the ASGI app (default asyncio loop and h11, matching tests).
# - loguru / httpx: publication index reader logging and HTTP client.
# - pytz: DuckDB imports it to return TIMESTAMPTZ values.
# - pyarrow: REQUIRED at runtime by the live `resolve_citations` MCP tool
#   (`mcp_server.py` -> `citation_receipts.ensure_citation_inputs` ->
#   `install_citation_inputs` / `_copy_inputs` / `_source_digest_relation` /
#   `legislative_tables.iter_source_batches` / `fec_receipt_adapter.restore_rows`,
#   even for receipts-free published tables) as well as `court_text_search`'s
#   Arrow batch UDF and `runtime_readers.py`. Keep installed until citation
#   preparation is migrated off pyarrow in Part 2.
# - marko / numpy: opinion text search and DuckDB Arrow UDF registration.
FROM python:3.12-slim AS builder

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY uv.lock deploy/cloudflare/lock_pins.py /app/lock/
RUN python /app/lock/lock_pins.py constraints /app/lock/uv.lock > /app/lock/constraints.txt \
    && pip install -c /app/lock/constraints.txt mcp duckdb uvicorn loguru httpx pytz pyarrow marko numpy && pip check

# Install the package code and vendored runtime wheels without ETL deps
# (boto3/polars/etc stay out of the image). Only site-packages and the uvicorn
# entrypoint are copied into the runtime stage below — no duplicate /app/src.
COPY pyproject.toml README.md ./
COPY src ./src
COPY packaging ./packaging
COPY data_dictionary ./data_dictionary
COPY vendor/refspec-0.1.0.dev31-py3-none-any.whl /app/vendor/
COPY vendor/spicy_docs_citations-0.2.1-py3-none-any.whl /app/vendor/
RUN python /app/lock/lock_pins.py local-wheel /app/lock/uv.lock spicy-docs-citations > /app/lock/citation-reader.txt \
    && pip install --require-hashes --no-deps -c /app/lock/constraints.txt -r /app/lock/citation-reader.txt
RUN python /app/lock/lock_pins.py verify-wheel /app/vendor/refspec-0.1.0.dev31-py3-none-any.whl \
    && pip install --no-deps -c /app/lock/constraints.txt /app/vendor/refspec-0.1.0.dev31-py3-none-any.whl
RUN pip install --no-deps . && python /app/lock/lock_pins.py check /app/lock/uv.lock

# Final runtime image: installed site-packages + uvicorn + /app/lock guards only
# (zero duplicate /app/src, /app/data_dictionary, /app/packaging, or /app/vendor).
FROM python:3.12-slim AS runtime

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY --from=builder /usr/local/lib/python3.12/site-packages /usr/local/lib/python3.12/site-packages
COPY --from=builder /usr/local/bin/uvicorn /usr/local/bin/uvicorn
COPY uv.lock \
    deploy/cloudflare/lock_pins.py \
    deploy/cloudflare/runtime_readers.py \
    deploy/cloudflare/refspec_smoke.py \
    deploy/cloudflare/start_reader.py \
    deploy/cloudflare/qualify_reader.py \
    /app/lock/

# Verify locked versions, receipt selection, ordinary MCP discovery/query/error/
# recovery, and request-time runtime imports directly inside the slim final image.
RUN python /app/lock/lock_pins.py check /app/lock/uv.lock
RUN python /app/lock/runtime_readers.py
RUN python -c "import spicy_regs.mcp_server, spicy_regs.mcp_rule_tools, spicy_regs.sources.publication, spicy_regs.local_data; import pyarrow, spicy_regs.etl_receipts, spicy_regs.etl_policy_registry, spicy_regs.fec_receipt_adapter, spicy_regs.citation_receipts; import spicy_regs.subject_catalog; assert spicy_regs.subject_catalog.policies(); import spicy_regs.relationship_views, spicy_regs.citation_resolution, spicy_regs.acquisition_queue; from spicy_regs.vocabulary_mapping import lookup_agency; assert lookup_agency('regulations.gov:agency', 'OPM')['status'] == 'reviewed_mapping'; import duckdb; duckdb.sql(\"SELECT TIMESTAMPTZ '2026-01-01 00:00:00+00'\").fetchall()"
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
CMD ["python", "/app/lock/start_reader.py"]
