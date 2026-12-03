"""Disbursement summary table names shared by serving metadata and writers."""

PREFIXES = {
    ("house", "financial-summary"): "house_financial_summary",
    ("house", "mailing-summary"): "house_mailing_summary",
    ("house", "allowance-summary"): "house_allowance_summary",
    ("house", "allowance-formula"): "house_allowance_formula",
    ("senate", "financial-summary"): "senate_financial_summary",
}
SUFFIXES = ("rows", "values", "pages")
FAMILY_TABLES = {
    prefix.replace("_", "-"): tuple(prefix + "_" + suffix for suffix in SUFFIXES)
    for prefix in PREFIXES.values()
}
#: House summary families emit single-file Parquet tables rather than quarter partitions (ss-crgo).
SINGLE_FILE_SUMMARY_FAMILIES = frozenset(
    prefix.replace("_", "-") for (chamber, _), prefix in PREFIXES.items() if chamber == "house"
)
TABLES = tuple(table for tables in FAMILY_TABLES.values() for table in tables)
