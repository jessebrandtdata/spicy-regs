"""A shared printed citation and edition must reopen the same source-backed answer."""

from html import unescape

import pytest
from starlette.testclient import TestClient

from spicy_regs.mcp_server import build_app


@pytest.fixture(scope="module")
def browser():
    with TestClient(build_app()) as client:
        yield client


def history(browser, citation, edition):
    return browser.get("/mcp/usc-history", params={"citation": citation, "edition": edition})


def test_reopen_split_and_original_edition(browser):
    response = history(browser, "41 U.S.C. § 351", "2006")
    assert response.status_code == 200
    assert browser.get(str(response.url)).text == response.text
    html = unescape(response.text)
    for target in ("6702", "6703", "6704"):
        assert f"<li>41 U.S.C. § {target}</li>" in html
        assert html.count(f"<td>{target}</td>") == 1
    assert "/link/uscode/41/351?year=2006&link-type=pdf" in html
    assert "Statutory recodification" in html and "USCODE-2011-title41.pdf#page=2" in html


def test_reclassification_and_uncovered_appendix(browser):
    moved = history(browser, "42 U.S.C. § 14141", "2012")
    assert "Editorial reclassification" in moved.text and "<li>34 U.S.C. § 12601</li>" in moved.text
    gap = history(browser, "50 U.S.C. App. § 541", "2012")
    assert gap.status_code == 200 and "no disposition table" in gap.text
    assert "/link/uscode/50/541?year=2012&link-type=pdf&type=uscappendix" in unescape(gap.text)
    assert "<li>" not in gap.text


def test_pasted_citation_with_edition_keeps_original_text_and_early_edition_guide(browser):
    page = history(browser, "42 U.S.C. § 14141 (2012 ed.)", "2012")
    assert page.status_code == 200 and "42 U.S.C. § 14141 (2012 ed.)" in page.text
    assert "<li>34 U.S.C. § 12601</li>" in page.text
    early = history(browser, "41 U.S.C. § 351", "1925")
    assert early.status_code == 200 and "Library of Congress guide" in early.text


def test_explicit_section_range_keeps_both_edition_links_and_all_successors(browser):
    page = history(browser, "41 U.S.C. §§ 351–352", "2006")
    assert page.status_code == 200 and "351, 352" in page.text
    assert "/link/uscode/41/351?year=2006" in page.text and "/link/uscode/41/352?year=2006" in page.text
    assert page.text.count("<li>41 U.S.C. § ") == 4


def test_historical_subsection_and_edition_outside_govinfo(browser):
    exact = history(browser, "49 U.S.C. App. § 1432(d)", "1988")
    assert exact.status_code == 200 and "predates" in exact.text
    assert "<li>49 U.S.C. § 44914</li>" in exact.text and "44702" not in exact.text
    assert "/link/uscode/" not in exact.text and "USCODE-1994-title49" in exact.text
    assert "Library of Congress guide" in exact.text and "original edition above" not in exact.text
    whole = history(browser, "49 U.S.C. App. § 1432", "1988")
    assert whole.text.count("<td>44706</td>") == 1 and "1432(b), (c)" in whole.text
    partial = history(browser, "41 U.S.C. § 351(zzz)", "2006")
    assert partial.status_code == 200 and "cover the whole section" in partial.text


@pytest.mark.parametrize(
    ("citation", "edition"),
    [
        ("41 U.S.C. § 351(a) note", "2006"),
        ("41 U.S.C. § 351 trailing words", "2006"),
        ("42 U.S.C. § 14141 (2012)", "2006"),
        ("<script>alert(1)</script>", "2006"),
        ("41 U.S.C. § 351", ""),
        ("41 U.S.C. § 351", "3000"),
    ],
)
def test_invalid_request_keeps_form_without_asserting_successors(browser, citation, edition):
    page = history(browser, citation, edition)
    assert page.status_code == 422
    assert 'role="alert"' in page.text and "<script>" not in page.text and "<li>" not in page.text
