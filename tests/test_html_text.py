"""``html_text``: a Regulations.gov comment body (an HTML fragment) read as plain text, once."""

import duckdb
import pytest

from spicy_regs.transforms.html_text import html_text, register_html_text


@pytest.mark.parametrize(
    ("body", "text"),
    [
        # FDA's form-letter family as the publisher serves it.
        (
            "I&#39;m writing as a responsible tobacco retailer.<br/><br/>Thank you.",
            "I'm writing as a responsible tobacco retailer.\n\nThank you.",
        ),
        ("Tom &amp; Jerry &quot;quoted&quot; &rsquo;s &mdash; end", 'Tom & Jerry "quoted" ’s — end'),
        ("<p>one</p><p>two</p>", "one\ntwo"),
        ("<ul><li>a</li><li>b</li></ul>", "a\nb"),
        ("a<hr>b", "a\nb"),
        ('see <a href="https://example.gov">the rule</a>', "see the rule"),
        ("a&nbsp;b&nbsp;", "a b"),
        # One decode only: what the publisher escaped twice keeps one level, and typed markup stays text.
        ("&amp;#39;", "&#39;"),
        ("&lt;br&gt; is a tag", "<br> is a tag"),
        ("a < b and c > d", "a < b and c > d"),
        ("  plain text, nothing to parse  ", "plain text, nothing to parse"),
        ("", ""),
    ],
)
def test_the_body_reads_as_its_text(body, text):
    assert html_text(body) == text


def test_null_stays_null():
    assert html_text(None) is None


def test_the_sql_function_is_the_python_one_with_null_passed_through():
    with duckdb.connect() as con:
        register_html_text(con)
        rows = con.execute("SELECT html_text(b) FROM (VALUES ('I&#39;m<br>here'), (NULL), ('')) t(b)").fetchall()
    assert rows == [("I'm\nhere",), (None,), ("",)]


def test_contiguous_html_quotes_prove_all_visible_ranges_in_one_render(monkeypatch):
    from spicy_regs.transforms import html_text as renderer

    visible = (
        "<p>Intro &amp; authority <strong>5 U.S.C. § 552</strong> and 18 U.S.C. § 1001.</p>"
        "<p>Read <em>42 U.S.C.</em> § 1983, followed by 42 U.S.C. § 2000e and 42 U.S.C. § 2000e.</p>"
        '<span data-detail="42 U.S.C. § 1983"></span>'
        "<p>See <em>15 U.S.C.</em> § 78a.</p><!-- 15 U.S.C. § 78a -->"
        "<p>See <em>29 U.S.C.</em> § 206.</p><script>29 U.S.C. § 206</script>"
        "<p>See <em>10 U.S.C.</em> § 123.</p><template>10 U.S.C. § 123</template>"
    )
    rendered = renderer.html_text(visible, visible_only=True)
    phrases = (
        "5 U.S.C. § 552",
        "18 U.S.C. § 1001",
        "42 U.S.C. § 1983",
        "42 U.S.C. § 2000e",
        "15 U.S.C. § 78a",
        "29 U.S.C. § 206",
        "10 U.S.C. § 123",
    )
    spans = [(rendered.index(value), rendered.index(value) + len(value)) for value in phrases]
    called = []
    render = renderer.html_text

    def track(value, *, visible_only):
        called.append(value)
        return render(value, visible_only=visible_only)

    monkeypatch.setattr(renderer, "html_text", track)
    mapped = renderer.contiguous_html_quote_ranges(visible, rendered, spans)
    assert len(called) == 1
    assert mapped == {
        span: (visible.index(value), visible.index(value) + len(value))
        for span, value in zip(spans[:2], phrases[:2], strict=True)
    }
