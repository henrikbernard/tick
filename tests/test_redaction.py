"""No recognizable PII may leave tick when redaction is on, whatever column it sits in."""

from __future__ import annotations

import random
import string
import time

import pytest
from sqlalchemy import create_engine

from tick import mcp_server
from tick.engine import discover_database
from tick.mcp_server import TickMcpServer
from tick.models import ColumnProfile, DiscoveryConfig, PiiFinding, QualityIssue, ValueFrequency
from tick.pii import (
    MAX_VALUE_CHARS,
    _is_iban,
    _luhn_valid,
    cut_text,
    is_shareable_value,
    redact_profile,
    redact_value,
    scrub_text,
)


# Made up, and in two parts so that secret scanners don't take it for a real key.
FAKE_KEY = "AKIA" + "ABCDEFGHIJKLMNOP"


def _finding(category: str) -> PiiFinding:
    return PiiFinding(category=category, confidence="medium", score=0.65)


# ---------------------------------------------------------------------------
# One value
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Call Ann at 416-555-0199.", "Call Ann at [REDACTED:phone]."),
        ("tel:(416) 555-0199 x12", "tel:[REDACTED:phone] x12"),
        ("ring +44 20 7946 0958 today", "ring [REDACTED:phone] today"),
        ("SSN 123-45-6789 on file", "SSN [REDACTED:ssn] on file"),
        ("<ann@example.com>, see notes", "<[REDACTED:email]>, see notes"),
        ("josé@example.com wrote", "[REDACTED:email] wrote"),
        ("paid 4532 0151 1283 0366 05/27", "paid [REDACTED:credit_card] 05/27"),
        ("Order 17 4111 1111 1111 1111", "Order 17 [REDACTED:credit_card]"),
        ("SSN: 219099991", "SSN: [REDACTED:ssn]"),
        ("social security number is 219099991", "social security number is [REDACTED:ssn]"),
        ("Call 4165550199 today", "Call [REDACTED:phone] today"),
        ("tel+14165550199", "tel[REDACTED:phone]"),
        ("fax +44.2079460958", "fax [REDACTED:phone]"),
        ("+1.416.555.0199", "[REDACTED:phone]"),
        ('Contact "Ann Smith"@example.com', "Contact [REDACTED:email]"),
        ("/unsubscribe?u=ann%40example.com", "/unsubscribe?u=[REDACTED:email]"),
        ("client.203.0.113.77", "client.[REDACTED:ip_address]"),
        ("Pay GB82 WEST 1234  5698 7654 32", "Pay [REDACTED:iban]"),
        ("github_pat_" + "a1B2" * 6, "[REDACTED:secret_token]"),
        ("to DE89 3704 0044 0532 0130 00 REF 12", "to [REDACTED:iban] REF 12"),
        (f"key={FAKE_KEY};", "key=[REDACTED:secret_token];"),
        ("from 203.0.113.77:22", "from [REDACTED:ip_address]:22"),
        ("ann@example.com", "[REDACTED:email]"),
    ],
)
def test_pii_inside_a_value_is_masked(text, expected):
    assert scrub_text(text) == expected


@pytest.mark.parametrize(
    "text",
    [
        "",
        "shipped",
        "2026-01-15T10:00:00.123456+00:00",
        "2026-01-15",
        "1766243212449",  # epoch milliseconds
        "0012345678905",  # a barcode
        "PO 4500012345",
        "call 450001234",
        "lot 2026-011-5012",
        "+37.7749295",
        "+0.0001234",
        "+123456.78",
        "react@18.2.10",
        "MAT-1000-20",
        "1.2.3",
        "8841.37",
        "PLANT_OHIO",
    ],
)
def test_ordinary_values_stay(text):
    assert scrub_text(text) == text
    assert is_shareable_value(text)


@pytest.mark.parametrize(
    ("category", "value", "expected"),
    [
        ("email", "ann@example.com", "a***@example.com"),
        ("email", "ann@example.com; ssn 123-45-6789", "[REDACTED:email]"),
        ("email", "@handle secret", "[REDACTED:email]"),
        ("email", "unknown", "[REDACTED:email]"),
        ("email", "a@219-09-9991.example.com", "[REDACTED:email]"),
        ("phone", "555-201-4821", "***-***-4821"),
        ("phone", "4821", "[REDACTED:phone]"),
        ("phone", "mail ann@example.com", "[REDACTED:phone]"),
        ("person_name", "Ann Smith", "[REDACTED:person_name]"),
    ],
)
def test_a_partial_mask_needs_a_whole_email_or_phone(category, value, expected):
    masked = redact_value(value, [_finding(category)])
    assert masked == expected
    # The MCP server redacts a snapshot again that --redact-pii already redacted.
    assert redact_value(masked, [_finding(category)]) == masked


def test_a_cut_value_keeps_what_comes_before_its_last_word():
    url = "https://shop.example.com/products/" + "a-very-long-name-" * 20
    cut = url[: MAX_VALUE_CHARS - 3] + "..."
    assert scrub_text(cut).startswith("https://shop.example.com/products/")
    assert scrub_text(scrub_text(cut)) == scrub_text(cut)


def test_masking_twice_changes_nothing_when_the_mask_makes_a_value_look_cut():
    text = "ann@example.com " + "x" * 100 + "..."
    masked = scrub_text(text)
    assert len(masked) == MAX_VALUE_CHARS
    assert scrub_text(masked) == masked


def test_an_error_message_is_cut_without_half_an_address():
    for lead in range(160, 181):
        text = cut_text("x" * (lead - 1) + " ann@example.com was not a number", 180)
        assert "ann@" not in scrub_text(text)
    assert cut_text("short", 180) == "short"


def test_a_mask_is_not_shareable():
    for mask in ("***-***-4821", "a***@example.com", "[REDACTED:ssn]", "see [REDACTED:ssn]"):
        assert not is_shareable_value(mask)


def test_long_text_takes_no_quadratic_time():
    # A snapshot may come from elsewhere, with values of any length.
    for unit in ("1 ", "1.", "a", "a@", "+1-", "DE89 ", "4"):
        start = time.perf_counter()
        scrub_text(unit * 50_000)
        assert time.perf_counter() - start < 10, unit


def test_a_value_cut_in_the_middle_of_pii_loses_its_end():
    for pii in (
        "4532 0151 1283 0366",
        "219-09-9991",
        "(416) 555 - 0199",
        "FR76 3000 6000 0112 345A 7890 189",
        "ann.longname@example.com",
        FAKE_KEY,
    ):
        for kept in range(1, len(pii)):
            cut = ("x " * MAX_VALUE_CHARS)[: MAX_VALUE_CHARS - 3 - kept - 1] + " " + pii[:kept] + "..."
            assert len(cut) == MAX_VALUE_CHARS
            masked = scrub_text(cut)
            assert pii[:kept].split()[0] not in masked.replace("x", "").split()
            assert not any(ch.isdigit() for ch in masked)


# ---------------------------------------------------------------------------
# Random PII in random surroundings (a fixed seed, so a failure repeats)
# ---------------------------------------------------------------------------


def _digits(rng: random.Random, n: int) -> str:
    return "".join(rng.choice(string.digits) for _ in range(n))


def _card(rng: random.Random) -> str:
    body = rng.choice(["4", "51", "55", "2221", "34", "37", "6011"])
    length = 15 if body in {"34", "37"} else 16
    body += _digits(rng, length - 1 - len(body))
    number = next(body + d for d in string.digits if _luhn_valid(body + d))
    sep = rng.choice(["", " ", "-"])
    return sep.join(number[i : i + 4] for i in range(0, length, 4))


def _iban(rng: random.Random) -> str:
    account = _digits(rng, 18)
    number = next(f"DE{c:02d}{account}" for c in range(2, 99) if _is_iban(f"DE{c:02d}{account}"))
    sep = rng.choice(["", " "])
    return sep.join(number[i : i + 4] for i in range(0, len(number), 4))


def _phone(rng: random.Random) -> str:
    a, b, c = str(rng.randint(200, 999)), str(rng.randint(200, 999)), _digits(rng, 4)
    return rng.choice([f"{a}-{b}-{c}", f"({a}) {b}-{c}", f"{a}.{b}.{c}", f"+1 {a} {b} {c}", f"+1{a}{b}{c}"])


MAKERS = {
    "email": lambda r: f"{''.join(r.choices(string.ascii_lowercase + '._+-', k=8))}q@{r.choice(['example', 'a-b.co'])}.com",
    "ssn": lambda r: f"{r.randint(1, 665):03d}-{r.randint(1, 99):02d}-{r.randint(1, 9999):04d}",
    "phone": _phone,
    "credit_card": _card,
    "iban": _iban,
    "ip_address": lambda r: ".".join(str(r.randint(0, 255)) for _ in range(4)),
    "secret_token": lambda r: "ghp_" + "".join(r.choices(string.ascii_letters + string.digits, k=24)),
}


@pytest.mark.parametrize("category", sorted(MAKERS))
def test_random_pii_never_survives(category):
    rng = random.Random(f"tick-{category}")
    before = ["", "see ", "Ann: ", "(", "ref 12, ", "a=", "\n", '"', "n/a; "]
    after = ["", " ", ".", ", thanks", ")", " REF 77 A", "\n", '"', "; n/a", " 05/27"]
    for _ in range(3000):
        pii = MAKERS[category](rng)
        text = rng.choice(before) + pii + rng.choice(after)
        masked = scrub_text(text)
        assert pii not in masked, text
        assert "[REDACTED:" in masked, text
        assert scrub_text(masked) == masked, text
        assert not is_shareable_value(text)


# ---------------------------------------------------------------------------
# One profile
# ---------------------------------------------------------------------------


def test_a_profile_without_findings_is_checked_value_by_value():
    prof = ColumnProfile(
        sample_values=["ok", "ask ann@example.com"],
        top_values=[ValueFrequency(value="ask ann@example.com", count=3, rate=0.3)],
        min_value="ask ann@example.com",
        max_value="zz 123-45-6789",
        profile_error="Conversion Error: could not read 'ann@example.com'",
    )
    assert redact_profile(prof) is False
    text = prof.model_dump_json()
    assert "ann@" not in text and "6789" not in text
    assert prof.sample_values[0] == "ok"
    assert prof.top_values[0].count == 3


def test_quantiles_go_when_a_number_was_masked():
    card = 4532015112830366
    prof = ColumnProfile(sample_values=[str(card)], min_value="1", max_value=str(card), mean=card, p50=card, p75=card)
    redact_profile(prof)
    assert str(card) not in prof.model_dump_json()
    # The median may be in none of the values that are listed.
    hidden = ColumnProfile(sample_values=["12"], min_value="1", max_value="5555555555554445", p50=card)
    redact_profile(hidden)
    assert hidden.p50 is None
    plain = ColumnProfile(sample_values=["12"], min_value="1", max_value="20", mean=12.0, p50=12.0)
    redact_profile(plain)
    assert (plain.min_value, plain.max_value, plain.mean, plain.p50) == ("1", "20", 12.0, 12.0)


# ---------------------------------------------------------------------------
# From a database to everything the MCP server can say
# ---------------------------------------------------------------------------

PLANTED = {
    "an e-mail address in notes": "ann.planted1@example.com",
    "an SSN in notes": "219-09-9991",
    "a phone number in notes": "416-555-0143",
    "a card number in notes": "4532 0151 1283 0366",
    "an SSN beside an e-mail address": "219-09-9992",
    "addresses in some rows of a column": "bob.planted2@example.com",
    "an extension in a phone column": "7731",
    "the one value of an e-mail column": "carol.planted3@example.com",
    "the one value of a birth date column": "1971-03-09",
    "a maximum outside the sample": "zz.planted4@example.com",
    "an address among few distinct values": "dee.planted5@example.com",
}


@pytest.fixture(scope="module")
def planted_db(tmp_path_factory):
    path = tmp_path_factory.mktemp("planted") / "planted.duckdb"
    engine = create_engine(f"duckdb:///{path}", future=True)
    p = PLANTED
    notes = [
        f"Mail {p['an e-mail address in notes']} today",
        f"SSN {p['an SSN in notes']} on file",
        f"Call {p['a phone number in notes']}.",
        f"card {p['a card number in notes']} 05/27",
    ]
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE tickets (id INT PRIMARY KEY, notes VARCHAR, email VARCHAR, contact VARCHAR, "
            "phone VARCHAR, backup_email VARCHAR, date_of_birth DATE, handler VARCHAR, status VARCHAR)"
        )
        for i in range(40):
            conn.exec_driver_sql(
                "INSERT INTO tickets VALUES (?,?,?,?,?,?,?,?,?)",
                (
                    i,
                    notes[i % 4],
                    f"u{i}@example.com" + (f"; ssn {p['an SSN beside an e-mail address']}" if i % 3 == 0 else ""),
                    p["addresses in some rows of a column"] if i % 5 < 2 else "n/a",
                    p["an extension in a phone column"] if i % 2 else f"416-555-01{i:02d}",
                    p["the one value of an e-mail column"],
                    p["the one value of a birth date column"],
                    p["an address among few distinct values"] if i % 4 == 0 else "queue",
                    "open" if i % 2 else "closed",
                ),
            )
        conn.exec_driver_sql(
            "CREATE TABLE big AS SELECT i AS id, CASE WHEN i = 4999 THEN ? ELSE 'item' || i END AS remark "
            "FROM range(5000) t(i)",
            (p["a maximum outside the sample"],),
        )
    engine.dispose()
    return path


@pytest.mark.parametrize("redact_pii", [False, True], ids=["raw snapshot", "snapshot of --redact-pii"])
def test_planted_pii_reaches_no_mcp_output(planted_db, redact_pii):
    result = discover_database(
        str(planted_db),
        config=DiscoveryConfig(sample_size=1000, profile_mode="full", redact_pii=redact_pii, target_platform="both"),
    )
    raw = result.model_dump_json()
    for what, value in PLANTED.items():
        assert (value in raw) is not redact_pii, what

    server = TickMcpServer()
    safe = server.register_result("planted", result)
    outputs = {"the result": safe.model_dump_json()}
    outputs |= {name: render(safe) for name, (_, render) in mcp_server._CODE_ARTIFACTS.items()}
    for name, text in outputs.items():
        for what, value in PLANTED.items():
            assert value not in text, f"{what} is in {name}"
        # A mask is not a value that a column may have, so no generated check or sample lists one.
        if name not in {"the result", "markdown_report"}:
            assert "[REDACTED" not in text, name

    # Only the copy was changed, and ordinary values are still there for the agent.
    assert result.model_dump_json() == raw
    status = next(c for t in safe.tables for c in t.columns if c.name == "status")
    assert {v.value for v in status.profile.top_values} == {"open", "closed"}
    assert "'open'" in outputs["lakeflow_pipeline"]


def test_generated_files_leave_out_pii_without_redaction(planted_db):
    """Their sample values are documented as free of PII, also for a plain `tick discover`."""
    result = discover_database(str(planted_db), config=DiscoveryConfig(target_platform="both"))
    for name, (_, render) in mcp_server._CODE_ARTIFACTS.items():
        if name != "markdown_report":  # the data dictionary of a run without --redact-pii
            text = render(result)
            assert not [what for what, value in PLANTED.items() if value in text], name


def test_other_messages_of_a_snapshot_are_checked_too(planted_db):
    result = discover_database(str(planted_db), config=DiscoveryConfig(profile_mode="fast"))
    result.quality_issues.append(
        QualityIssue(
            severity="high",
            category="profile_error",
            table="main.tickets",
            column="notes",
            message="Conversion failed for ann@example.com",
        )
    )
    safe = TickMcpServer().register_result("planted", result)
    assert safe.quality_issues[-1].message == "Conversion failed for [REDACTED:email]"


def test_the_age_of_a_birth_date_is_not_given_away(planted_db):
    result = discover_database(str(planted_db), config=DiscoveryConfig(profile_mode="full"))
    safe = TickMcpServer().register_result("planted", result)
    before = next(i for i in result.quality_issues if i.category == "stale_data" and i.column == "date_of_birth")
    after = next(i for i in safe.quality_issues if i.category == "stale_data" and i.column == "date_of_birth")
    assert "days old" in before.message
    assert "days old" not in after.message
    birth = next(c for t in safe.tables for c in t.columns if c.name == "date_of_birth")
    assert birth.profile.freshness_age_hours is None
