"""Heuristic PII & sensitive data detection combining column names and value patterns."""

from __future__ import annotations

import re
from collections.abc import Sequence

from tick.models import CanonicalType, ColumnProfile, GovernanceFinding, PiiFinding

# Profiled values longer than this are cut, and end in "..."
MAX_VALUE_CHARS = 120

# Compiled value regexes
EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$")
SSN_RE = re.compile(r"^(?!000|666|9\d\d)\d{3}-(?!00)\d{2}-(?!0000)\d{4}$")
PHONE_RE = re.compile(r"^(?:\+?\d{1,3}[\s.\-]?)?(?:\(\d{3}\)|\d{3})[\s.\-]?\d{3}[\s.\-]?\d{4}$")
IPV4_RE = re.compile(
    r"^(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)$"
)
IBAN_RE = re.compile(r"^[A-Z]{2}\d{2}[A-Z0-9]{11,30}$")
_SECRET = (
    r"(?:sk_(?:live|test)_[A-Za-z0-9]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}"
    r"|eyJ[A-Za-z0-9_\-]+\.eyJ[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+|AKIA[0-9A-Z]{16})"
)
SECRET_RE = re.compile(rf"^{_SECRET}$")
CARD_CANDIDATE_RE = re.compile(r"^(?:\d[\s\-]?){13,19}$")

# The same categories inside longer text ("Call Ann at 416-555-0199"), for scrub_text.
# A dash may also be one of the typographic ones that word processors put in numbers.
_DASH = r"\-" + "".join(map(chr, (*range(0x2010, 0x2016), 0x2212)))
_SEP = rf"[\s.{_DASH}]"
_EMBEDDED_SECRET_RE = re.compile(_SECRET)
# Each pattern starts only where a word or a number does, so that long text takes linear time.
_WORD = r"""[^\s@,;:<>()\[\]"'=|/\\]"""
_EMBEDDED_EMAIL_RE = re.compile(
    rf"""(?:"[^"\s@][^"@]{{0,62}}"|(?<!{_WORD}){_WORD}+)(?:@|%40){_WORD}+\.[^\W\d_]{{2,}}"""
)
_IBAN_START_RE = re.compile(r"(?<![A-Za-z0-9])[A-Za-z]{2}[0-9]{2}(?=[ \-]?[A-Za-z0-9])")
_DIGIT_RUN_RE = re.compile(rf"(?<!\d)\d(?:{_SEP}{{0,3}}\d){{12,}}")
# First digits that card networks use. Without them, one in ten barcodes or epoch timestamps passes Luhn.
_CARD_ISSUER_RE = re.compile(r"4|5|6|2[2-7]|3[04-9]")
_EMBEDDED_SSN_RE = re.compile(rf"(?<!\d)\d{{3}}([ {_DASH}])\d{{2}}\1\d{{4}}(?!\d)")
_EMBEDDED_PHONE_RE = re.compile(
    # Not a signed decimal (+37.7749295), but +44.2079460958 is how domain registries write a number.
    rf"(?<!\d)(?!\+\d+\.\d+(?!{_SEP}?\d)(?<!\+\d\.\d{{10}})(?<!\+\d\d\.\d{{10}})(?<!\+\d{{3}}\.\d{{10}}))"
    rf"\+\d(?:[\s.(){_DASH}]{{0,3}}\d){{7,14}}(?!\d)"
    rf"|(?<!\d)(?:\d{{1,3}}{_SEP}{{1,3}})?(?:\(\d{{3}}\){_SEP}{{0,3}}|\d{{3}}{_SEP}{{1,3}})\d{{3}}{_SEP}{{1,3}}\d{{4}}(?!\d)"
)
# Nine or ten digits in a row are most often an order or part number, unless the word before says otherwise.
_LABELLED_RE = re.compile(
    r"\b(?:(?P<ssn>ssn|sin|social security(?: (?:number|no|num))?)|(?:call|phone|ph|tel|telephone|mobile|cell|fax|text|sms|whatsapp))"
    r"(?P<between>\W{1,3}(?:(?:is|at|on|me at|me on|number|no|num)\W{1,3})?)(?P<digits>\d{9,11})(?!\d)",
    re.I,
)
_OCTET = r"(?:25[0-5]|2[0-4]\d|1?\d?\d)"
_EMBEDDED_IPV4_RE = re.compile(rf"(?<!\d)(?<!\d\.)(?:{_OCTET}\.){{3}}{_OCTET}(?!\d|\.\d)")
# The end of a cut text: its last word, and the groups with digits before it (a card number, an IBAN).
_CUT_GROUP = rf"(?:(?=\D{{0,20}}\d)[\w().+{_DASH}]+|[().+{_DASH}]+)"
_CUT_TAIL_RE = re.compile(rf"(?:{_CUT_GROUP}\s+)*(?:{_WORD}|[@()])*\.\.\.$")
# What redact_value gives back, so that redacting twice changes nothing.
_MASKED_RE = re.compile(r"[^\s@]\*\*\*@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}|\*\*\*-\*\*\*-\d{4}|\[REDACTED:[a-z_]+\]")

# Column-name patterns: category -> list of regexes
NAME_PATTERNS: dict[str, list[re.Pattern[str]]] = {
    "email": [re.compile(r"(?:^|_)(?:e?mail|email_addr(?:ess)?)(?:$|_)", re.I)],
    "phone": [re.compile(r"(?:^|_)(?:phone|mobile|cell_?(?:phone|num(?:ber)?)|tel|telephone|fax)(?:$|_|_num|_number)", re.I)],
    "ssn": [re.compile(r"(?:^|_)(?:ssn|social_security|sin_num|national_id|tax_id)(?:$|_)", re.I)],
    "credit_card": [
        re.compile(r"(?:^|_)(?:card_num(?:ber)?|cc_num(?:ber)?|credit_card|pan|debit_card)(?:$|_)", re.I)
    ],
    "ip_address": [re.compile(r"(?:^|_)(?:ip|ip_addr(?:ess)?|client_ip|remote_ip|ipv4|ipv6)(?:$|_)", re.I)],
    "iban": [re.compile(r"(?:^|_)(?:iban|bank_account|routing_num(?:ber)?|account_num(?:ber)?)(?:$|_)", re.I)],
    "secret_token": [
        re.compile(r"(?:^|_)(?:password|passwd|pwd|secret|api_key|access_token|refresh_token|private_key|auth_token)(?:$|_)", re.I)
    ],
    "date_of_birth": [re.compile(r"(?:^|_)(?:dob|birth_?date|date_of_birth|birthday)(?:$|_)", re.I)],
    "street_address": [
        re.compile(r"(?:^|_)(?:street|address|addr|street_address|billing_address|shipping_address|home_address)(?:$|_)", re.I)
    ],
    "person_name": [
        re.compile(r"(?:^|_)(?:first_name|last_name|full_name|given_name|family_name|surname|middle_name)(?:$|_)", re.I)
    ],
    "postal_code": [re.compile(r"(?:^|_)(?:zip|zip_code|postal_code|postcode)(?:$|_)", re.I)],
}

HIGH_RISK_CATEGORIES = {"ssn", "credit_card", "secret_token", "iban"}
VALUE_CATEGORIES = ("email", "ssn", "phone", "credit_card", "ip_address", "iban", "secret_token")
SENSITIVE_GOVERNANCE_CATEGORIES = frozenset({"ip_or_export_controlled", "commercial_sensitive"})


def _luhn_valid(digits: str) -> bool:
    if not digits.isdigit() or not (13 <= len(digits) <= 19):
        return False
    total = 0
    reverse = digits[::-1]
    for idx, ch in enumerate(reverse):
        n = int(ch)
        if idx % 2 == 1:
            n *= 2
            if n > 9:
                n -= 9
        total += n
    return total % 10 == 0


def _is_credit_card(value: str) -> bool:
    if not CARD_CANDIDATE_RE.match(value):
        return False
    digits = re.sub(r"[\s\-]", "", value)
    return _luhn_valid(digits)


def _is_iban(value: str) -> bool:
    """Validate IBAN format plus ISO 13616 MOD-97 checksum so serials/work-orders aren't misflagged."""
    compact = re.sub(r"\s+", "", value).upper()
    if not (15 <= len(compact) <= 34) or not IBAN_RE.match(compact):
        return False
    rearranged = compact[4:] + compact[:4]
    numeric = "".join(str(ord(ch) - 55) if ch.isalpha() else ch for ch in rearranged)
    try:
        return int(numeric) % 97 == 1
    except ValueError:
        return False


def _match_value_category(category: str, value: str) -> bool:
    v = value.strip()
    if not v or len(v) > 256:
        return False
    if category == "email":
        return bool(EMAIL_RE.match(v))
    if category == "ssn":
        return bool(SSN_RE.match(v))
    if category == "phone":
        return bool(PHONE_RE.match(v)) and any(ch in v for ch in ("-", "(", ")", "+", " "))
    if category == "credit_card":
        return _is_credit_card(v)
    if category == "ip_address":
        return bool(IPV4_RE.match(v))
    if category == "iban":
        return _is_iban(v)
    if category == "secret_token":
        return bool(SECRET_RE.match(v))
    return False


def detect_pii(
    column_name: str,
    canonical_type: CanonicalType,
    sample_values: Sequence[str],
) -> list[PiiFinding]:
    """Detect potential PII categories on a column using name + sampled value heuristics."""
    # Boolean flags (e.g. email_opt_in, is_phone_verified, has_dob) cannot contain actual PII payloads
    if canonical_type == "boolean":
        return []

    findings: list[PiiFinding] = []
    non_empty = [s.strip() for s in sample_values if s is not None and str(s).strip() != ""]
    sample_subset = non_empty[:200]

    # Check every category
    norm_col = re.sub(r"[\s\-]+", "_", column_name.strip())

    for category, patterns in NAME_PATTERNS.items():
        # Temporal metadata columns (e.g. password_updated_at, email_sent_at) can only carry DOB PII
        if canonical_type in {"date", "timestamp", "time"} and category != "date_of_birth":
            continue
        name_hit = any(p.search(norm_col) for p in patterns)
        match_rate: float | None = None
        evidence: list[str] = []

        if name_hit:
            evidence.append(f"Column name '{column_name}' matches {category} pattern")

        # Run value pattern matching on string/other columns (or when name already matched)
        if sample_subset and category in VALUE_CATEGORIES and (
            canonical_type in {"string", "other"} or name_hit
        ):
            matches = sum(1 for val in sample_subset if _match_value_category(category, val))
            rate = matches / len(sample_subset)
            if rate > 0:
                match_rate = round(rate, 4)
                if rate >= 0.25:
                    evidence.append(f"{matches}/{len(sample_subset)} sampled values ({rate:.0%}) match {category} pattern")

        # Scoring
        score = 0.0
        if name_hit and match_rate is not None and match_rate >= 0.4:
            score = min(0.99, 0.75 + 0.24 * match_rate)
        elif match_rate is not None and match_rate >= 0.5:
            # Strong pure value match even if column has generic name like 'contact' or 'col_4'
            score = min(0.95, 0.55 + 0.4 * match_rate)
        elif name_hit:
            # Name-only match (e.g., first_name, date_of_birth, password_hash, or profile_mode=none)
            if category in {"date_of_birth", "person_name", "street_address", "postal_code", "secret_token"}:
                score = 0.80 if canonical_type in {"string", "date", "timestamp", "other"} else 0.55
            elif not sample_subset:
                score = 0.65
            elif category in {"phone", "ssn", "credit_card"} and canonical_type in {"integer", "string"}:
                score = 0.65
            else:
                score = 0.50

        if score >= 0.50:
            confidence = "high" if score >= 0.80 else ("medium" if score >= 0.65 else "low")
            findings.append(
                PiiFinding(
                    category=category,
                    confidence=confidence,  # type: ignore[arg-type]
                    score=round(score, 3),
                    evidence=evidence,
                    sample_match_rate=match_rate,
                )
            )

    findings.sort(key=lambda f: f.score, reverse=True)
    return findings


def _scrub_ibans(text: str) -> str:
    """Mask IBANs. One may be followed by more words, so each end between two words is tried."""
    out: list[str] = []
    done = 0
    for start in _IBAN_START_RE.finditer(text):
        begin = start.start()
        if begin < done:
            continue
        compact = ""
        end = None
        pos = begin
        while pos < len(text) and len(compact) < 34:
            ch = text[pos]
            if ch.isascii() and ch.isalnum():
                compact += ch
                at_boundary = pos + 1 == len(text) or not (text[pos + 1].isascii() and text[pos + 1].isalnum())
                if at_boundary and _is_iban(compact):
                    end = pos + 1
            elif ch not in " -" or not text[pos - 2 : pos].strip(" -"):
                break
            pos += 1
        if end is not None:
            out += [text[done:begin], "[REDACTED:iban]"]
            done = end
    return "".join(out) + text[done:]


def _scrub_digit_run(run: re.Match[str]) -> str:
    """Mask the card numbers in a run of digits, which may hold an order number or a date too."""
    text = run.group()
    groups = list(re.finditer(r"\d+", text))
    spans: list[tuple[int, int]] = []
    for first, group in enumerate(groups):
        digits = ""
        for last in range(first, len(groups)):
            digits += groups[last].group()
            if len(digits) > 19:
                break
            if _CARD_ISSUER_RE.match(digits) and _luhn_valid(digits):
                # Digits beside a card can pass the checksum by chance together with a part of it.
                if spans and group.start() < spans[-1][1]:
                    spans[-1] = (spans[-1][0], max(spans[-1][1], groups[last].end()))
                else:
                    spans.append((group.start(), groups[last].end()))
    for begin, end in reversed(spans):
        text = f"{text[:begin]}[REDACTED:credit_card]{text[end:]}"
    return text


def _scrub_labelled(match: re.Match[str]) -> str:
    category, lengths = ("ssn", {9}) if match["ssn"] else ("phone", {10, 11})
    if len(match["digits"]) not in lengths:
        return match.group()
    return match.group()[: -len(match["digits"])] + f"[REDACTED:{category}]"


def _drop_cut_word(text: str) -> str:
    """Drop the end of a text that was cut to fit and got "...": the cut may have gone through a
    number or an address, which no pattern knows anymore. It ends in one character instead, which
    tells a second pass that this is done."""
    return _CUT_TAIL_RE.sub(chr(0x2026), text)


def cut_text(text: str, limit: int) -> str:
    """`text` cut to about `limit` characters, without half an address or number at the end."""
    return text if len(text) <= limit else _drop_cut_word(text[:limit] + "...")


def scrub_text(text: str) -> str:
    """Mask the PII inside `text`, whatever column it comes from.

    detect_pii judges a whole column, so a column with a few e-mail addresses, or with
    sentences that mention them, has no finding. This judges one value. It knows the
    categories that have a recognizable form (VALUE_CATEGORIES); a name or a street address
    in a sentence has none, and stays.
    """
    if len(text) == MAX_VALUE_CHARS and text.endswith("...") and "[REDACTED:" not in text:
        text = _drop_cut_word(text)
    whole = text.strip()
    for category in VALUE_CATEGORIES:
        if category != "credit_card" and _match_value_category(category, whole):
            return f"[REDACTED:{category}]"
    text = _EMBEDDED_SECRET_RE.sub("[REDACTED:secret_token]", text)
    text = _EMBEDDED_EMAIL_RE.sub("[REDACTED:email]", text)
    text = _scrub_ibans(text)
    text = _DIGIT_RUN_RE.sub(_scrub_digit_run, text)
    text = _EMBEDDED_SSN_RE.sub("[REDACTED:ssn]", text)
    text = _EMBEDDED_PHONE_RE.sub("[REDACTED:phone]", text)
    text = _LABELLED_RE.sub(_scrub_labelled, text)
    return _EMBEDDED_IPV4_RE.sub("[REDACTED:ip_address]", text)


def is_shareable_value(value: str) -> bool:
    """Whether a profiled value may go into generated code or an agent's context: it holds no
    recognizable PII, and isn't a mask, which would be wrong in a list of allowed values."""
    return "[REDACTED" not in value and not _MASKED_RE.fullmatch(value) and scrub_text(value) == value


def redact_value(value: str, findings: Sequence[PiiFinding]) -> str:
    """Mask one value of a column with these findings. Without any, mask the PII inside it.

    An e-mail address keeps its domain and a phone number its last four digits, but only if
    that is all the value is: such a column may hold anything else too.
    """
    if not findings:
        return scrub_text(value)
    whole = value.strip()
    if _MASKED_RE.fullmatch(whole):
        return whole
    top_cat = findings[0].category
    if top_cat == "email" and EMAIL_RE.fullmatch(whole):
        local, domain = whole.split("@", 1)
        if scrub_text(domain) == domain:
            return f"{local[:1]}***@{domain}"
    if top_cat == "phone" and PHONE_RE.fullmatch(whole):
        return f"***-***-{whole[-4:]}"
    return f"[REDACTED:{top_cat}]"


def redact_profile(profile: ColumnProfile, *, redact_governance: bool = False) -> bool:
    """Mask every observed value in `profile`, in place. Returns whether the column as a whole is
    sensitive: it has PII findings or, with `redact_governance`, holds prices or export-controlled data.

    A whole-table minimum or maximum may be a value that detect_pii never sampled, so the values
    of a column without findings are each checked too.
    """
    governance = next(
        (g.category for g in profile.governance_findings if g.category in SENSITIVE_GOVERNANCE_CATEGORIES),
        None,
    )
    if not redact_governance or profile.pii_findings:
        governance = None
    sensitive = bool(profile.pii_findings or governance)
    masked_any = False

    def mask(value: str) -> str:
        nonlocal masked_any
        masked = f"[REDACTED:{governance}]" if governance else redact_value(value, profile.pii_findings)
        masked_any = masked_any or masked != value
        return masked

    profile.sample_values = [mask(v) for v in profile.sample_values]
    profile.top_values = [vf.model_copy(update={"value": mask(vf.value)}) for vf in profile.top_values]
    if profile.min_value is not None:
        profile.min_value = mask(profile.min_value)
    if profile.max_value is not None:
        profile.max_value = mask(profile.max_value)
    if profile.freshness_max_timestamp is not None:
        profile.freshness_max_timestamp = mask(profile.freshness_max_timestamp)
    if profile.profile_error is not None:
        profile.profile_error = scrub_text(profile.profile_error)
    for number in (profile.mean, profile.p25, profile.p50, profile.p75):
        # A quantile may be a card number that is in none of the lists above.
        if number is not None and not is_shareable_value(f"{number:.0f}"):
            masked_any = True
    if sensitive:
        profile.freshness_age_hours = None  # it gives the latest date away
    if sensitive or masked_any:
        # A quantile is a value of the column, and the mean of a constant column is too.
        profile.mean = profile.stddev = None
        profile.p25 = profile.p50 = profile.p75 = None
    return sensitive


PLANT_ISOLATION_PATTERNS = [
    re.compile(r"^(?:werks|bukrs|lgort|plant_?id|plant_?code|site_?id|site_?code|facility_?id|facility_?code|factory_?id|factory_?code|mill_?code)$", re.I),
    re.compile(r"(?:^|_)(?:plant_id|plant_code|site_id|site_code|facility_id|factory_code)(?:$|_)", re.I),
]

COMMERCIAL_PATTERNS = [
    re.compile(
        r"(?:^|_)(?:unit_cost|std_cost|standard_cost|standard_price|moving_avg_price|bom_cost|labor_cost|overhead_cost|margin|gross_margin|supplier_price|contract_price|purchase_price|vendor_cost|wholesale_price|net_cost|net_price|cost_price|stprs|verpr|netpr)(?:$|_)",
        re.I,
    ),
]

IP_EXPORT_PATTERNS = [
    re.compile(
        r"(?:^|_)(?:cad_path|cad_file|cad_uri|cad_drawing(?:_path|_file)?|cad_model|drawing_path|drawing_file|drawing_no|drawing_num|drawing_number|blueprint|spec_doc|spec_uri|itar|itar_class|eccn|export_control|cage_code|defense_contract|formula_recipe|process_recipe|proprietary_spec)(?:$|_)",
        re.I,
    ),
]


def detect_governance(
    column_name: str,
    canonical_type: CanonicalType,
    semantic_name: str | None = None,
) -> list[GovernanceFinding]:
    """Detect manufacturing governance & Unity Catalog policy signals (plant row filters, cost masks, ITAR/IP)."""
    findings: list[GovernanceFinding] = []
    candidates = [re.sub(r"[\s\-]+", "_", column_name.strip())]
    if semantic_name:
        sem_norm = re.sub(r"[\s\-]+", "_", semantic_name.strip())
        if sem_norm and sem_norm not in candidates:
            candidates.append(sem_norm)

    if any(p.search(c) for c in candidates for p in PLANT_ISOLATION_PATTERNS):
        findings.append(
            GovernanceFinding(
                category="plant_isolation_key",
                confidence="high",
                uc_policy="row_filter",
                uc_tag_key="governance_scope",
                uc_tag_value="plant_isolation",
                evidence=[f"Column '{column_name}' matches plant/site/facility isolation key pattern (candidate UC row filter)."],
            )
        )

    if any(p.search(c) for c in candidates for p in COMMERCIAL_PATTERNS) and canonical_type in {"decimal", "float", "integer", "string", "other"}:
        findings.append(
            GovernanceFinding(
                category="commercial_sensitive",
                confidence="high" if canonical_type in {"decimal", "float"} else "medium",
                uc_policy="column_mask",
                uc_tag_key="sensitivity",
                uc_tag_value="commercial_cost",
                evidence=[f"Column '{column_name}' matches sensitive cost/margin/supplier pricing pattern (candidate UC column mask)."],
            )
        )

    if any(p.search(c) for c in candidates for p in IP_EXPORT_PATTERNS):
        findings.append(
            GovernanceFinding(
                category="ip_or_export_controlled",
                confidence="high",
                uc_policy="column_mask",
                uc_tag_key="compliance",
                uc_tag_value="itar_ear_ip",
                evidence=[f"Column '{column_name}' matches CAD/blueprint/ITAR/export-control/recipe IP pattern."],
            )
        )

    return findings

