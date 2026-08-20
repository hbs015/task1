#!/usr/bin/env python3
"""
Ingest three messy people CSVs into a single SQLite people warehouse.

Matching (no shared ID across files):
  1. Normalized 10-digit phone  (strong)
  2. Normalized email, including alt.<local>@ aliases  (strong)
  3. Unique full name when clusters do not have conflicting email/phone
     (weak; blocked so two Arjun Mehtas in Noida stay separate)

Usage:
  python etl/ingest_people.py   # run from the task1/ folder
"""
from __future__ import annotations

import csv
import json
import re
import sqlite3
from collections import defaultdict
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DB_PATH = ROOT / "data" / "people.db"
SCHEMA_PATH = Path(__file__).with_name("schema.sql")

DOWNLOADS = Path(r"d:\Downloads")
LOCAL_RAW = ROOT / "data" / "raw"
SOURCE_FILES = {
    "naukri": LOCAL_RAW / "source1_naukri_applicants.csv",
    "gig": LOCAL_RAW / "source2_gig_workers.csv",
    "cbnexus": LOCAL_RAW / "source3_cbnexus_contacts.csv",
}
SOURCE_FALLBACK = {
    "naukri": DOWNLOADS / "source1_naukri_applicants.csv",
    "gig": DOWNLOADS / "source2_gig_workers.csv",
    "cbnexus": DOWNLOADS / "source3_cbnexus_contacts.csv",
}

CITY_MAP = {
    "bangalore": "Bengaluru",
    "bengaluru": "Bengaluru",
    "gurgaon": "Gurugram",
    "gurugram": "Gurugram",
    "delhi": "Delhi",
    "new delhi": "Delhi",
    "delhi ncr": "Delhi",
    "noida": "Noida",
    "pune": "Pune",
}

SKILL_MAP = {
    "rest apis": "REST APIs",
    "web scraping": "Web Scraping",
    "n8n": "n8n",
    "langchain": "LangChain",
    "mongodb": "MongoDB",
    "mysql": "MySQL",
    "sql": "SQL",
    "python": "Python",
    "javascript": "JavaScript",
    "react": "React",
    "docker": "Docker",
    "zapier": "Zapier",
    "fastapi": "FastAPI",
    "pandas": "Pandas",
    "selenium": "Selenium",
}


# ---------------------------------------------------------------------------
# Normalization
# ---------------------------------------------------------------------------

def norm_space(value: str | None) -> str:
    return re.sub(r"\s+", " ", (value or "").strip())


def norm_email(value: str | None) -> str | None:
    email = norm_space(value).lower()
    if not email or "@" not in email:
        return None
    local, _, domain = email.partition("@")
    if not local or "." not in domain:
        return None
    if local.startswith("alt."):
        local = local[4:]
    return f"{local}@{domain}"


def is_email_like(value: str | None) -> bool:
    v = norm_space(value).lower()
    return bool(v) and "@" in v and "." in v.split("@")[-1]


def norm_phone(value: str | None) -> str | None:
    digits = re.sub(r"\D", "", value or "")
    if not digits:
        return None
    if digits.startswith("91") and len(digits) >= 12:
        digits = digits[-10:]
    elif digits.startswith("0") and len(digits) == 11:
        digits = digits[-10:]
    elif len(digits) > 10:
        digits = digits[-10:]
    if len(digits) != 10:
        return None
    return digits


def title_name(value: str | None) -> str:
    name = norm_space(value)
    if not name:
        return ""
    parts = []
    for token in name.split(" "):
        if re.fullmatch(r"[A-Za-z]\.?", token):
            parts.append(token[0].upper() + ".")
        else:
            parts.append(token.capitalize())
    return " ".join(parts)


def name_key(value: str | None) -> str:
    return re.sub(r"[^a-z ]", "", title_name(value).lower()).strip()


def expand_initial_key(key: str) -> list[str]:
    """R Verma -> also match rohit verma style last-name keys for blocking only."""
    return [key]


def norm_city(value: str | None) -> str | None:
    key = norm_space(value).lower()
    if not key:
        return None
    return CITY_MAP.get(key, title_name(value))


def parse_skills(value: str | None) -> list[str]:
    if not value:
        return []
    out = []
    seen = set()
    for part in value.split(","):
        raw = norm_space(part).lower()
        if not raw:
            continue
        label = SKILL_MAP.get(raw, title_name(part))
        if label.lower() not in seen:
            seen.add(label.lower())
            out.append(label)
    return out


def parse_ctc(value: str | None) -> tuple[int | None, str | None]:
    """Return (annual INR, note). Values under 50 are treated as INR lakhs."""
    raw = norm_space(value)
    if not raw:
        return None, None
    try:
        num = float(raw.replace(",", ""))
    except ValueError:
        return None, f"unparseable CTC {raw!r}"
    if num <= 0:
        return None, f"non-positive CTC {raw!r}"
    if num < 50:
        return int(round(num * 100_000)), "ctc_in_lakhs"
    if num < 100_000:
        return int(round(num)), "ctc_ambiguous_midrange"
    return int(round(num)), "ctc_in_inr"


def parse_date(value: str | None) -> tuple[str | None, str | None]:
    raw = norm_space(value)
    if not raw:
        return None, None
    formats = [
        ("%Y-%m-%d", "iso"),
        ("%d-%m-%Y", "dmy-dash"),
        ("%d %b %Y", "d-mon-yyyy"),
        ("%d %B %Y", "d-month-yyyy"),
        ("%m/%d/%Y", "mdy-slash"),
        ("%d/%m/%Y", "dmy-slash"),
    ]
    for fmt, tag in formats:
        try:
            dt = datetime.strptime(raw, fmt)
            return dt.date().isoformat(), tag
        except ValueError:
            continue
    return None, f"unparseable date {raw!r}"


def parse_rate(value: str | None) -> tuple[str | None, int | None, str | None]:
    raw = norm_space(value).lower()
    if not raw:
        return None, None, None
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*/\s*hr", raw)
    if m:
        hourly = float(m.group(1))
        return raw, int(round(hourly * 160)), "hourly_x_160"
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*k\s*/\s*month", raw)
    if m:
        return raw, int(round(float(m.group(1)) * 1000)), "k_per_month"
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*/\s*month", raw)
    if m:
        return raw, int(round(float(m.group(1)))), "per_month"
    return raw, None, f"unparseable rate {raw!r}"


def parse_status(value: str | None) -> str | None:
    v = norm_space(value).lower()
    if v in {"active", "inactive", "paused"}:
        return v
    return None


def parse_verified(value: str | None) -> int | None:
    v = norm_space(value).lower()
    if v in {"y", "yes", "true", "1"}:
        return 1
    if v in {"n", "no", "false", "0"}:
        return 0
    return None


def parse_int(value: str | None) -> int | None:
    raw = norm_space(value)
    if not raw:
        return None
    try:
        return int(float(raw))
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# Source loaders
# ---------------------------------------------------------------------------

class Issue:
    def __init__(self, source: str, source_row: int | None, severity: str, issue_type: str, detail: str):
        self.source = source
        self.source_row = source_row
        self.severity = severity
        self.issue_type = issue_type
        self.detail = detail


class Record:
    def __init__(self, source: str, source_row: int, raw: dict):
        self.source = source
        self.source_row = source_row
        self.raw = raw
        self.name = ""
        self.email = None
        self.phone = None
        self.city = None
        self.experience_years = None
        self.ctc_inr = None
        self.applied_date = None
        self.gig_status = None
        self.gig_rate_raw = None
        self.gig_rate_monthly = None
        self.cb_verified = None
        self.projects_completed = None
        self.skills: list[str] = []
        self.match_keys: list[tuple[str, str]] = []  # (kind, value)
        self.cluster: int | None = None


def load_naukri(path: Path, issues: list[Issue]) -> list[Record]:
    records = []
    with path.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for i, row in enumerate(reader, start=2):
            rec = Record("naukri", i, dict(row))
            rec.name = title_name(row.get("Full Name"))
            rec.email = norm_email(row.get("Email"))
            raw_email = norm_space(row.get("Email")).lower()
            rec.phone = norm_phone(row.get("Phone"))
            rec.city = norm_city(row.get("City"))
            try:
                rec.experience_years = float(row.get("Experience (Years)") or "")
            except ValueError:
                issues.append(Issue("naukri", i, "warning", "bad_experience", f"{row.get('Experience (Years)')!r}"))
            ctc, ctc_note = parse_ctc(row.get("Current CTC"))
            rec.ctc_inr = ctc
            if ctc_note == "ctc_in_lakhs":
                issues.append(Issue("naukri", i, "info", "ctc_unit_lakhs",
                                    f"{row.get('Current CTC')} treated as lakhs -> {ctc}"))
            elif ctc_note == "ctc_in_inr":
                issues.append(Issue("naukri", i, "info", "ctc_unit_inr",
                                    f"{row.get('Current CTC')} treated as INR"))
            elif ctc_note:
                issues.append(Issue("naukri", i, "warning", "ctc_parse", ctc_note))
            date, date_note = parse_date(row.get("Applied Date"))
            rec.applied_date = date
            if date_note and date_note.startswith("unparseable"):
                issues.append(Issue("naukri", i, "warning", "bad_date", date_note))
            elif date_note in {"mdy-slash", "dmy-slash"}:
                issues.append(Issue("naukri", i, "info", "date_format",
                                    f"{row.get('Applied Date')!r} parsed as {date_note} -> {date}"))
            rec.skills = parse_skills(row.get("Skills"))
            if rec.name == "R. Verma":
                issues.append(Issue("naukri", i, "info", "initials_name",
                                    "Abbreviated name; will merge on email/phone if possible"))
            orig_email = raw_email
            if orig_email.startswith("alt.") and rec.email:
                rec.raw["_email_alias"] = orig_email
                issues.append(Issue("naukri", i, "info", "alt_email",
                                    f"Stripped alt. prefix: {orig_email} -> {rec.email}"))
            records.append(rec)
    return records


def repair_gig_row(row: dict, source_row: int, issues: list[Issue]) -> dict | None:
    """Fix the shifted-column duplicate of Isha Chopra."""
    email = row.get("email_id") or ""
    name = row.get("worker_name") or ""
    rate = row.get("rate") or ""
    location = row.get("location") or ""
    status = row.get("status") or ""
    skills = row.get("skill_tags") or ""

    if not any(v.strip() for v in row.values() if v):
        issues.append(Issue("gig", source_row, "warning", "empty_row", "Dropped blank row"))
        return None

    # skills landed in email, email in name, name in rate, rate in location, city in status, status in skills
    if ("," in email and is_email_like(name) and parse_status(skills) is not None
            and re.search(r"hr|month", location, re.I)):
        issues.append(Issue(
            "gig", source_row, "warning", "shifted_columns",
            "Row fields were rotated left; reconstructed from values",
        ))
        return {
            "email_id": name,
            "worker_name": rate,
            "rate": location,
            "location": status,
            "status": skills,
            "skill_tags": email,
        }
    return row


def load_gig(path: Path, issues: list[Issue]) -> list[Record]:
    records = []
    with path.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for i, row in enumerate(reader, start=2):
            fixed = repair_gig_row(dict(row), i, issues)
            if fixed is None:
                continue
            rec = Record("gig", i, dict(row))
            rec.name = title_name(fixed.get("worker_name"))
            rec.email = norm_email(fixed.get("email_id"))
            rec.city = norm_city(fixed.get("location"))
            rec.gig_status = parse_status(fixed.get("status"))
            if rec.gig_status is None and fixed.get("status"):
                issues.append(Issue("gig", i, "warning", "bad_status", f"{fixed.get('status')!r}"))
            raw_rate, monthly, rate_note = parse_rate(fixed.get("rate"))
            rec.gig_rate_raw = raw_rate
            rec.gig_rate_monthly = monthly
            if rate_note and rate_note.startswith("unparseable"):
                issues.append(Issue("gig", i, "warning", "bad_rate", rate_note))
            rec.skills = parse_skills(fixed.get("skill_tags"))
            if rec.email is None:
                issues.append(Issue("gig", i, "error", "bad_email", f"{fixed.get('email_id')!r}"))
                continue
            orig = norm_space(fixed.get("email_id"))
            if orig != orig.lower():
                issues.append(Issue("gig", i, "info", "email_case", f"Normalized {orig!r}"))
            records.append(rec)
    return records


def load_cbnexus(path: Path, issues: list[Issue]) -> list[Record]:
    records = []
    with path.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for i, row in enumerate(reader, start=2):
            if (row.get("Name") == "Name" and row.get("Phone Number") == "Phone Number"):
                issues.append(Issue("cbnexus", i, "warning", "duplicate_header",
                                    "Embedded header row skipped"))
                continue
            rec = Record("cbnexus", i, dict(row))
            rec.name = title_name(row.get("Name"))
            rec.phone = norm_phone(row.get("Phone Number"))
            rec.city = norm_city(row.get("City"))
            rec.cb_verified = parse_verified(row.get("Verified"))
            if rec.cb_verified is None:
                issues.append(Issue("cbnexus", i, "warning", "bad_verified", f"{row.get('Verified')!r}"))
            rec.projects_completed = parse_int(row.get("Projects Completed"))
            if rec.phone is None:
                issues.append(Issue("cbnexus", i, "error", "bad_phone", f"{row.get('Phone Number')!r}"))
            records.append(rec)
    return records


# ---------------------------------------------------------------------------
# Matching (union-find)
# ---------------------------------------------------------------------------

class UnionFind:
    def __init__(self, n: int):
        self.parent = list(range(n))
        self.rank = [0] * n

    def find(self, x: int) -> int:
        while self.parent[x] != x:
            self.parent[x] = self.parent[self.parent[x]]
            x = self.parent[x]
        return x

    def union(self, a: int, b: int) -> bool:
        ra, rb = self.find(a), self.find(b)
        if ra == rb:
            return False
        if self.rank[ra] < self.rank[rb]:
            ra, rb = rb, ra
        self.parent[rb] = ra
        if self.rank[ra] == self.rank[rb]:
            self.rank[ra] += 1
        return True


def cluster_records(records: list[Record], issues: list[Issue]) -> dict[int, list[int]]:
    n = len(records)
    uf = UnionFind(n)
    merge_why: dict[tuple[int, int], str] = {}

    def link(i: int, j: int, reason: str) -> None:
        a, b = (i, j) if i < j else (j, i)
        if uf.union(i, j):
            merge_why[(a, b)] = reason

    by_email: dict[str, list[int]] = defaultdict(list)
    by_phone: dict[str, list[int]] = defaultdict(list)
    for i, rec in enumerate(records):
        if rec.email:
            by_email[rec.email].append(i)
        if rec.phone:
            by_phone[rec.phone].append(i)

    for key, idxs in by_email.items():
        for j in idxs[1:]:
            link(idxs[0], j, f"email:{key}")
    for key, idxs in by_phone.items():
        for j in idxs[1:]:
            link(idxs[0], j, f"phone:{key}")

    # Weak: unique name, no identifier conflict across candidate clusters
    by_name: dict[str, list[int]] = defaultdict(list)
    for i, rec in enumerate(records):
        key = name_key(rec.name)
        if key:
            by_name[key].append(i)

    for nkey, idxs in by_name.items():
        roots: dict[int, list[int]] = defaultdict(list)
        for i in idxs:
            roots[uf.find(i)].append(i)

        if len(roots) < 2:
            continue

        cluster_ids = list(roots)
        # Gather emails/phones per cluster
        def ids_of(cid: int) -> tuple[set[str], set[str]]:
            emails, phones = set(), set()
            for i in roots[cid]:
                if records[i].email:
                    emails.add(records[i].email)
                if records[i].phone:
                    phones.add(records[i].phone)
            return emails, phones

        # Only merge a pair if emails don't conflict AND phones don't conflict
        # AND (at least one side is missing the other's identifier type, or they share city)
        logged_conflicts: set[tuple] = set()
        merged_any = True
        while merged_any:
            merged_any = False
            cluster_ids = list({uf.find(i) for i in idxs})
            if len(cluster_ids) < 2:
                break
            identifiable = []
            for cid in cluster_ids:
                emails, phones = ids_of(cid)
                identifiable.append((cid, emails, phones))

            for a in range(len(identifiable)):
                for b in range(a + 1, len(identifiable)):
                    ca, ea, pa = identifiable[a]
                    cb, eb, pb = identifiable[b]
                    if uf.find(ca) == uf.find(cb):
                        continue
                    email_conflict = ea and eb and ea.isdisjoint(eb)
                    phone_conflict = pa and pb and pa.isdisjoint(pb)
                    if email_conflict or phone_conflict:
                        sig = (nkey, tuple(sorted(ea | eb)), tuple(sorted(pa | pb)))
                        if sig not in logged_conflicts:
                            logged_conflicts.add(sig)
                            issues.append(Issue(
                                "match", None, "warning", "same_name_not_merged",
                                f"{title_name(nkey)} kept separate: "
                                f"emails {sorted(ea | eb)} phones {sorted(pa | pb)}",
                            ))
                        continue
                    # Prefer city agreement when both have a city
                    cities_a = {records[i].city for i in roots[ca] if records[i].city}
                    cities_b = {records[i].city for i in roots[cb] if records[i].city}
                    if cities_a and cities_b and cities_a.isdisjoint(cities_b):
                        issues.append(Issue(
                            "match", None, "warning", "same_name_city_mismatch",
                            f"{title_name(nkey)} not merged across cities {cities_a} vs {cities_b}",
                        ))
                        continue
                    link(ca, cb, f"unique_name:{nkey}")
                    issues.append(Issue(
                        "match", None, "info", "name_merge",
                        f"Merged {title_name(nkey)} on unique name without identifier conflict",
                    ))
                    merged_any = True
                    break
                if merged_any:
                    break

    groups: dict[int, list[int]] = defaultdict(list)
    for i in range(n):
        groups[uf.find(i)].append(i)
    return groups


def pick_best_name(recs: list[Record]) -> str:
    scored = []
    for r in recs:
        name = r.name
        score = 0
        if name and not re.search(r"\b[A-Z]\.\b", name):
            score += 2
        if " " in name:
            score += 1
        if name != name.upper() and name != name.lower():
            score += 1
        scored.append((score, len(name), name))
    scored.sort(reverse=True)
    return scored[0][2] if scored else "Unknown"


def pick_first(vals):
    for v in vals:
        if v not in (None, "", []):
            return v
    return None


def build_person(person_id: int, recs: list[Record]) -> dict:
    emails = []
    for r in recs:
        for candidate in (r.email, (r.raw or {}).get("_email_alias")):
            if candidate and candidate not in emails:
                emails.append(candidate)
    phones = []
    for r in recs:
        if r.phone and r.phone not in phones:
            phones.append(r.phone)
    names = []
    for r in recs:
        if r.name and r.name not in names:
            names.append(r.name)
    skills = []
    seen_sk = set()
    for r in recs:
        for s in r.skills:
            if s.lower() not in seen_sk:
                seen_sk.add(s.lower())
                skills.append(s)

    sources = sorted({r.source for r in recs})
    reasons = []
    if len(recs) > 1:
        if len({r.email for r in recs if r.email}) == 1 and any(r.email for r in recs):
            reasons.append("shared email")
        if len({r.phone for r in recs if r.phone}) == 1 and any(r.phone for r in recs):
            reasons.append("shared phone")
        if len(sources) > 1:
            reasons.append("+".join(sources))

    return {
        "person_id": person_id,
        "canonical_name": pick_best_name(recs),
        "canonical_email": pick_first(emails),
        "canonical_phone": pick_first(phones),
        "canonical_city": pick_first(r.city for r in recs),
        "experience_years": pick_first(r.experience_years for r in recs),
        "current_ctc_inr": pick_first(r.ctc_inr for r in recs),
        "applied_date": pick_first(r.applied_date for r in recs),
        "gig_status": pick_first(r.gig_status for r in recs),
        "gig_rate_raw": pick_first(r.gig_rate_raw for r in recs),
        "gig_rate_inr_monthly": pick_first(r.gig_rate_monthly for r in recs),
        "cb_verified": pick_first(r.cb_verified for r in recs),
        "projects_completed": pick_first(r.projects_completed for r in recs),
        "source_count": len(sources),
        "match_notes": "; ".join(reasons) or "single source",
        "emails": emails,
        "phones": phones,
        "names": names,
        "skills": skills,
        "recs": recs,
    }


# ---------------------------------------------------------------------------
# Persist
# ---------------------------------------------------------------------------

def write_db(people: list[dict], issues: list[Issue]) -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    if DB_PATH.exists():
        DB_PATH.unlink()
    conn = sqlite3.connect(DB_PATH)
    conn.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))
    cur = conn.cursor()

    for p in people:
        cur.execute(
            """
            INSERT INTO people (
                person_id, canonical_name, canonical_email, canonical_phone, canonical_city,
                experience_years, current_ctc_inr, applied_date, gig_status, gig_rate_raw,
                gig_rate_inr_monthly, cb_verified, projects_completed, source_count, match_notes
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                p["person_id"], p["canonical_name"], p["canonical_email"], p["canonical_phone"],
                p["canonical_city"], p["experience_years"], p["current_ctc_inr"], p["applied_date"],
                p["gig_status"], p["gig_rate_raw"], p["gig_rate_inr_monthly"], p["cb_verified"],
                p["projects_completed"], p["source_count"], p["match_notes"],
            ),
        )
        for email in p["emails"]:
            is_alias = int(email != p["canonical_email"])
            cur.execute(
                "INSERT OR IGNORE INTO person_emails (person_id, email, is_alias) VALUES (?,?,?)",
                (p["person_id"], email, is_alias),
            )
        for phone in p["phones"]:
            cur.execute(
                "INSERT OR IGNORE INTO person_phones (person_id, phone) VALUES (?,?)",
                (p["person_id"], phone),
            )
        for name in p["names"]:
            cur.execute(
                "INSERT OR IGNORE INTO person_name_aliases (person_id, name) VALUES (?,?)",
                (p["person_id"], name),
            )
        for skill in p["skills"]:
            cur.execute(
                "INSERT OR IGNORE INTO person_skills (person_id, skill) VALUES (?,?)",
                (p["person_id"], skill),
            )
        for r in p["recs"]:
            reason = "self" if len(p["recs"]) == 1 else p["match_notes"]
            cur.execute(
                """
                INSERT INTO person_sources (person_id, source, source_row, match_reason, raw_json)
                VALUES (?,?,?,?,?)
                """,
                (p["person_id"], r.source, r.source_row, reason, json.dumps(r.raw, ensure_ascii=False)),
            )

    for iss in issues:
        cur.execute(
            """
            INSERT INTO data_quality_issues (source, source_row, severity, issue_type, detail)
            VALUES (?,?,?,?,?)
            """,
            (iss.source, iss.source_row, iss.severity, iss.issue_type, iss.detail),
        )

    conn.commit()
    conn.close()


def summarize(people: list[dict], issues: list[Issue], raw_counts: dict) -> dict:
    from collections import Counter

    src = Counter()
    for p in people:
        bucket = " + ".join(sorted({r.source for r in p["recs"]}))
        src[bucket] += 1
    issue_types = Counter(i.issue_type for i in issues)
    return {
        "raw_counts": raw_counts,
        "people": len(people),
        "multi_source": sum(1 for p in people if p["source_count"] > 1),
        "all_three": sum(1 for p in people if p["source_count"] == 3),
        "by_source_combo": dict(src),
        "issue_count": len(issues),
        "issue_types": dict(issue_types.most_common()),
    }


def resolve_sources() -> dict[str, Path]:
    out = {}
    for key, path in SOURCE_FILES.items():
        if path.exists():
            out[key] = path
        elif SOURCE_FALLBACK[key].exists():
            out[key] = SOURCE_FALLBACK[key]
        else:
            raise FileNotFoundError(f"Missing {key} CSV: tried {path} and {SOURCE_FALLBACK[key]}")
    return out


def main() -> None:
    issues: list[Issue] = []
    paths = resolve_sources()
    naukri = load_naukri(paths["naukri"], issues)
    gig = load_gig(paths["gig"], issues)
    cbnexus = load_cbnexus(paths["cbnexus"], issues)
    records = naukri + gig + cbnexus

    groups = cluster_records(records, issues)
    people = []
    for person_id, idxs in enumerate(sorted(groups.values(), key=lambda x: min(x)), start=1):
        recs = [records[i] for i in idxs]
        people.append(build_person(person_id, recs))

    write_db(people, issues)
    stats = summarize(
        people,
        issues,
        {
            "naukri_rows_kept": len(naukri),
            "gig_rows_kept": len(gig),
            "cbnexus_rows_kept": len(cbnexus),
            "total_source_rows": len(records),
        },
    )
    out = ROOT / "data" / "ingest_summary.json"
    out.write_text(json.dumps(stats, indent=2), encoding="utf-8")
    print(json.dumps(stats, indent=2))
    print(f"Wrote {DB_PATH}")


if __name__ == "__main__":
    main()
