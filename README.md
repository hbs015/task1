# People merge warehouse (assignment)

SQLite warehouse that turns three messy, overlapping CSVs into **one row per real person**. No identifier is shared across all three files, so matching is done on normalized phone, email, and (carefully) name.

| Source file | System | Rows in file | Kept after junk drop |
|---|---|---|---|
| `data/raw/source1_naukri_applicants.csv` | Naukri applicants | 42 data + header | 42 |
| `data/raw/source2_gig_workers.csv` | Gig workers | 32 data + header | 31 (blank row dropped) |
| `data/raw/source3_cbnexus_contacts.csv` | CB Nexus contacts | 31 data + header | 30 (embedded header dropped) |

**Result of last ingest:** 103 source rows → **55 people**. 15 appear in all three systems. 30 appear in more than one.

---

## Task 1 — setup

Requires **Python 3.10+**. No third-party packages.

```bash
python etl/ingest_people.py
```

This rebuilds `data/people.db` from the CSVs in `data/raw/` (falls back to `d:\Downloads\` if those copies are missing).

Sanity checks (homonyms, aliases, source lineage):

```bash
python etl/verify_merge.py
```

Inspect the warehouse:

```bash
sqlite3 data/people.db
```

```sql
.tables
SELECT count(*) FROM people;
SELECT canonical_name, canonical_email, canonical_phone, source_count, match_notes
FROM people
ORDER BY source_count DESC, canonical_name
LIMIT 20;

-- lineage for one person
SELECT source, source_row, match_reason FROM person_sources WHERE person_id = 8;

-- everything the pipeline flagged
SELECT severity, issue_type, count(*) FROM data_quality_issues GROUP BY 1, 2;
```

On Windows, if `sqlite3` is not installed, use:

```bash
python -c "import sqlite3; c=sqlite3.connect('data/people.db'); print(c.execute('select count(*) from people').fetchone())"
```

### Schema (what “one record” means)

- `people` — canonical person (name, email, 10-digit phone, city, Naukri CTC/date/experience, gig rate/status, CB verified/projects).
- `person_emails` / `person_phones` / `person_name_aliases` — aliases (`alt.` emails, `R. Verma` vs `Rohit Verma`).
- `person_skills` — union of skills, title-cased.
- `person_sources` — every original row still attached (nothing is thrown away except junk rows).
- `data_quality_issues` — automated log of mess the parser found.

### How people are matched

There is **no common ID**. Order of evidence:

1. **Phone** after stripping `+91`, `91`, leading `0`, and punctuation → 10-digit mobile (strong).
2. **Email** lowercased; `alt.nikhil.chopra70@…` treated as the same mailbox as `nikhil.chopra70@…` (strong).
3. **Full name** only when the clusters do **not** already have conflicting emails or phones, and cities do not disagree (weak). This is how gig-only `Manish Bhatia` (email, no phone) joins CB Nexus `MANISH BHATIA` (phone, no email).

Name+city is **not** enough by itself. Two **Arjun Mehtas** both in Noida stay two people because emails `arjun.mehta9@…` vs `arjun.mehta77@…` and phones `9000000131` vs `9000000272` conflict. The leftover CB Nexus Arjun (phone `…272`, no email) is allowed to attach to the gig Arjun (email `…77`, no phone).

Two **Deepak Nairs** stay two people: Bengaluru / `deepak.nair44@…` / `9000000296` vs Delhi / `deepak.nair57@…` / no phone.

---

## Task 4 — data issues report (the three CSVs)

Every problem below was found in the files. “What we did” is implemented in `etl/ingest_people.py` and written to `data_quality_issues`.

### Cross-cutting

| # | Problem | What we did |
|---|---|---|
| 1 | No shared primary key across Naukri / gig / CB Nexus | Match on normalized phone, then email, then unique name without identifier conflict. Store every source row on `person_sources`. |
| 2 | Same human, different name spellings (`R. Verma` vs `Rohit Verma`, `ALL CAPS` vs Title Case) | Title-case names; keep aliases; prefer the longer non-initials form as canonical. Initials still merge when email/phone match. |
| 3 | City aliases and noise: `Bangalore`/`bengaluru`, `Gurgaon`/`gurugram `, `Delhi`/`New Delhi`/`Delhi NCR`, `NOIDA`/`Noida `, mixed case, trailing spaces | Map to Bengaluru, Gurugram, Delhi, Noida, Pune. |
| 4 | Skills lowercased in gig, mixed in Naukri (`langchain` vs `LangChain`) | Split on comma, map known skills to a canonical label, store distinct skills. |

### source1_naukri_applicants.csv

| # | Problem | Example | What we did |
|---|---|---|---|
| 5 | Duplicate rows for one person under two names | `R. Verma` and `Rohit Verma` share `rohit.verma13@…` and `9000000294` | Union-find on email+phone → one `people` row, both names in `person_name_aliases`. |
| 6 | Alternate email prefix | `alt.nikhil.chopra70@example.com` and `nikhil.chopra70@example.com`, same phone | Strip `alt.` for matching; keep the `alt.` address as an alias. |
| 7 | Phone formats | `+919000000254`, `09000000287`, `9000000237` | Digits only; drop `91` country code / leading `0`; store 10-digit `canonical_phone`. |
| 8 | CTC unit mix | `4.2` (lakhs) next to `417964` (INR) | If value `< 50`, treat as INR lakhs × 100,000; else treat as INR. Logged as `ctc_unit_lakhs` / `ctc_unit_inr`. |
| 9 | Date formats | `24-07-2026`, `2026-08-08`, `7 Jul 2026`, `07/13/2026` | Try ISO, `DD-MM-YYYY`, `D Mon YYYY`, then `MM/DD/YYYY`. `07/13/2026` is only valid as US-style, so slash dates are parsed MDY. Stored as ISO `YYYY-MM-DD`. |

### source2_gig_workers.csv

| # | Problem | Example | What we did |
|---|---|---|---|
| 10 | Completely empty row | row after Tanvi Gupta | Drop; log `empty_row`. |
| 11 | **Shifted columns** (fields rotated left) | email cell is `"react, javascript, mysql"`, name cell is the email, rate cell is `"Isha Chopra"` | Detect “email looks like a skill list + name looks like an email + status landed in skills”; reconstruct the row. Log `shifted_columns`. |
| 12 | Duplicate of Isha Chopra after that repair | rows 7 and 20, same email | Same email → one person; both raw rows kept on `person_sources`. |
| 13 | Emails in ALL CAPS | `ISHA.CHOPRA95@MAILTEST.EXAMPLE.ORG` | Lowercase. Log `email_case`. |
| 14 | Rate units mixed | `1415/hr` vs `15k/month` vs `72k/month` | Parse; store raw string plus `gig_rate_inr_monthly` (hourly × 160 working hours). |
| 15 | Status casing | `Active` / `ACTIVE` / `active` / `paused` / `Inactive` | Normalize to `active` \| `inactive` \| `paused`. |
| 16 | Same display name, different people | `Deepak Nair` on `deepak.nair44@…` (Bengaluru) vs `deepak.nair57@…` (Delhi) | Email conflict → **not** merged. Logged `same_name_not_merged`. |
| 17 | No phone column | entire file | Match gig rows on email first; attach CB Nexus via name when safe. |

### source3_cbnexus_contacts.csv

| # | Problem | Example | What we did |
|---|---|---|---|
| 18 | Header repeated in the middle of the file | row `Name,Phone Number,City,Verified,Projects Completed` | Skip; log `duplicate_header`. |
| 19 | No email column | entire file | Phone-first match to Naukri; name-match to gig when no identifier conflict. |
| 20 | Phone formats | `919000000231`, `+91-9000000131`, `9000000268` | Same 10-digit normalization as Naukri. |
| 21 | Verified flag vocabulary | `Y` / `yes` / `Yes` / `N` / `No` | Map to `cb_verified` 1/0. |
| 22 | Homonyms with different phones | two `Arjun Mehta` in Noida: `…131` vs `…272` | Phone conflict → two people. Naukri Arjun (`mehta9`, `…131`) stays with CB `…131`. Gig Arjun (`mehta77`) is joined to CB `…272` by unique-name + no conflict. |

### Intentional non-merges (checked by hand)

- **Arjun Mehta** ×2 — different email and phone.
- **Deepak Nair** ×2 — different email and city.

---

## Stuck log (Task 1)

Hiring brief: the 2–3 hardest places, what was tried, what was rejected.

### 1. “Same name + same city ⇒ same person” almost ate the two Arjun Mehtas

**Stuck:** After normalizing `Gurgaon`/`Noida` I had several name collisions. A naive `name + city` join would merge both Noida Arjun Mehtas.

**Tried:** (a) Match only on email. That leaves CB Nexus (no email) unmatched. (b) Match on name+city always. That wrongly collapses the Arjuns. (c) Fuzzy name similarity (Levenshtein). Rejected — the dataset is small, names are already clean enough, and fuzzy match would still merge the two Arjuns.

**Unstuck:** Phone and email first (union-find). Name merge only if emails don’t conflict **and** phones don’t conflict. Conflicting Arjun clusters stay split; the CB row that only has phone `…272` can still attach to the gig row that only has email `mehta77`.

**Searched / asked:** “record linkage union-find email phone”, “entity resolution homonyms”. Did not use an LLM to invent extra IDs.

### 2. CTC: is `4.2` four rupees or 4.2 LPA?

**Stuck:** Naukri `Current CTC` is a mix of `4.2` and `417964` in the same column. Treating everything as INR makes people earn ₹4. Treating everything as lakhs makes people earn ₹41 crore.

**Tried:** Median split; “if it has a decimal it’s lakhs”. Rejected the decimal rule — `10.0` is lakhs but `10.3` also is, while `417964` has no decimal and is INR.

**Unstuck:** Looked at the actual range: every value is either **≤ 11.9** or **≥ 327287**. Threshold `< 50` → lakhs × 1e5, else INR. Logged which rule fired so a reviewer can disagree.

### 3. Gig row whose “email” was a skill list

**Stuck:** `csv.DictReader` still returned 6 columns, so it didn’t look like a parse error. Downstream `norm_email("react, javascript, mysql")` just failed and the person vanished.

**Tried:** Drop any row without `@`. That silently deletes Isha Chopra’s duplicate. Rejected — the values were clearly rotated (email in the name column, `"1406/hr"` in the city column, `"active"` in skills).

**Unstuck:** Heuristic: if the email field contains commas, the name field looks like an email, the location field looks like a rate, and the skills field is a status word → rotate fields back. Logged `shifted_columns`. After repair she matches the other Isha Chopra row on email.

---

## Project layout

```
README.md
requirements.txt
data/raw/                 original CSVs
data/people.db            SQLite warehouse (rebuilt by ingest)
data/ingest_summary.json
etl/schema.sql
etl/ingest_people.py
etl/verify_merge.py
```
