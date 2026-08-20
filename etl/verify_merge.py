import sqlite3
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
c = sqlite3.connect(ROOT / "data" / "people.db")
c.row_factory = sqlite3.Row


def q(sql, args=()):
    return [dict(r) for r in c.execute(sql, args)]


print("=== duplicate names (distinct people) ===")
for r in q(
    """
    select canonical_name, count(*) n
    from people group by canonical_name having n>1
    """
):
    print(r)

print("\n=== Verma aliases ===")
print(q("select * from person_name_aliases where name like '%Verma%'"))
print(q("select person_id, canonical_name, canonical_email, canonical_phone, source_count from people where canonical_name like '%Verma%'"))

print("\n=== Nikhil Chopra ===")
print(q(
    """
    select p.person_id, p.canonical_name, p.canonical_phone, group_concat(e.email) emails, p.source_count
    from people p left join person_emails e using(person_id)
    where p.canonical_name='Nikhil Chopra' group by p.person_id
    """
))

print("\n=== Arjun Mehta ===")
for r in q(
    "select person_id, canonical_name, canonical_email, canonical_phone, canonical_city, source_count, match_notes from people where canonical_name='Arjun Mehta'"
):
    print(r)
    print("  sources", q("select source, source_row from person_sources where person_id=?", (r["person_id"],)))

print("\n=== Deepak Nair ===")
print(q(
    "select person_id, canonical_email, canonical_phone, canonical_city, gig_status, source_count, match_notes from people where canonical_name='Deepak Nair'"
))

print("\n=== Isha Chopra sources ===")
print(q(
    """
    select p.person_id, p.source_count, s.source, s.source_row
    from people p join person_sources s using(person_id)
    where p.canonical_name='Isha Chopra'
    """
))

print("\n=== 2-source gig+cbnexus (name merges) ===")
print(q(
    """
    select canonical_name, canonical_email, canonical_phone, canonical_city, source_count, match_notes
    from people
    where source_count=2 and match_notes like '%cbnexus%' and match_notes like '%gig%'
    order by canonical_name
    """
))

print("\n=== issues non-info ===")
print(q("select severity, issue_type, count(*) n from data_quality_issues where severity!='info' group by 1,2"))
print("name_merge", q("select detail from data_quality_issues where issue_type='name_merge'"))
print("not_merged", q("select detail from data_quality_issues where issue_type='same_name_not_merged'"))

print("\n=== 3-source people ===")
for r in q(
    """
    select canonical_name, canonical_email, canonical_phone, canonical_city,
           current_ctc_inr, gig_status, gig_rate_inr_monthly, cb_verified, projects_completed
    from people where source_count=3 order by canonical_name
    """
):
    print(r)
