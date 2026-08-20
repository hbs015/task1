-- Canonical people warehouse. One row per real person after cross-source matching.
-- Identifiers live in satellite tables because emails, phones, and names alias.

CREATE TABLE IF NOT EXISTS people (
    person_id            INTEGER PRIMARY KEY,
    canonical_name       TEXT NOT NULL,
    canonical_email      TEXT,
    canonical_phone      TEXT,          -- 10-digit Indian mobile
    canonical_city       TEXT,          -- normalized metro name
    experience_years     REAL,
    current_ctc_inr      INTEGER,       -- annual CTC in INR
    applied_date         TEXT,          -- ISO date from Naukri
    gig_status           TEXT,          -- active | inactive | paused
    gig_rate_raw         TEXT,
    gig_rate_inr_monthly INTEGER,       -- normalized (hourly * 160)
    cb_verified          INTEGER,       -- 0/1
    projects_completed   INTEGER,
    source_count         INTEGER NOT NULL DEFAULT 1,
    match_notes          TEXT
);

CREATE TABLE IF NOT EXISTS person_emails (
    person_id INTEGER NOT NULL REFERENCES people(person_id),
    email     TEXT NOT NULL,
    is_alias  INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (person_id, email)
);

CREATE TABLE IF NOT EXISTS person_phones (
    person_id INTEGER NOT NULL REFERENCES people(person_id),
    phone     TEXT NOT NULL,
    PRIMARY KEY (person_id, phone)
);

CREATE TABLE IF NOT EXISTS person_name_aliases (
    person_id INTEGER NOT NULL REFERENCES people(person_id),
    name      TEXT NOT NULL,
    PRIMARY KEY (person_id, name)
);

CREATE TABLE IF NOT EXISTS person_skills (
    person_id INTEGER NOT NULL REFERENCES people(person_id),
    skill     TEXT NOT NULL,
    PRIMARY KEY (person_id, skill)
);

CREATE TABLE IF NOT EXISTS person_sources (
    id            INTEGER PRIMARY KEY,
    person_id     INTEGER NOT NULL REFERENCES people(person_id),
    source        TEXT NOT NULL,       -- naukri | gig | cbnexus
    source_row    INTEGER NOT NULL,    -- 1-based data row in original file
    match_reason  TEXT NOT NULL,
    raw_json      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS data_quality_issues (
    id          INTEGER PRIMARY KEY,
    source      TEXT NOT NULL,
    source_row  INTEGER,
    severity    TEXT NOT NULL,         -- error | warning | info
    issue_type  TEXT NOT NULL,
    detail      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_people_email ON people(canonical_email);
CREATE INDEX IF NOT EXISTS idx_people_phone ON people(canonical_phone);
CREATE INDEX IF NOT EXISTS idx_people_name ON people(canonical_name);
CREATE INDEX IF NOT EXISTS idx_issues_type ON data_quality_issues(issue_type);
