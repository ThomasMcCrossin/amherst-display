CREATE TABLE IF NOT EXISTS brands (
    subject_kind TEXT NOT NULL CHECK (subject_kind IN ('organization', 'team')),
    subject TEXT NOT NULL,
    logo_path TEXT,
    logo_source_url TEXT,
    "primary" TEXT CHECK ("primary" GLOB '#[0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F]'),
    "secondary" TEXT CHECK ("secondary" GLOB '#[0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F]'),
    accent TEXT CHECK (accent GLOB '#[0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F][0-9A-F]'),
    wordmark TEXT,
    short_name TEXT,
    home_rink TEXT,
    colours_from TEXT CHECK (colours_from IN ('logo', 'manual')),
    logo_clusters TEXT CHECK (logo_clusters IS NULL OR json_valid(logo_clusters)),
    provenance TEXT CHECK (provenance IS NULL OR json_valid(provenance)),
    PRIMARY KEY (subject_kind, subject)
);
