PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS organizations (
    slug TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    region TEXT,
    logo_url TEXT,
    logo_path TEXT
);

CREATE TABLE IF NOT EXISTS organization_aliases (
    organization TEXT NOT NULL REFERENCES organizations(slug),
    alias TEXT NOT NULL,
    PRIMARY KEY (organization, alias)
);

CREATE TABLE IF NOT EXISTS teams (
    id TEXT PRIMARY KEY,
    season TEXT NOT NULL,
    division TEXT NOT NULL,
    organization TEXT NOT NULL REFERENCES organizations(slug),
    name TEXT NOT NULL,
    logo_url TEXT,
    logo_path TEXT
);

CREATE INDEX IF NOT EXISTS teams_season_org ON teams (season, organization);

CREATE TABLE IF NOT EXISTS team_aliases (
    team TEXT NOT NULL REFERENCES teams(id),
    alias TEXT NOT NULL,
    PRIMARY KEY (team, alias)
);

CREATE TABLE IF NOT EXISTS external_teams (
    source TEXT NOT NULL,
    season TEXT NOT NULL,
    external_id TEXT NOT NULL,
    team TEXT NOT NULL REFERENCES teams(id),
    PRIMARY KEY (source, season, external_id)
);

CREATE TABLE IF NOT EXISTS captures (
    id INTEGER PRIMARY KEY,
    source TEXT NOT NULL,
    season TEXT NOT NULL,
    format TEXT NOT NULL,
    captured_at TEXT NOT NULL,
    source_url TEXT,
    digest TEXT NOT NULL,
    payload BLOB NOT NULL,
    report TEXT NOT NULL,
    UNIQUE (source, season, format, captured_at, digest)
);

CREATE TABLE IF NOT EXISTS games (
    id TEXT PRIMARY KEY,
    season TEXT NOT NULL,
    start TEXT NOT NULL,
    team_one TEXT NOT NULL REFERENCES teams(id),
    team_two TEXT NOT NULL REFERENCES teams(id),
    CHECK (team_one < team_two)
);

CREATE INDEX IF NOT EXISTS games_season ON games (season, start);

CREATE TABLE IF NOT EXISTS game_observations (
    capture INTEGER NOT NULL REFERENCES captures(id),
    external_id TEXT NOT NULL,
    game TEXT NOT NULL REFERENCES games(id),
    tournament TEXT,
    venue TEXT,
    home TEXT NOT NULL REFERENCES teams(id),
    away TEXT NOT NULL REFERENCES teams(id),
    status TEXT NOT NULL CHECK (status IN ('scheduled', 'live', 'final')),
    home_score INTEGER,
    away_score INTEGER,
    decision TEXT CHECK (decision IN ('REG', 'OT', 'SO')),
    CHECK (
        (status = 'final' AND home_score IS NOT NULL AND away_score IS NOT NULL
            AND home_score >= 0 AND away_score >= 0)
        OR (status <> 'final' AND home_score IS NULL AND away_score IS NULL AND decision IS NULL)
    ),
    CHECK (decision NOT IN ('OT', 'SO') OR home_score <> away_score),
    PRIMARY KEY (capture, external_id)
);

CREATE INDEX IF NOT EXISTS observations_game ON game_observations (game);

CREATE TABLE IF NOT EXISTS game_links (
    season TEXT NOT NULL,
    id TEXT NOT NULL,
    team_one TEXT NOT NULL REFERENCES teams(id),
    team_two TEXT NOT NULL REFERENCES teams(id),
    PRIMARY KEY (season, id),
    CHECK (team_one < team_two)
);

CREATE TABLE IF NOT EXISTS source_game_links (
    season TEXT NOT NULL,
    source TEXT NOT NULL,
    external_id TEXT NOT NULL,
    link TEXT NOT NULL,
    PRIMARY KEY (season, source, external_id),
    UNIQUE (season, link, source),
    FOREIGN KEY (season, link) REFERENCES game_links(season, id)
);

CREATE INDEX IF NOT EXISTS observations_source_ref ON game_observations (external_id, capture);

CREATE TABLE IF NOT EXISTS feed_sync (
    source TEXT NOT NULL,
    season TEXT NOT NULL,
    format TEXT NOT NULL,
    url TEXT NOT NULL,
    capture INTEGER NOT NULL REFERENCES captures(id),
    etag TEXT,
    last_modified TEXT,
    PRIMARY KEY (source, season, format, url)
);
