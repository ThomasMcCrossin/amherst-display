CREATE TABLE players (
    id TEXT PRIMARY KEY NOT NULL,
    source TEXT NOT NULL,
    external_id TEXT NOT NULL,
    name TEXT NOT NULL CHECK (length(trim(name)) > 0),
    capture INTEGER NOT NULL REFERENCES captures(id),
    UNIQUE (source, external_id)
);

CREATE TABLE player_game_stats (
    fixture TEXT NOT NULL,
    anchor_capture INTEGER NOT NULL,
    anchor_ref TEXT NOT NULL,
    player TEXT NOT NULL REFERENCES players(id),
    provider_ref TEXT,
    team TEXT NOT NULL REFERENCES teams(id),
    capture INTEGER NOT NULL REFERENCES captures(id),
    goals INTEGER NOT NULL CHECK (typeof(goals) = 'integer' AND goals >= 0),
    assists INTEGER NOT NULL CHECK (typeof(assists) = 'integer' AND assists >= 0),
    points INTEGER NOT NULL CHECK (typeof(points) = 'integer' AND points = goals + assists),
    pim INTEGER NOT NULL CHECK (typeof(pim) = 'integer' AND pim >= 0),
    saves INTEGER CHECK (typeof(saves) IN ('null', 'integer') AND saves >= 0),
    goals_against INTEGER CHECK (typeof(goals_against) IN ('null', 'integer') AND goals_against >= 0),
    decision TEXT CHECK (decision IN ('W', 'L', 'T', 'OTL', 'SOL')),
    PRIMARY KEY (fixture, player),
    FOREIGN KEY (anchor_capture, anchor_ref) REFERENCES game_observations(capture, external_id)
);

CREATE INDEX player_games_by_player ON player_game_stats (player);

CREATE TABLE scoresight_events (
    anchor_capture INTEGER NOT NULL,
    anchor_ref TEXT NOT NULL,
    capture INTEGER NOT NULL REFERENCES captures(id),
    source TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('clock', 'goal', 'penalty')),
    event_id TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    period INTEGER CHECK (typeof(period) IN ('null', 'integer') AND period > 0),
    clock_seconds INTEGER CHECK (typeof(clock_seconds) IN ('null', 'integer') AND clock_seconds >= 0),
    clock_basis TEXT CHECK (clock_basis IN ('remaining', 'elapsed')),
    status TEXT,
    team TEXT REFERENCES teams(id),
    home_score INTEGER CHECK (typeof(home_score) IN ('null', 'integer') AND home_score >= 0),
    away_score INTEGER CHECK (typeof(away_score) IN ('null', 'integer') AND away_score >= 0),
    score_home_team TEXT REFERENCES teams(id),
    CHECK ((clock_seconds IS NULL AND clock_basis IS NULL) OR
        (period IS NOT NULL AND clock_seconds IS NOT NULL AND clock_basis IS NOT NULL)),
    CHECK ((kind = 'clock' AND status IS NOT NULL AND status IN ('live', 'final') AND team IS NULL)
        OR (kind <> 'clock' AND status IS NULL)),
    CHECK ((home_score IS NULL) = (away_score IS NULL)),
    CHECK ((home_score IS NULL) = (score_home_team IS NULL)),
    PRIMARY KEY (anchor_capture, anchor_ref, source, kind, event_id),
    FOREIGN KEY (anchor_capture, anchor_ref) REFERENCES game_observations(capture, external_id)
);
