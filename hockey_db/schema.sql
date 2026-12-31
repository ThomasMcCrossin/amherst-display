-- The Cumberland hockey database (amherst-display#97). Read docs/hockey-db.md first.
--
-- The file is a projection: delete it and rebuild it from the saved source files.
-- What a person decides (same player, same game, which stream) is itself a source file, decisions.jsonl,
-- read on every rebuild. Anything that shows a name reads the shown_* views, which leave out hidden teams.
-- All instants are Unix seconds UTC. All game clocks are stored twice: as the source gave them
-- (clock_s + clock_dir) and as elapsed_s, seconds since the period began, NULL if the length is unknown.
PRAGMA foreign_keys = ON;
PRAGMA user_version = 1;

CREATE TABLE source_files (
    id INTEGER PRIMARY KEY, source TEXT NOT NULL, kind TEXT NOT NULL,
    path TEXT NOT NULL UNIQUE,                 -- inside the private sources folder, so a restored copy builds the same file
    sha256 TEXT NOT NULL, captured_at INTEGER
) STRICT;

-- Teams, clubs and brands: the tables minor_hockey_kb already has, plus hide_names.
CREATE TABLE organizations (slug TEXT PRIMARY KEY, name TEXT NOT NULL) STRICT;
CREATE TABLE teams (
    id TEXT PRIMARY KEY, season TEXT NOT NULL, division TEXT NOT NULL,
    organization TEXT NOT NULL REFERENCES organizations, name TEXT NOT NULL,
    hide_names INTEGER NOT NULL DEFAULT 0
) STRICT;
CREATE TABLE external_teams (
    source TEXT NOT NULL, season TEXT NOT NULL, external_id TEXT NOT NULL, team TEXT NOT NULL REFERENCES teams,
    PRIMARY KEY (source, season, external_id)
) STRICT;
CREATE TABLE brands (team TEXT PRIMARY KEY REFERENCES teams, short_name TEXT, "primary" TEXT, secondary TEXT, logo_path TEXT) STRICT;

-- One person can have an id in several sources. Joining two ids is a recorded decision, never a name match.
CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT NOT NULL) STRICT;
CREATE TABLE person_ids (
    source TEXT NOT NULL, external_id TEXT NOT NULL, person INTEGER NOT NULL REFERENCES people,
    confirmed_by TEXT, PRIMARY KEY (source, external_id)
) STRICT;
CREATE TABLE rosters (
    team TEXT NOT NULL REFERENCES teams, person INTEGER NOT NULL REFERENCES people, number INTEGER,
    position TEXT, as_of INTEGER NOT NULL, PRIMARY KEY (team, person, as_of)
) STRICT;

-- A game keeps its id for life: '<source>:<source id>'. Moving it changes starts_at, nothing else.
-- The same game listed by a second source is a row in game_refs, added on purpose.
CREATE TABLE games (
    id TEXT PRIMARY KEY, season TEXT NOT NULL, league TEXT NOT NULL, class TEXT NOT NULL
        CHECK (class IN ('regular', 'playoff', 'tournament', 'exhibition', 'unknown')),
    stage TEXT,                                -- 'Round Robin', 'Semi Finals': a table counts only some stages
    starts_at INTEGER, venue TEXT, home TEXT NOT NULL REFERENCES teams, away TEXT NOT NULL REFERENCES teams,
    status TEXT NOT NULL CHECK (status IN ('scheduled', 'live', 'final', 'postponed', 'cancelled')),
    home_score INTEGER, away_score INTEGER, decision TEXT CHECK (decision IN ('REG', 'OT', 'SO', 'FORFEIT')),
    period_s INTEGER, period_s_from TEXT, ot_s INTEGER,   -- overtime has its own length; NULL if unknown
    attendance INTEGER,
    detail TEXT NOT NULL DEFAULT 'none' CHECK (detail IN ('none', 'board', 'official')),
    CHECK (home <> away), CHECK ((home_score IS NULL) = (away_score IS NULL)), CHECK (status <> 'final' OR home_score IS NOT NULL OR COALESCE(decision, '') = 'FORFEIT')
) STRICT;
CREATE INDEX games_when ON games (starts_at);
CREATE TABLE game_refs (source TEXT NOT NULL, external_id TEXT NOT NULL, game TEXT NOT NULL REFERENCES games, PRIMARY KEY (source, external_id)) STRICT;
CREATE TABLE periods (   -- the official line score
    game TEXT NOT NULL REFERENCES games, period INTEGER NOT NULL, home_goals INTEGER, away_goals INTEGER,
    home_shots INTEGER, away_shots INTEGER, PRIMARY KEY (game, period)
) STRICT;
CREATE TABLE appearances (
    game TEXT NOT NULL REFERENCES games, person INTEGER NOT NULL REFERENCES people, team TEXT REFERENCES teams,
    number INTEGER, position TEXT, goals INTEGER NOT NULL, assists INTEGER NOT NULL, pim INTEGER NOT NULL,
    goals_against INTEGER, saves INTEGER, seconds INTEGER, PRIMARY KEY (game, person)
) STRICT;
CREATE INDEX appearances_person ON appearances (person);

CREATE TABLE events (
    id TEXT PRIMARY KEY,                       -- '<game>:goal:<source id>'
    game TEXT NOT NULL REFERENCES games, kind TEXT NOT NULL CHECK (kind IN ('goal', 'penalty')),
    team TEXT REFERENCES teams, period INTEGER NOT NULL, clock_s INTEGER,
    clock_dir TEXT CHECK (clock_dir IN ('down', 'up')), elapsed_s INTEGER,
    source TEXT NOT NULL, entered_at INTEGER,  -- when the scorer typed it in, if the source says
    strength TEXT CHECK (strength IN ('EV', 'PP', 'SH')), empty_net INTEGER, minutes INTEGER, infraction TEXT
) STRICT;
CREATE INDEX events_game ON events (game, period, elapsed_s);
CREATE TABLE event_people (
    event TEXT NOT NULL REFERENCES events ON DELETE CASCADE, role TEXT NOT NULL CHECK (role IN ('scorer', 'assist1', 'assist2', 'goalie', 'penalized', 'served_by')),
    person INTEGER NOT NULL REFERENCES people, team TEXT REFERENCES teams,   -- the player's own team: a goalie's is not the scorer's
    PRIMARY KEY (event, role)
) STRICT;
CREATE INDEX event_people_person ON event_people (person, role);

-- What the rink board showed. clock_runs maps the game clock to real time: each row is one stretch
-- in which the clock ran, or stood still. A run of readings every 10 s becomes one row.
CREATE TABLE clock_runs (
    game TEXT NOT NULL REFERENCES games, seq INTEGER NOT NULL, period INTEGER NOT NULL, running INTEGER NOT NULL,
    at_start INTEGER NOT NULL, at_end INTEGER NOT NULL, clock_start INTEGER NOT NULL, clock_end INTEGER NOT NULL,
    PRIMARY KEY (game, seq)
) STRICT;
CREATE TABLE sightings (                       -- a score change seen on the board
    game TEXT NOT NULL REFERENCES games, side TEXT NOT NULL CHECK (side IN ('home', 'away')),
    nth INTEGER NOT NULL, at INTEGER NOT NULL, period INTEGER NOT NULL, clock_s INTEGER, elapsed_s INTEGER,
    event TEXT REFERENCES events ON DELETE SET NULL,             -- NULL: no published goal fits it
    PRIMARY KEY (game, side, nth)
) STRICT;

CREATE TABLE standings (
    source TEXT NOT NULL, league TEXT NOT NULL, team TEXT NOT NULL REFERENCES teams, as_of INTEGER NOT NULL, gp INTEGER NOT NULL,
    w INTEGER NOT NULL, l INTEGER NOT NULL, t INTEGER NOT NULL, otl INTEGER NOT NULL, pts INTEGER NOT NULL,
    gf INTEGER NOT NULL, ga INTEGER NOT NULL, division TEXT, division_rank INTEGER,   -- where the source splits a league
    PRIMARY KEY (source, league, team, as_of)
) STRICT;

-- Video. Never the video itself: where it is, how long, and its checksum.
CREATE TABLE stream_leads (                    -- who has a stream, including 'looked, found none'
    id INTEGER PRIMARY KEY, organization TEXT REFERENCES organizations, venue TEXT,
    game TEXT REFERENCES games, url TEXT,
    platform TEXT CHECK (platform IN ('youtube', 'facebook', 'livebarn', 'hudl', 'club_site', 'other')),
    kind TEXT CHECK (kind IN ('live', 'recorded', 'channel')),
    access TEXT CHECK (access IN ('public', 'login', 'paywall')),
    confidence TEXT CHECK (confidence IN ('confirmed', 'likely', 'possible')),
    status TEXT NOT NULL CHECK (status IN ('found', 'none_found', 'refused', 'unknown')), checked_at INTEGER NOT NULL, note TEXT,
    CHECK (organization IS NOT NULL OR venue IS NOT NULL OR game IS NOT NULL),
    CHECK (status <> 'found' OR url IS NOT NULL)
) STRICT;
CREATE TABLE media (                           -- one recording; it can hold several games, or part of one
    id TEXT PRIMARY KEY,                       -- its sha256, or 'lost:<game>' when the file went before it was hashed
    origin TEXT NOT NULL, lead INTEGER REFERENCES stream_leads, path TEXT, url TEXT,
    bytes INTEGER, duration_s REAL, starts_at INTEGER, added_at INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('kept', 'deleted')), CHECK (path IS NOT NULL OR url IS NOT NULL)
) STRICT;
CREATE TABLE media_anchors (                   -- 'at this offset, this game's clock read this'
    media TEXT NOT NULL REFERENCES media, offset_s REAL NOT NULL, game TEXT NOT NULL REFERENCES games,
    period INTEGER NOT NULL, elapsed_s INTEGER NOT NULL, method TEXT NOT NULL, PRIMARY KEY (media, offset_s)
) STRICT;
CREATE TABLE clips (
    id TEXT PRIMARY KEY,                       -- '<game>:<period>:<elapsed>:<media>'
    -- A clip knows its own game and clock. If the goal it showed is corrected or deleted, it is matched
    -- again, or stays here with no event. It never blocks an import and never disappears.
    game TEXT NOT NULL REFERENCES games, period INTEGER NOT NULL, elapsed_s INTEGER,
    event TEXT REFERENCES events ON DELETE SET NULL, media TEXT REFERENCES media,
    state TEXT NOT NULL CHECK (state IN ('ready', 'located', 'missing')), reason TEXT,
    start_s REAL, end_s REAL, moment_s REAL,   -- offsets in media
    path TEXT, sha256 TEXT, bytes INTEGER,     -- the cut file, if one was cut
    CHECK (state <> 'missing' OR reason IS NOT NULL),
    CHECK (state = 'missing' OR (media IS NOT NULL AND moment_s IS NOT NULL AND start_s <= moment_s AND moment_s <= end_s)),
    CHECK (state <> 'ready' OR (path IS NOT NULL AND sha256 IS NOT NULL))
) STRICT;
CREATE INDEX clips_event ON clips (event);

CREATE VIEW shown_event_people AS
SELECT ep.event, ep.role, ep.person, CASE WHEN t.hide_names = 0 THEN p.name END AS name
FROM event_people ep JOIN people p ON p.id = ep.person LEFT JOIN teams t ON t.id = ep.team;
CREATE VIEW shown_appearances AS
SELECT a.*, CASE WHEN t.hide_names = 0 THEN p.name END AS name
FROM appearances a JOIN people p ON p.id = a.person LEFT JOIN teams t ON t.id = a.team;
CREATE VIEW shown_rosters AS
SELECT r.*, CASE WHEN t.hide_names = 0 THEN p.name END AS name
FROM rosters r JOIN people p ON p.id = r.person JOIN teams t ON t.id = r.team;

-- Every game minute, with the score at its end. Works for board-only and official games alike.
CREATE VIEW game_minutes AS
WITH RECURSIVE m(game, period, minute, period_s) AS (
    SELECT g.id, p.period, 1, CASE WHEN p.period > 3 THEN COALESCE(g.ot_s, 300) ELSE g.period_s END
    FROM games g JOIN periods p ON p.game = g.id WHERE g.period_s IS NOT NULL
    UNION ALL SELECT game, period, minute + 1, period_s FROM m WHERE minute * 60 < period_s
)
SELECT m.game, m.period, m.minute,
    (SELECT COUNT(*) FROM events e WHERE e.game = m.game AND e.kind = 'goal' AND e.team = g.home AND (e.period < m.period OR (e.period = m.period AND e.elapsed_s < m.minute * 60 + (m.minute * 60 >= m.period_s)))) AS home_score,
    (SELECT COUNT(*) FROM events e WHERE e.game = m.game AND e.kind = 'goal' AND e.team = g.away AND (e.period < m.period OR (e.period = m.period AND e.elapsed_s < m.minute * 60 + (m.minute * 60 >= m.period_s)))) AS away_score,
    (SELECT COUNT(*) FROM events e WHERE e.game = m.game AND e.kind = 'penalty' AND e.team = g.home AND e.period = m.period AND e.elapsed_s < m.minute * 60 AND e.elapsed_s + 60 * e.minutes > (m.minute - 1) * 60) AS home_penalties_on,
    (SELECT COUNT(*) FROM events e WHERE e.game = m.game AND e.kind = 'penalty' AND e.team = g.away AND e.period = m.period AND e.elapsed_s < m.minute * 60 AND e.elapsed_s + 60 * e.minutes > (m.minute - 1) * 60) AS away_penalties_on
FROM m JOIN games g ON g.id = m.game;
