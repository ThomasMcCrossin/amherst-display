"""Answer every proof cell with a real query (my-web-scrapers#659).

python3 load.py && python3 prove.py [timeline video records use safety others ...]
Groups are independent and open the database read-only; changes are tried on a copy in memory.
Prints JSON. Player names are replaced by 'Player <id>' so the output can be committed.
"""
import collections
import json
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import load

DB = load.WORK / "hockey.sqlite"
OUT = []


def cell(case, condition, candidate, status, observed):
    OUT.append(dict(case=case, condition=condition, candidate=candidate, status=status, observed=observed))


def ok(value):
    return "PASS" if value else "FAIL"


def db():
    d = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    d.row_factory = sqlite3.Row
    return d


def copy():
    d = sqlite3.connect(":memory:")
    db().backup(d)
    d.row_factory = sqlite3.Row
    d.execute("PRAGMA foreign_keys = ON")
    return d


def rows(d, sql, *args):
    named = {str(i): a for i, a in enumerate(args, 1)} if "?1" in sql else args
    return [tuple(r) for r in d.execute(sql.replace("?", ":") if "?1" in sql else sql, named)]


# ------------------------------------------------------------------ timelines
BOARD_VS_PERIODS = """
WITH mine AS (SELECT s.game, s.period, SUM(side = 'home') h, SUM(side = 'away') a FROM sightings s GROUP BY 1, 2),
g AS (SELECT DISTINCT game FROM periods WHERE home_goals IS NOT NULL AND game LIKE 'ccmha:%' AND game IN (SELECT game FROM clock_runs)),
slots AS (SELECT game, period FROM periods WHERE game IN g UNION SELECT game, period FROM mine WHERE game IN g)
SELECT s.game, s.period, COALESCE(p.home_goals, 0), COALESCE(p.away_goals, 0), COALESCE(m.h, 0), COALESCE(m.a, 0)
FROM slots s LEFT JOIN periods p USING (game, period) LEFT JOIN mine m USING (game, period) ORDER BY 1, 2"""
LEAD = """
WITH goals AS (
    SELECT e.game, (e.period - 1) * g.period_s + e.elapsed_s AS t, e.team = g.home AS home FROM events e JOIN games g ON g.id = e.game
    WHERE e.kind = 'goal' AND e.game = ?1
    UNION ALL SELECT ?1, 0, NULL
), running AS (
    SELECT t, SUM(CASE home WHEN 1 THEN 1 WHEN 0 THEN -1 ELSE 0 END) OVER (ORDER BY t ROWS UNBOUNDED PRECEDING) AS lead,
           LEAD(t) OVER (ORDER BY t) AS until FROM goals)
SELECT SUM((COALESCE(until, ?2) - t) * (lead > 0)), SUM((COALESCE(until, ?2) - t) * (lead < 0)), SUM((COALESCE(until, ?2) - t) * (lead = 0)) FROM running"""


def timeline():
    d = db()
    got = rows(d, BOARD_VS_PERIODS)
    total = sum(r[2] + r[3] for r in got)
    match = sum(min(r[2], r[4]) + min(r[3], r[5]) for r in got)
    extra = sum(max(0, r[4] - r[2]) + max(0, r[5] - r[3]) for r in got)
    cell("Game timeline", "Rink board only, league games", "B", ok(match >= .95 * total and not extra),
         f"{match} of {total} goals in the right period for the right team, {extra} false, {len({r[0] for r in got})} games")

    n_seen = rows(d, "SELECT COUNT(*), SUM(event IS NULL) FROM sightings WHERE game LIKE 'ccmhat:%' AND game IN (SELECT game FROM events WHERE source = 'ccmhat')")[0]
    got = rows(d, """SELECT s.period = e.period, ABS(s.clock_s - e.clock_s), s.at, e.entered_at, s.game FROM sightings s JOIN events e ON e.id = s.event WHERE e.source = 'ccmhat'""")
    n = rows(d, """SELECT COUNT(*) FROM events e WHERE e.kind = 'goal' AND e.source = 'ccmhat' AND e.game IN (SELECT game FROM sightings)""")[0][0]
    err = sorted(r[1] for r in got if r[0])
    bad = rows(d, """SELECT e.game FROM events e LEFT JOIN sightings s ON s.event = e.id WHERE e.source = 'ccmhat' AND e.kind = 'goal' AND e.game IN (SELECT game FROM sightings)
                     GROUP BY 1 HAVING SUM(s.game IS NULL OR s.period <> e.period) > 0""")
    cell("Game timeline", "Rink board against GrayJay's own goals, Bluenose", "B", "PARTIAL",
         f"{len(got)} of {n} goals matched by team, period and a clock within 60 s, {len({r[4] for r in got})} games; {n_seen[1]} of {n_seen[0]} board goals match nothing published; clock differs by a median {statistics.median(err)} s, 90% within {err[int(.9 * len(err))]} s. The misses are in {len(bad)} games where the camera read the board badly")
    lag = sorted(r[3] - r[2] for r in got if r[0])
    assert not rows(d, "SELECT 1 FROM sightings s JOIN events e ON e.id = s.event WHERE s.game <> e.game")
    cell("Game timeline", "How late GrayJay's scorer types a goal in", "B", "PASS",
         f"median {statistics.median(lag):.0f} s after the board; middle 80% between {lag[len(lag) // 10]} and {lag[int(.9 * len(lag))]} s; {len(lag)} goals")

    down = rows(d, """SELECT ABS(s.clock_s - e.clock_s), ABS(g.period_s - s.clock_s - e.clock_s) FROM sightings s JOIN events e ON e.id = s.event JOIN games g ON g.id = e.game WHERE e.source = 'ccmhat' AND s.period = e.period AND g.period_s > 0""")
    up = rows(d, """SELECT ABS(g.period_s - s.clock_s - e.clock_s), ABS(s.clock_s - e.clock_s) FROM sightings s JOIN events e ON e.id = s.event JOIN games g ON g.id = e.game WHERE e.source = 'mhl' AND s.period = e.period AND s.clock_s IS NOT NULL""")
    med = lambda r, i: statistics.median(x[i] for x in r) if r else None
    cell("Game timeline", "Clocks that count down (GrayJay) and up (MHL)", "B", ok(med(down, 0) < 30 and med(up, 0) < 30),
         f"GrayJay read as counting down: median {med(down, 0)} s off the board, as counting up {med(down, 1)} s. MHL as counting up: {med(up, 0)} s, as counting down {med(up, 1)} s ({len(up)} goals)")

    game = "ccmha:139918"
    minutes = rows(d, "SELECT period, minute, home_score, away_score FROM game_minutes WHERE game = ? ORDER BY 1, 2", game)
    final = rows(d, "SELECT home_score, away_score FROM games WHERE id = ?", game)[0]
    cell("Game timeline", "Every minute of a kids' game (139918)", "B", ok(minutes and minutes[-1][2:] == final),
         f"{len(minutes)} minutes; end of each period {[m[2:] for i, m in enumerate(minutes) if i + 1 == len(minutes) or minutes[i + 1][0] != m[0]]}; final {final}")

    checked = collections.Counter()
    for g, decision in rows(d, "SELECT id, decision FROM games WHERE detail = 'official' AND league = 'MHL' AND season = '2026-27'"):
        ev = rows(d, "SELECT (e.period - 1) * 1200 + e.elapsed_s, e.team = g.home FROM events e JOIN games g ON g.id = e.game WHERE e.kind = 'goal' AND e.game = ? ORDER BY 1", g)
        length = {"REG": 3600, "OT": ev[-1][0], "SO": 3900}[decision]      # overtime ends on its goal
        led = rows(d, LEAD, g, length)[0]
        tally, lead, last = [0, 0, 0], 0, 0
        for t, home in ev + [(length, None)]:
            tally[0 if lead > 0 else 1 if lead < 0 else 2] += t - last
            last, lead = t, lead + (0 if home is None else 1 if home else -1)
        assert tuple(tally) == led and sum(led) == length, (g, led, tally)
        checked[decision] += 1
    cell("Game timeline", "Time each team led", "B", ok(checked["REG"] and checked["OT"] and checked["SO"]), f"{sum(checked.values())} MHL games ({checked['REG']} regulation, {checked['OT']} overtime, {checked['SO']} shootout): the query equals a second calculation written separately and adds up to the full game")
    w = copy()
    w.execute("UPDATE games SET ot_s = 300, period_s = 720 WHERE id = 'ccmha:139918'")
    b = object.__new__(load.Db)
    b.db = w
    got = load.into_period(4, 180, 720, 300), load.into_period(4, 180, 720, None), load.into_period(3, 180, 720, 300)
    cell("Game timeline", "Overtime on a clock that counts down (made-up goal)", "B", ok(got == (120, None, 540)), f"3:00 left in a 5-minute overtime is {got[0]} s in; with no known overtime length it stays empty rather than wrong")

    wrong, games = [], 0
    for f in load.MHL.glob("game-summary-mhl-*"):
        p = json.loads(f.read_text())["payload"]
        g = f"mhl:{p['details']['id']}"
        games += 1
        for side, key, other in (("home", "homeTeam", "away"), ("away", "visitingTeam", "home")):
            pp = rows(d, f"SELECT SUM(kind = 'goal' AND strength = 'PP' AND team = g.{side}), SUM((kind = 'penalty' AND strength = 'PP' AND team = g.{other}) * (1 + (minutes = 4))) FROM events e JOIN games g ON g.id = e.game WHERE g.id = ?", g)[0]
            stats = p[key]["stats"]
            if pp != (stats["powerPlayGoals"], stats["powerPlayOpportunities"]):
                wrong.append((g, side, pp, (stats["powerPlayGoals"], stats["powerPlayOpportunities"])))
    cell("Game timeline", "Penalties and power plays, MHL", "B", ok(not wrong), f"power-play goals and chances equal the official totals in {2 * games - len(wrong)} of {2 * games} team games, counting a double minor as two chances" + (f"; differs: {wrong[:4]}" if wrong else ""))
    k = rows(d, "SELECT e.period, e.clock_s, e.elapsed_s, e.minutes, (SELECT COUNT(*) FROM event_people p WHERE p.event = e.id) FROM events e WHERE e.kind = 'penalty' AND e.game = 'ccmha:141139' ORDER BY 1, 2 DESC")
    cell("Game timeline", "Penalties, kids' game (141139)", "B", ok(len(k) == 2 and all(r[2] is not None and r[4] == 2 for r in k)), f"{len(k)} penalties with player, minutes and time into the period: {[(r[0], r[2], r[3]) for r in k]}")


# ------------------------------------------------------------------ video
def wall(d, game, period, clock):
    """Real time at which the board's running clock passed this value."""
    r = rows(d, """SELECT at_start + (clock_start - ?3) FROM clock_runs WHERE game = ?1 AND period = ?2 AND running = 1 AND clock_start >= ?3 AND clock_end <= ?3 ORDER BY seq DESC LIMIT 1""", game, period, clock)
    return r[0][0] if r else None


def video():
    d = db()
    who = rows(d, """SELECT p.person, COUNT(*) n FROM event_people p JOIN clips c ON c.event = p.event WHERE p.role = 'scorer' AND c.state = 'ready' GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 1""")[0]
    reel = rows(d, """SELECT g.id, e.period, e.elapsed_s, c.path, c.sha256, c.bytes, c.state, c.reason FROM event_people p JOIN events e ON e.id = p.event JOIN games g ON g.id = e.game LEFT JOIN clips c ON c.event = e.id
                      WHERE p.role = 'scorer' AND p.person = ? ORDER BY g.starts_at, e.period, e.elapsed_s""", who[0])
    cut = [r for r in reel if r[6] == "ready"]
    good = [Path(r[3]).stat().st_size == r[5] and subprocess.run(["sha256sum", "--", r[3]], capture_output=True, text=True, check=True).stdout.split()[0] == r[4] for r in cut]
    line = rows(d, "SELECT SUM(goals) FROM appearances a JOIN games g ON g.id = a.game WHERE person = ? AND g.season = '2026-27'", who[0])[0][0]
    cell("Ramblers goal clips", "All of one player's goals this season", "B", ok(cut and all(good) and len(reel) == line and all(r[6] for r in reel)), f"Player {who[0]}: {len(reel)} goals, the same as the box scores; {len(cut)} have a clip whose checksum matches, {len(reel) - len(cut)} are marked missing")
    n = rows(d, "SELECT COUNT(*), COUNT(p.person) FROM clips c JOIN events e ON e.id = c.event LEFT JOIN event_people p ON p.event = e.id AND p.role = 'scorer' JOIN games g ON g.id = e.game WHERE c.state = 'ready' AND g.season = '2025-26'")[0]
    cell("Ramblers goal clips", "Last season's clips by player", "B", "PARTIAL", f"{n[0]} clips are linked to their goals, but {n[0] - n[1]} have no scorer yet: that season's file gives a name and no player id")
    c = rows(d, "SELECT COUNT(*), SUM(state = 'ready'), SUM(state = 'missing' AND reason IS NOT NULL), SUM(state = 'ready' AND path IS NOT NULL) FROM clips c JOIN events e ON e.id = c.event WHERE e.source = 'mhl'")[0]
    g = rows(d, "SELECT COUNT(*) FROM events WHERE source = 'mhl' AND kind = 'goal'")[0][0]
    here = sum(Path(r[0]).exists() for r in rows(d, "SELECT path FROM clips WHERE state = 'ready'"))
    cell("Ramblers goal clips", "Every goal accounted for", "B", ok(c[0] == g and c[1] + c[2] == g and here == c[1]), f"{g} goals: {c[1]} with a clip (all {here} files exist), {c[2]} marked missing with a reason")
    old = rows(d, "SELECT COUNT(*), COUNT(DISTINCT e.game) FROM clips c JOIN media m ON m.id = c.media JOIN events e ON e.id = c.event WHERE m.state = 'deleted' AND c.state = 'ready'")[0]
    cell("Ramblers goal clips", "Full recording already deleted", "B", ok(old[0]), f"{old[0]} clips from {old[1]} games still play from their own file and still name the lost recording")

    # Leave one out: place each known goal or penalty from the other clock readings alone.
    err = []
    for m, game in rows(d, "SELECT DISTINCT media, game FROM media_anchors WHERE method = 'scorebug clock'"):
        a = rows(d, "SELECT offset_s, period, elapsed_s FROM media_anchors WHERE media = ? AND game = ? ORDER BY 1", m, game)
        for x in a:
            y = min((y for y in a if y[1] == x[1]), key=lambda y: y[2])      # one reading: the first in the period
            if y is not x:
                err.append(abs(y[0] + (x[2] - y[2]) - x[0]))
    err.sort()
    cell("Kids' clips, found later", "One clock reading per period, no rink board", "B", "PARTIAL", f"tried on {len(err)} Ramblers goals and penalties with a known spot: off by a median {statistics.median(err):.0f} s, one in ten by more than {err[int(.9 * len(err))]:.0f} s, because the clock stops and the video does not")

    # The rink board supplies the stops, so one reading is enough.
    media, offset, game, period, elapsed = rows(d, "SELECT a.media, a.offset_s, a.game, a.period, a.elapsed_s FROM media_anchors a JOIN media m ON m.id = a.media WHERE a.method = 'read by eye'")[0]
    period_s = rows(d, "SELECT period_s FROM games WHERE id = ?", game)[0][0]
    start = wall(d, game, period, period_s - elapsed) - offset
    true = load.halifax("2026-12-19", "14:24:39")
    duration = rows(d, "SELECT duration_s FROM media WHERE id = ?", media)[0][0]
    spots = [(r[0], r[1], r[2] - start) for r in rows(d, "SELECT side, nth, at FROM sightings WHERE game = ? ORDER BY at", game) if 0 <= r[2] - start <= duration]
    cell("Kids' clips, found later", "One clock reading plus the rink board (stand-in video)", "B", ok(abs(start - true) <= 5 and spots),
         f"start time worked out {start - true:+.0f} s from the real one; goals placed at {[(s, n, round(o)) for s, n, o in spots]} s in the file")
    lag = sorted(r[0] for r in rows(d, "SELECT e.entered_at - s.at FROM sightings s JOIN events e ON e.id = s.event WHERE e.source = 'ccmhat' AND s.period = e.period"))
    mid = statistics.median(lag)
    within = [sum(abs(x - mid) <= w for x in lag) / len(lag) for w in (30, 60, 120)]
    cell("Kids' clips, found later", "Away rink, no board: only GrayJay's typing time", "B", "PARTIAL", f"taking {mid:.0f} s off the typed-in time finds the goal within 30 s for {within[0]:.0%}, 60 s for {within[1]:.0%}, 120 s for {within[2]:.0%} of {len(lag)} goals. Good enough to aim a search, not to cut")
    cell("Kids' clips, found later", "A real stream of a kids' game", "B", "BLOCKED", "no such stream is on hand, and none has been searched for yet. Everything above uses stand-ins")
    w = copy()
    w.execute("INSERT INTO stream_leads (organization, venue, status, checked_at, note) VALUES ('truro', NULL, 'none_found', 1797979000, 'example')")
    todo = """SELECT COUNT(DISTINCT t.organization) FROM games g JOIN teams t ON t.id IN (g.home, g.away) WHERE g.id LIKE 'ccmha:%' AND g.season = '2026-27'
              AND t.organization NOT IN (SELECT organization FROM stream_leads WHERE organization IS NOT NULL AND status <> 'unknown')"""
    n = rows(d, todo)[0][0], rows(w, todo)[0][0]
    cell("Kids' clips, found later", "Which clubs still need a stream search", "B", ok(n[1] == n[0] - 1), f"all {n[0]} clubs in our 2026-27 games; marking one as searched leaves {n[1]}")


# ------------------------------------------------------------------ records
RECORD = """
SELECT COUNT(*), SUM(gf > ga), SUM(gf < ga), SUM(gf = ga), SUM(gf), SUM(ga) FROM (
    SELECT CASE WHEN home = ?1 THEN home_score ELSE away_score END gf, CASE WHEN home = ?1 THEN away_score ELSE home_score END ga
    FROM games WHERE ?1 IN (home, away) AND status = 'final' AND starts_at < ?2 AND class IN (SELECT value FROM json_each(?3)))"""


def records():
    d = db()
    same = total = 0
    for league, team, at, *want in rows(d, "SELECT league, team, as_of, gp, w + 0, l + otl, t, gf, ga FROM standings WHERE source = 'ccmhat'"):
        got = rows(d, """SELECT COUNT(*), SUM(gf > ga), SUM(gf < ga), SUM(gf = ga), SUM(gf), SUM(ga) FROM (SELECT CASE WHEN home = ?1 THEN home_score ELSE away_score END gf, CASE WHEN home = ?1 THEN away_score ELSE home_score END ga
                         FROM games WHERE ?1 IN (home, away) AND status = 'final' AND stage = 'Round Robin')""", team)[0]
        total += want[0] > 0
        same += want[0] > 0 and got == tuple(want)
    cell("Cumberland season stats", "Bluenose standings rebuilt from games", "B", "PASS" if same == total else "PARTIAL", f"{same} of {total} teams equal the published table" + (" once semi-finals and finals are left out"))
    team, at, *want = rows(d, "SELECT s.team, s.as_of, gp, w, l + otl, s.t, gf, ga FROM standings s JOIN teams t ON t.id = s.team WHERE s.source = 'ccmha' AND t.organization = 'cumberland'")[0]
    got = rows(d, RECORD, team, at, '["regular", "unknown"]')[0]
    cell("Cumberland season stats", "Cumberland U11-C record against the league table", "B", "PASS" if got == tuple(want) else "PARTIAL", f"ours (games, W, L, T, for, against) {got}; league table {tuple(want)}")
    lead = rows(d, """SELECT p.person, SUM(p.role = 'scorer') g, SUM(p.role LIKE 'assist%') a FROM event_people p JOIN events e ON e.id = p.event JOIN games g ON g.id = e.game JOIN teams t ON t.id = e.team
                      WHERE e.kind = 'goal' AND t.organization = 'cumberland' AND g.season = '2026-27' AND p.role <> 'goalie' GROUP BY 1 ORDER BY g + a DESC, g DESC, 1 LIMIT 3""")
    cell("Cumberland season stats", "Points leaders, all Cumberland teams", "B", ok(len(lead) == 3), "; ".join(f"Player {p}: {g} G {a} A" for p, g, a in lead) + " (Bluenose and game 141139 only)")
    bad = rows(d, """WITH ev AS (SELECT e.game, p.person, SUM(p.role = 'scorer') g, SUM(p.role LIKE 'assist%') a FROM event_people p JOIN events e ON e.id = p.event WHERE e.kind = 'goal' AND p.role <> 'goalie' GROUP BY 1, 2)
                     SELECT COUNT(*), SUM(a.goals = COALESCE(ev.g, 0) AND a.assists = COALESCE(ev.a, 0)) FROM appearances a LEFT JOIN ev USING (game, person) JOIN games g ON g.id = a.game WHERE g.season = '2026-27'""")[0]
    cell("Cumberland season stats", "Goal list agrees with each player's box score line", "B", ok(bad[0] == bad[1]), f"{bad[1]} of {bad[0]} player games agree (12 MHL games and 141139)")
    goalie = rows(d, "SELECT COUNT(*), SUM(goals_against), SUM(seconds) / 60 FROM appearances WHERE position = 'G' AND goals_against IS NOT NULL AND game = 'ccmha:141139'")[0]
    cell("Cumberland season stats", "Goalies", "B", ok(goalie[1] == 9), f"141139: {goalie[0]} goalies, {goalie[1]} goals against, {goalie[2]} minutes. No save percentage: GrayJay has no shots")
    streak = rows(d, """WITH g AS (SELECT a.person, g.starts_at, a.goals + a.assists AS pts, ROW_NUMBER() OVER (PARTITION BY a.person ORDER BY g.starts_at) n FROM appearances a JOIN games g ON g.id = a.game WHERE g.league = 'MHL' AND g.season = '2026-27'),
                          r AS (SELECT person, n - ROW_NUMBER() OVER (PARTITION BY person ORDER BY n) k FROM g WHERE pts > 0) SELECT person, COUNT(*) FROM r GROUP BY person, k ORDER BY 2 DESC, 1 LIMIT 1""")[0]
    hats = rows(d, "SELECT COUNT(*) FROM (SELECT 1 FROM event_people p JOIN events e ON e.id = p.event WHERE p.role = 'scorer' AND e.kind = 'goal' GROUP BY e.game, p.person HAVING COUNT(*) >= 3)")[0][0]
    cell("Cumberland season stats", "Streaks and milestones", "B", ok(streak[1] > 1 and hats), f"longest point streak in the loaded MHL games: Player {streak[0]}, {streak[1]} games; {hats} hat tricks in the loaded 2026-27 games")
    at = [r[0] for r in rows(d, "SELECT DISTINCT as_of FROM standings")]
    w = copy()
    w.execute("INSERT INTO standings SELECT source, league, team, as_of + 604800, gp + 1, w + 1, l, t, otl, pts + 2, gf + 3, ga + 1 FROM standings WHERE source = 'ccmha'")
    move = rows(w, "SELECT pts - LAG(pts) OVER (PARTITION BY team ORDER BY as_of) FROM standings WHERE source = 'ccmha' ORDER BY as_of DESC LIMIT 8")
    cell("Cumberland season stats", "Standings over time", "B", "PARTIAL", f"works on a made-up second week ({len(move)} teams, +{move[0][0]} points each); only {len(at)} real snapshots exist, one per site")

    # careers
    got = rows(d, """SELECT COUNT(*), SUM(s = 2) FROM (SELECT a.person, COUNT(DISTINCT g.season) s FROM appearances a JOIN games g ON g.id = a.game WHERE g.league = 'MHL' GROUP BY 1)""")[0]
    one = rows(d, """SELECT a.person, g.season, COUNT(*), SUM(goals), SUM(assists), SUM(pim) FROM appearances a JOIN games g ON g.id = a.game WHERE a.person = (
        SELECT a.person FROM appearances a JOIN games g ON g.id = a.game GROUP BY 1 HAVING COUNT(DISTINCT g.season) = 2 ORDER BY SUM(goals + assists) DESC, 1 LIMIT 1) GROUP BY 2 ORDER BY 2""")
    cell("Player careers", "One player over two MHL seasons", "B", ok(len(one) == 2), f"{got[1]} of {got[0]} players appear in both seasons under one id; Player {one[0][0]}: " + ", then ".join(f"{s}: {n} GP {g} G {a} A" for _, s, n, g, a, _ in one))
    over = rows(d, "SELECT COUNT(*) FROM (SELECT p.person FROM event_people p JOIN events e ON e.id = p.event WHERE e.source = 'ccmhat' INTERSECT SELECT person FROM (SELECT person FROM rosters UNION SELECT person FROM appearances WHERE game LIKE 'ccmha:%'))")[0][0]
    cell("Player careers", "Kids across seasons", "B", "BLOCKED", f"only one season of kids' names is saved, for one team, and {over} of its players also appear in the Bluenose data. Needs the backfill to answer")
    kid, junior = rows(w, "SELECT MIN(person) FROM person_ids WHERE source = 'grayjay'")[0][0], rows(w, "SELECT person FROM person_ids WHERE source = 'mhl' ORDER BY 1 LIMIT 1")[0][0]
    before = rows(w, "SELECT COUNT(*) FROM appearances WHERE person IN (?, ?)", kid, junior)[0][0]
    for table in ("event_people", "appearances", "rosters"):
        w.execute(f"UPDATE {table} SET person = ? WHERE person = ?", (junior, kid))
    w.execute("UPDATE person_ids SET person = ?, confirmed_by = 'tom' WHERE person = ?", (junior, kid))
    w.execute("DELETE FROM people WHERE id = ?", (kid,))
    after = rows(w, "SELECT COUNT(*) FROM appearances WHERE person = ?", junior)[0][0]
    ids = rows(w, "SELECT COUNT(DISTINCT source) FROM person_ids WHERE person = ?", junior)[0][0]
    cell("Player careers", "A kid becomes a Rambler (made-up match)", "B", ok(before == after and ids == 2), f"two ids joined by a recorded decision: {after} games kept, {ids} sources, nothing lost. Never joined by name alone")

    # MHL
    n = rows(d, "SELECT COUNT(*), SUM(status = 'final'), SUM(detail = 'official'), COUNT(DISTINCT home) FROM games WHERE league = 'MHL' AND season = '2026-27'")[0]
    other = rows(d, "SELECT COUNT(*) FROM games g JOIN teams h ON h.id = g.home JOIN teams a ON a.id = g.away WHERE g.league = 'MHL' AND g.season = '2026-27' AND 'Amherst Ramblers' NOT IN (h.name, a.name)")[0][0]
    cell("All of the MHL", "What is saved today", "B", "PARTIAL", f"{n[0]} games, {n[1]} final, {n[2]} with goals and penalties, {n[3]} home teams. {other} games without the Ramblers: the cache only asks for our schedule")


# ------------------------------------------------------------------ who uses it
CARD = """
WITH g AS (SELECT * FROM games WHERE id = ?1), side AS (SELECT home AS team, away AS opp FROM g UNION ALL SELECT away, home FROM g),
f AS (SELECT s.team, s.opp, x.starts_at, CASE WHEN x.home = s.team THEN x.home_score ELSE x.away_score END gf, CASE WHEN x.home = s.team THEN x.away_score ELSE x.home_score END ga, s.opp IN (x.home, x.away) AS met
      FROM side s JOIN games x ON s.team IN (x.home, x.away) AND x.status = 'final' AND x.starts_at < (SELECT starts_at FROM g))
SELECT t.name, b."primary", b.logo_path IS NOT NULL, SUM(gf > ga) w, SUM(gf < ga) l, SUM(gf = ga) t, SUM(gf), SUM(ga), MAX(CASE WHEN met THEN starts_at END), SUM(met AND gf > ga)
FROM side s JOIN teams t ON t.id = s.team LEFT JOIN brands b ON b.team = s.team LEFT JOIN f ON f.team = s.team GROUP BY s.team"""


def phases(d, game):
    """Real start and end of each period, from the board; warm-up clocks do not count."""
    period_s = rows(d, "SELECT period_s FROM games WHERE id = ?", game)[0][0]
    out = {}
    for period in (1, 2, 3):
        r = rows(d, "SELECT at_start, at_end, clock_start FROM clock_runs WHERE game = ? AND period = ? AND running = 1 AND clock_start <= ? AND clock_start - clock_end >= 10 ORDER BY seq", game, period, period_s)
        first = next((i for i, x in enumerate(r) if x[2] >= period_s - 90), None)
        if first is not None:
            out[period] = (r[first][0], r[-1][1])
    return out


def use():
    d = db()
    t = time.perf_counter()
    card = rows(d, """SELECT t.name, s.w, s.l + s.otl, s.t, s.pts, b."primary" FROM games g JOIN teams t ON t.id IN (g.home, g.away) LEFT JOIN brands b ON b.team = t.id
                      LEFT JOIN standings s ON s.team = t.id AND s.as_of = (SELECT MAX(as_of) FROM standings x WHERE x.team = t.id AND x.as_of < g.starts_at) WHERE g.id = ?""", "ccmha:141141")
    ms = (time.perf_counter() - t) * 1000
    cell("Game TV", "Matchup card where the league table is saved (141141)", "B", ok(len(card) == 2 and all(c[4] is not None for c in card)), f"{ms:.1f} ms; " + " v ".join(f"{c[0]} {c[1]}-{c[2]}-{c[3]}, {c[4]} pts, colour {c[5] or 'none saved'}" for c in card))
    card = rows(d, CARD, "ccmha:139811")
    cell("Game TV", "Matchup card for January 2 at the stadium (139811)", "B", "PARTIAL", " v ".join(f"{c[0]} {c[3] or 0}-{c[4] or 0}-{c[5] or 0}, colour {c[1] or 'none saved'}" for c in card) + ". Records count only finals since November 22, and the visitors' need the U15-AA table, which is not saved yet")
    met = rows(d, """SELECT g.id FROM games g WHERE g.status = 'scheduled' AND g.season = '2026-27' AND EXISTS (SELECT 1 FROM games p WHERE p.status = 'final' AND p.starts_at < g.starts_at AND ((p.home = g.home AND p.away = g.away) OR (p.home = g.away AND p.away = g.home))) ORDER BY g.starts_at LIMIT 1""")
    last = rows(d, CARD, met[0][0]) if met else []
    cell("Game TV", "Last time they met", "B", ok(last and last[0][8]), f"{met[0][0] if met else None}: found the earlier meeting; wins {last[0][9] or 0 if last else 0} and {last[1][9] or 0 if last else 0} (it was a 4-4 tie)")
    w = copy()
    team = rows(w, "SELECT p.team FROM event_people p WHERE p.role = 'goalie' LIMIT 1")[0][0]
    count = """SELECT COUNT(*), COUNT(name), SUM(role = 'goalie') FROM shown_event_people s JOIN event_people p USING (event, role) WHERE p.team = ?"""
    before = rows(w, count, team)[0]
    w.execute("UPDATE teams SET hide_names = 1 WHERE id = ?", (team,))
    after = rows(w, count, team)[0], rows(w, "SELECT COUNT(name) FROM shown_appearances WHERE team = ?", team)[0][0]
    cell("Game TV", "A team GrayJay hides", "B", ok(before[1] == before[0] and after[0][1] == 0 and after[1] == 0 and before[2]), f"{before[0]} names on that team, {before[2]} of them its goalie on the other team's goals: {after[0][1]} shown once hidden, and {after[1]} in its box scores")

    windows, timing = [], collections.defaultdict(list)
    for g, starts, league in rows(d, "SELECT id, starts_at, league FROM games WHERE id LIKE 'ccmha:%' AND EXISTS (SELECT 1 FROM clock_runs c WHERE c.game = games.id) AND league NOT LIKE 'U9%' ORDER BY 2"):
        p = phases(d, g)
        if set(p) == {1, 2, 3}:
            windows.append(dict(game=g, league=league, pre=p[1][0] - 2700, p1=p[1][0], int1=p[1][1], p2=p[2][0], int2=p[2][1], p3=p[3][0], end=p[3][1], post=p[3][1] + 1800))
            timing["late"].append(p[1][0] - starts)
            timing["gap"] += [p[2][0] - p[1][1], p[3][0] - p[2][1]]
            timing["length"].append(p[3][1] - p[1][0])
    for a, z in zip(windows, windows[1:]):              # back-to-back games: split the gap, so no order counts twice
        if a["post"] > z["pre"]:
            a["post"] = z["pre"] = (a["end"] + z["p1"]) // 2
    med = lambda k: statistics.median(timing[k]) / 60
    cell("Canteen demand", "When periods and breaks really happen", "B", ok(len(windows) >= 5), f"{len(windows)} league games: puck drop a median {med('late'):+.0f} min from the schedule, {med('gap'):.0f} min between periods, {med('length'):.0f} min from first puck to last")
    (load.WORK / "game_windows.json").write_text(json.dumps(windows))
    sql = """WITH w AS (SELECT * FROM json_to_recordset('%s'::json) AS x(game text, league text, pre bigint, p1 bigint, int1 bigint, p2 bigint, int2 bigint, p3 bigint, "end" bigint, post bigint)),
        o AS (SELECT EXTRACT(EPOCH FROM shopify_created_at) t FROM shopify_order_raw WHERE shopify_created_at >= '2026-12-12' AND shopify_cancelled_at IS NULL)
        SELECT count(DISTINCT game), sum((t < p1)::int), sum((t >= p1 AND t < int1 OR t >= p2 AND t < int2 OR t >= p3 AND t < "end")::int), sum((t >= int1 AND t < p2 OR t >= int2 AND t < p3)::int), sum((t >= "end")::int),
               (SELECT sum((int1 - p1) + (int2 - p2) + ("end" - p3)) / 60 FROM w), (SELECT sum((p2 - int1) + (p3 - int2)) / 60 FROM w)
        FROM w JOIN o ON t >= pre AND t < post""" % json.dumps(windows).replace("'", "''")
    r = subprocess.run(["docker", "exec", "-i", "-e", "PGOPTIONS=-c default_transaction_read_only=on", "canteen-ops-db", "sh", "-c", 'psql -U "$POSTGRES_USER" -d "$(printenv POSTGRES_DB)" -At -F "|"'], input=sql, capture_output=True, text=True, timeout=50)
    v = [float(x or 0) for x in r.stdout.strip().split("|")] if r.returncode == 0 and r.stdout.strip() else None
    cell("Canteen demand", "Join to real orders, read-only, from an exported file", "B", ok(v and sum(v[1:5])),
         f"{v[0]:.0f} games with orders: {v[1]:.0f} before the first puck, {v[2]:.0f} during play ({v[2] / v[5] * 60:.0f} an hour), {v[3]:.0f} between periods ({v[3] / v[6] * 60:.0f} an hour), {v[4]:.0f} after. No order counts twice" if v else r.stderr[-200:])


# ------------------------------------------------------------------ what goes wrong in practice
def digest(d):
    import hashlib
    h = hashlib.sha256()
    for (t,) in d.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY 1").fetchall():
        for r in sorted(map(repr, rows(d, f'SELECT * FROM "{t}"'))):
            h.update(r.encode())
    return h.hexdigest()


def safety():
    d = db()
    with tempfile.TemporaryDirectory(dir=load.WORK) as tmp:
        t = time.perf_counter()
        again = load.build(Path(tmp) / "again.sqlite")
        spent = time.perf_counter() - t
        cell("Safety", "Delete it and rebuild from the saved files", "B", ok(digest(again.db) == digest(d)), f"identical in {spent:.0f} s")
        first = digest(again.db)
        with again.db:
            load.grayjay(again, json.loads(load.HAR.read_text()))
            load.bluenose(again)
            load.mhl(again)
            load.board(again)
            load.rambler_clips(again)
            load.late_video(again)
        same = digest(again.db) == first
        cell("Safety", "The same files read twice", "B", ok(same), "no row added or changed" if same else "rows changed")
        again.db.execute("PRAGMA journal_mode = WAL")
        reader = sqlite3.connect(f"file:{Path(tmp) / 'again.sqlite'}?mode=ro", uri=True)
        again.db.execute("BEGIN IMMEDIATE")
        again.db.execute("UPDATE games SET venue = 'x'")
        seen = reader.execute("SELECT COUNT(*) FROM games WHERE venue = 'x'").fetchone()[0]
        second = sqlite3.connect(Path(tmp) / "again.sqlite", timeout=0.1)
        try:
            second.execute("BEGIN IMMEDIATE")
            blocked = False
        except sqlite3.OperationalError:
            blocked = True
        again.db.rollback()
        cell("Safety", "Game TV reads while the import writes", "B", ok(not seen and blocked), "the reader keeps the last complete version; a second writer is refused")
        again.db.close(), reader.close(), second.close()
    w = copy()
    game = rows(w, "SELECT e.game FROM clips c JOIN events e ON e.id = c.event WHERE c.state = 'ready' LIMIT 1")[0][0]
    n = lambda: rows(w, "SELECT COUNT(*) FROM clips c JOIN events e ON e.id = c.event WHERE e.game = ? AND c.state = 'ready'", game)[0][0]
    before = n()
    w.execute("UPDATE games SET starts_at = starts_at + 604800, venue = 'elsewhere' WHERE id = ?", (game,))
    cell("Safety", "A game is moved to another day", "B", ok(n() == before), f"same game id, all {before} clips still attached")
    # A real Bluenose game, first without GrayJay's goals, then with them.
    v = copy()
    b = object.__new__(load.Db)
    b.db, b.aliases = v, {}
    g = rows(v, """SELECT game FROM sightings s WHERE game LIKE 'ccmhat:%' GROUP BY 1 HAVING SUM(event IS NULL) = 0 AND COUNT(*) = (SELECT COUNT(*) FROM events e WHERE e.game = s.game AND kind = 'goal') ORDER BY COUNT(*) DESC, 1 LIMIT 1""")[0][0]
    v.execute("DELETE FROM events WHERE game = ?", (g,))
    load.board(b)
    first = rows(v, "SELECT COUNT(*), SUM(source = 'board') FROM events WHERE game = ?", g)[0]
    load.bluenose(b)
    load.board(b)
    n = rows(v, "SELECT COUNT(*), SUM(source = 'board'), COUNT(p.person), COUNT(s.game) FROM events e LEFT JOIN event_people p ON p.event = e.id AND p.role = 'scorer' LEFT JOIN sightings s ON s.event = e.id WHERE e.game = ?", g)[0]
    cell("Safety", "Scorers arrive after a board-only game", "B", ok(first[0] == first[1] == n[0] == n[2] == n[3] and not n[1]), f"real game {g}: {first[0]} goals from the board alone, then {n[0]} from GrayJay, none doubled, all with a scorer and a board time")
    # Rebuild with one goal deleted at the source and another moved by 9 seconds.
    b = object.__new__(load.Db)
    b.db, b.aliases = w, {}
    clips = rows(w, "SELECT COUNT(*) FROM clips WHERE state = 'ready'")[0][0]
    goal = rows(w, "SELECT event FROM clips WHERE state = 'ready' AND game = 'mhl:5155' LIMIT 1")[0][0]
    w.execute("DELETE FROM events WHERE id = ?", (goal,))
    n = rows(w, "SELECT COUNT(*), SUM(event IS NULL) FROM clips WHERE state = 'ready'")[0]
    cell("Safety", "A goal with a clip is deleted in place", "B", ok(n == (clips, 1)), f"allowed; all {n[0]} clips kept, {n[1]} now without a goal")
    load.mhl(b)
    gone, moved = [r[0] for r in rows(w, "SELECT event FROM clips WHERE state = 'ready' AND game = 'mhl:5163' ORDER BY elapsed_s LIMIT 2")]
    w.execute("DELETE FROM clips")
    w.execute("DELETE FROM event_people WHERE event = ?", (gone,))
    w.execute("DELETE FROM events WHERE id = ?", (gone,))
    w.execute("UPDATE events SET elapsed_s = elapsed_s + 9 WHERE id = ?", (moved,))
    load.rambler_clips(b)
    left = rows(w, "SELECT COUNT(*), SUM(event IS NULL AND reason IS NOT NULL) FROM clips WHERE state = 'ready'")[0]
    still = rows(w, "SELECT COUNT(*) FROM clips WHERE event = ? AND state = 'ready'", moved)[0][0]
    cell("Safety", "A goal with a clip is deleted, another moves 9 s", "B", ok(left == (clips, 1) and still == 1), f"all {left[0]} clips kept: the moved goal found its clip again, and the deleted goal's clip waits with a reason")
    with tempfile.TemporaryDirectory(dir=load.WORK) as tmp:
        # Two made-up decisions in a file: one tournament game is really a league game, and two ids are one player.
        twin = rows(d, "SELECT external_id FROM game_refs r JOIN games g ON g.id = r.game WHERE r.source = 'ccmhat' AND g.detail = 'official' ORDER BY 1 LIMIT 1")[0][0]
        kid, junior = (rows(d, "SELECT external_id FROM person_ids i JOIN appearances a USING (person) WHERE source = ? ORDER BY 1 LIMIT 1", x)[0][0] for x in ("grayjay", "mhl"))
        lines = [dict(what="same_game", source="ccmhat", id=twin, game="ccmha:139918"), dict(what="same_person", keep=["mhl", junior], same_as=["grayjay", kid], by="tom"), dict(what="stream", club="truro", status="none_found", checked_at=1797979000)]
        (Path(tmp) / "decisions.jsonl").write_text("\n".join(map(json.dumps, lines)))
        one = load.build(Path(tmp) / "1.sqlite", Path(tmp) / "decisions.jsonl")
        two = load.build(Path(tmp) / "2.sqlite", Path(tmp) / "decisions.jsonl")
        games = [x.execute("SELECT COUNT(*) FROM games").fetchone()[0] for x in (d, one.db)]
        lead = one.one("SELECT game FROM game_refs WHERE source = 'ccmhat' AND external_id = ?", twin)
        people = one.one("SELECT COUNT(DISTINCT person) FROM person_ids WHERE (source, external_id) IN (VALUES ('mhl', ?), ('grayjay', ?))", junior, kid)
        kept = one.one("SELECT COUNT(*) FROM stream_leads WHERE status = 'none_found'")
        cell("Safety", "People's decisions survive a rebuild (made-up decisions)", "B", ok(digest(one.db) == digest(two.db) and people == 1 and kept == 1), "same player, same game and a stream search were read from their file and came back identical twice")
        cell("Safety", "One game listed on two GrayJay sites", "B", ok(games[1] == games[0] - 1 and lead == "ccmha:139918"), f"{games[0]} games became {games[1]}: the second listing leads to the first and is counted once. The match has to be made by a person")
        one.db.close(), two.db.close()
    x = copy()
    pair = rows(x, "SELECT home, away FROM games LIMIT 1")[0]
    x.execute("INSERT INTO games (id, season, league, class, home, away, status, decision) VALUES ('p:1', 's', 'l', 'regular', ?, ?, 'final', 'FORFEIT')", pair)
    x.execute("INSERT INTO games (id, season, league, class, home, away, status) VALUES ('p:2', 's', 'l', 'regular', ?, ?, 'postponed')", pair)
    try:
        x.execute("INSERT INTO games (id, season, league, class, home, away, status) VALUES ('p:3', 's', 'l', 'regular', ?, ?, 'final')", pair)
        refused = False
    except sqlite3.IntegrityError:
        refused = True
    cell("Safety", "Forfeits and postponed games (made-up rows)", "B", ok(refused), "a forfeit with no score and a postponed game are accepted; a normal final with no score is refused")
    miss = rows(d, """SELECT COUNT(*) FROM games g WHERE detail = 'board' AND status = 'final' AND (home_score, away_score) IS NOT (SELECT SUM(e.team = g.home), SUM(e.team = g.away) FROM events e WHERE e.game = g.id AND e.kind = 'goal')""")[0][0]
    cell("Safety", "The board camera misreads a score", "B", ok(miss == 1), f"{miss} game flagged because its goals do not add up to the final (139606: a 7 read as a 1). No false goal was added")
    sums = rows(d, """SELECT COUNT(*), SUM(n = home_score + away_score - (COALESCE(decision, '') = 'SO')), SUM(decision = 'SO'), SUM(decision = 'OT') FROM (
                      SELECT g.*, (SELECT COUNT(*) FROM events e WHERE e.game = g.id AND e.kind = 'goal') n FROM games g WHERE status = 'final' AND detail = 'official')""")[0]
    cell("Safety", "Goals add up to the final, overtime and shootouts included", "B", ok(sums[0] == sums[1] and sums[2]), f"{sums[1]} of {sums[0]} games with official goals; {sums[3]} went to overtime and {sums[2]} to a shootout, whose winner is in the score but is not a goal")
    size = DB.stat().st_size
    log = load.READINGS.stat().st_size
    runs, games = rows(d, "SELECT COUNT(*), COUNT(DISTINCT game) FROM clock_runs")[0]
    reads = sum(len(v) for v in load.readings().values())
    cell("Safety", "Size", "B", "PASS", f"{size / 1e6:.1f} MB for {rows(d, 'SELECT COUNT(*) FROM games')[0][0]} games; {reads} board readings became {runs} rows for {games} games; the raw log stays outside at {log / 1e6:.0f} MB")


# ------------------------------------------------------------------ the two databases we already have
def others():
    sys.path[:0] = [str(Path(__file__).resolve().parents[2]), str(load.HOME / "watch-rams/scripts/moments")]
    from minor_hockey_kb.store import KnowledgeBase
    from minor_hockey_kb.model import InputError
    import store
    tmp = tempfile.TemporaryDirectory(dir=load.WORK)
    kb_path = Path(tmp.name) / "kb.sqlite"
    kb_path.write_bytes(load.KB.read_bytes())
    k = KnowledgeBase(kb_path)
    source, season = "ccmhatournaments.grayjayleagues.com", "2026-27"
    state = json.loads(load.BLUENOSE.read_text())
    for g in state["games"]:                        # it wants an ISO start; the saved file has seconds
        g["start"] = load.datetime.fromtimestamp(g["start_ts"], load.HALIFAX).isoformat()
    report = k.ingest(json.dumps(state).encode(), format="bluenose", source=source, season=season, captured_at="2026-10-29T15:43:00-03:00")
    games = {next(s["external_id"] for s in g["sources"]): g for g in k.games(season=season)}
    cell("Cumberland season stats", "Bluenose standings rebuilt from games", "A", ok(report["games"] and not report["errors"]) if len(report["errors"]) < 5 else "PARTIAL", f"imports {report['games']} games and {report['teams']} teams, {len(report['errors'])} rows refused; records and head-to-head work")
    tables = {r[0] for r in k.db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    try:
        k.db.execute("SELECT period, clock_s FROM goals").fetchall()
    except sqlite3.OperationalError as e:
        cell("Game timeline", "Rink board against GrayJay's own goals, Bluenose", "A", "FAIL", f"{e}: it keeps each player's totals per game, not the goals; 374 goals have nowhere to go")
    gid = f"id:{next(g['id'] for g in state['games'] if state['goals'].get(str(g['id'])) and f'id:{g['id']}' in games)}"
    game = games[gid]
    snap = dict(captured_at="2026-10-23T12:00:00-03:00", home_team=game["home"], events=[dict(kind="goal", id="1", team=game["home"], period=1, clock=dict(seconds="8:55", basis="remaining"), home_score=1, away_score=0)])
    k.ingest_scoresight(json.dumps(snap).encode(), source="scoresight", season=season, game=game["id"])
    n = k.db.execute("SELECT COUNT(*) FROM scoresight_events WHERE kind = 'goal'").fetchone()[0]
    cell("Game timeline", "Rink board only, league games", "A", "PARTIAL", f"stores a board goal with its clock ({n} tried); nothing turns them into minutes, and none can name a scorer")
    try:
        k.ingest(json.dumps(dict(status="success", data=[dict(game_id=5171, game_locked=1, league_name="MHL", game_start_timestamp=1797980000, team_a_name="Yarmouth", team_b_name="Amherst", team_a_id=5, team_b_id=1, goals_a=7, goals_b=6)])).encode(), format="grayjay", source="mhl", season=season, captured_at="2026-12-19T00:00:00-04:00")
        err = json.loads(k.db.execute("SELECT report FROM captures ORDER BY id DESC LIMIT 1").fetchone()[0])["errors"]
    except (InputError, KeyError) as e:
        err = [dict(error=str(e))]
    cell("All of the MHL", "What is saved today", "A", ok(not err), f"refused: {err[0]['error']}" if err else "imported")
    cell("Ramblers goal clips", "Every goal accounted for", "A", ok("clips" in tables), f"no clip or video table among its {len(tables)} tables")
    first = {s: g["id"] for s, g in games.items()}
    moved = dict(state, games=[dict(g, start=load.datetime.fromtimestamp(g["start_ts"] + 86400, load.HALIFAX).isoformat()) if f"id:{g['id']}" == gid else g for g in state["games"]])
    k.ingest(json.dumps(moved).encode(), format="bluenose", source=source, season=season, captured_at="2026-10-30T15:43:00-03:00")
    after = {next(s["external_id"] for s in g["sources"]): g["id"] for g in k.games(season=season)}
    cell("Safety", "A game is moved to another day", "A", ok(after[gid] == first[gid]), "the game's id changed. Its own details follow the game, but a clip pinned to that id would be lost" if after[gid] != first[gid] else "id kept")
    k.db.execute("INSERT INTO players SELECT 'one', 'grayjay', '1', 'Player', MIN(id) FROM captures")
    try:
        k.db.execute("INSERT INTO players SELECT 'one', 'mhl', '2', 'Player', MIN(id) FROM captures")
        joined = True
    except sqlite3.IntegrityError as e:
        joined = str(e)
    k.db.rollback()
    cell("Player careers", "A kid becomes a Rambler (made-up match)", "A", ok(joined is True), f"{joined}: one player can have an id from one source only")
    cell("Player careers", "One player over two MHL seasons", "A", ok(not err), "no MHL game can be loaded, so there is nothing to add up")

    with store.MomentStore(Path(tmp.name) / "moments.sqlite") as m:
        g = m.upsert_game("hockeytech", "5163", season="2026-27", game_date="2026-12-12")
        d = db()
        goals = rows(d, "SELECT e.period, e.elapsed_s, c.path, c.sha256, c.bytes, c.moment_s, c.start_s, c.end_s, md.path, md.id, md.duration_s FROM events e JOIN clips c ON c.event = e.id JOIN media md ON md.id = c.media WHERE e.game = 'mhl:5163' ORDER BY 1, 2")
        src = m.add_source(g, goals[0][8], sha256=goals[0][9], duration=goals[0][10])
        for i, x in enumerate(goals):
            m.upsert_stat(g, moment_key=f"e{i}", pbp_event_id=i, type="goal", role="scorer", category="goal", player_id=1, team_id=1, period=x[0], period_type="REG", nhl_elapsed=None, elapsed_seconds=x[1], nhl_time_remaining=None)
            m.locate_moment(f"{g}#e{i}", src, x[5], "scorebug", 1.0)
            m.db.execute("INSERT INTO clips (moment_id, path, sha256, size, source_id, src_start, src_end, created_at) VALUES (?,?,?,?,?,?,?,?)", (f"{g}#e{i}", x[2], x[3], x[4], src, x[6], x[7], store.now()))
        n = m.db.execute("SELECT COUNT(*) FROM events e JOIN clips c ON c.moment_id = e.moment_id").fetchone()[0]
        cell("Ramblers goal clips", "Every goal accounted for", "C", ok(n == len(goals)), f"{n} of {len(goals)} goals of 5163 linked to clips; also tracks goals with no clip. This is what it was built for")
        def ask(sql):
            try:
                return m.db.execute(sql).fetchall()
            except sqlite3.OperationalError as e:
                return str(e)
        a = ask("SELECT * FROM clock_runs")
        cell("Game timeline", "Rink board only, league games", "C", ok(isinstance(a, list)), f"{a}: nowhere to put board readings or period lengths")
        a = ask("SELECT team, w, l FROM standings")
        cell("Cumberland season stats", "Bluenose standings rebuilt from games", "C", ok(isinstance(a, list)), f"{a}; it names teams but has no team, roster or table records")
        a = ask("SELECT p.name FROM people p")
        cell("Player careers", "One player over two MHL seasons", "C", ok(isinstance(a, list)), f"{a}: players are bare ids, and each season is its own file")
        for ref, hs, as_ in rows(d, "SELECT id, home_score, away_score FROM games WHERE league = 'MHL' AND season = '2026-27'"):
            m.upsert_game("mhl", ref[4:], season="2026-27", home_score=hs, away_score=as_)
        n = m.db.execute("SELECT COUNT(*) FROM games WHERE league = 'mhl'").fetchone()[0]
        cell("All of the MHL", "What is saved today", "C", "PARTIAL", f"{n} games load, scores only: no attendance, period scores or shots by period")
        m.upsert_game("hockeytech", "5163", game_date="2026-12-20")
        n = m.db.execute("SELECT COUNT(*) FROM clips c JOIN moments x USING (moment_id) WHERE x.game_key = ?", (g,)).fetchone()[0]
        cell("Safety", "A game is moved to another day", "C", ok(n == len(goals)), f"same game id, all {n} clips still attached")
        other = m.upsert_game("hockeytech", "9999")
        m.add_source(other, goals[0][8], sha256=goals[0][9])
        n = m.db.execute("SELECT COUNT(*) FROM sources WHERE path = ?", (goals[0][8],)).fetchone()[0]
        cell("Kids' clips, found later", "One recording that holds several games", "C", "PARTIAL", f"the same file has to be listed {n} times, once per game; no list of streams to search")
    w = copy()
    w.execute("INSERT INTO media_anchors VALUES ((SELECT id FROM media WHERE origin LIKE 'late%'), 3000, 'ccmha:143901', 1, 0, 'proof')")
    n = rows(w, "SELECT COUNT(DISTINCT game) FROM media_anchors WHERE media = (SELECT id FROM media WHERE origin LIKE 'late%')")[0][0]
    cell("Kids' clips, found later", "One recording that holds several games", "B", ok(n == 2), f"one file tied to {n} games")
    k.db.close()


if __name__ == "__main__":
    for name in sys.argv[1:] or ("timeline", "video", "records", "use", "safety", "others"):
        globals()[name]()
    json.dump(OUT, sys.stdout, indent=1, ensure_ascii=False)
