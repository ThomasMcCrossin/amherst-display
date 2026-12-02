"""Attach detail captures to durable schedule claims and resolve current game IDs."""

from . import reconcile
from .model import InputError, object_row


def claim_key(source, ref, home, away):
    return source, ref, *sorted((home, away))


def provider_fixture(season, ref, game):
    return reconcile.identity("provider-fixture", season, ref, *sorted((game["home"], game["away"])))


def game_anchors(db, season, game, *, source, ref=None):
    anchors = [
        tuple(db.execute("""
            SELECT c.id, o.external_id
            FROM game_observations AS o JOIN captures AS c ON c.id = o.capture
            JOIN games AS g ON g.id = o.game
            WHERE c.season = ? AND c.source = ? AND o.external_id = ?
                AND g.team_one = ? AND g.team_two = ?
            ORDER BY c.id LIMIT 1
        """, (season, *claim_key(claim["source"], claim["external_id"], game["home"], game["away"]))).fetchone())
        for claim in game["sources"]
    ]
    matches = [
        anchor for claim, anchor in zip(game["sources"], anchors)
        if claim["source"] == source and (ref is None or claim["external_id"] == ref)
    ]
    if ref is not None and not matches and _linked_game(db, season, source, ref) != game["id"]:
        raise InputError("provider game ID does not match the selected game's source claim or verified link")
    if len(matches) == 1:
        origin = matches[0]
        return [origin, *sorted(anchor for anchor in anchors if anchor != origin)]
    return sorted(anchors)


def _linked_game(db, season, source, ref):
    link = db.execute("""
        SELECT link FROM source_game_links WHERE season = ? AND source = ? AND external_id = ?
    """, (season, source, ref)).fetchone()
    return reconcile.identity("linked", season, link["link"]) if link else None


def current_rows(db, games, season, table, *, player=None):
    if db.execute("PRAGMA user_version").fetchone()[0] < 2:
        return
    available = {game["id"]: game for game in games if game["status"] != "conflict"}
    claims = {
        claim_key(claim["source"], claim["external_id"], game["home"], game["away"]): game
        for game in available.values() for claim in game["sources"]
    }
    link_cache = {}
    # Callers supply table names from the schema. The latest capture wins when
    # reconciliation has joined details originally attached to separate claims.
    rows = db.execute(f"""
        SELECT d.*, a.source AS anchor_source, c.source AS detail_source, g.team_one, g.team_two, c.captured_at
        FROM {table} AS d
        JOIN game_observations AS o ON o.capture = d.anchor_capture AND o.external_id = d.anchor_ref
        JOIN games AS g ON g.id = o.game
        JOIN captures AS a ON a.id = o.capture
        JOIN captures AS c ON c.id = d.capture
        WHERE g.season = ? {"AND d.player = ?" if player is not None else ""}
        ORDER BY c.captured_at DESC, c.id DESC
    """, (season,) if player is None else (season, player))
    for row in rows:
        matchup = row["team_one"], row["team_two"]
        ref = row["provider_ref"] if table == "player_game_stats" else None
        if ref is None:
            game = claims.get((row["anchor_source"], row["anchor_ref"], *matchup))
        else:
            provider = row["detail_source"], ref
            game = claims.get((*provider, *matchup))
            if game is None:
                if provider not in link_cache:
                    link_cache[provider] = _linked_game(db, season, *provider)
                game = available.get(link_cache[provider])
                if game is not None and tuple(sorted((game["home"], game["away"]))) != matchup:
                    game = None
        if game is not None:
            yield game, row


def count(value, field, *, optional=False):
    if value is None and optional:
        return None
    if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 10:
        value = int(value)
    if type(value) is not int or not 0 <= value <= 2_147_483_647:
        raise InputError(f"{field} must be a non-negative integer")
    return value


def checked_limit(limit):
    if type(limit) is not int or limit < 1:
        raise InputError("limit must be a positive integer")
    return limit


def body(payload, field):
    return object_row(payload.get(field, payload))
