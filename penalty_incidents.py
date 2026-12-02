"""
Group box-score penalties into incidents (pure; no video, OCR or model calls).

A scrum or a bad hit produces several penalties at one stoppage (coincidental minors, a major
plus a roughing pair, a fight and its extras).  One clip tells that story; one clip per
penalty repeats it.  The rule, from Tom (issue #25):

  * two or more player penalties at the same stoppage, or
  * any fight, major, misconduct, match penalty or penalty shot

is ONE consequential incident.  Its ``kind`` is "fight" when any penalty is a fight, "scrum"
when two or more players are penalized, "major" for another notable stoppage, and "minor"
for routine calls. The review caller supplies player identities to distinguish multiple
players from multiple infractions assessed to one player.

Used by the engine (pipeline all-penalty clips) and by clip_review (incident classes), so both
agree.  Remove: delete this file and its call sites.
"""

from __future__ import annotations

import re
from typing import Any, Callable, Dict, List, Sequence, TypeVar

T = TypeVar("T")

# Penalties this close on the game clock (same period) belong to one stoppage.  The box score
# stamps a scrum's penalties with one time, but a delayed call or a late coincidental can be a
# few seconds apart.
SCRUM_CLOCK_TOLERANCE_S = 5
SCRUM_MIN_PENALTIES = 2

CONSEQUENTIAL_RE = re.compile(r"fight|major|misconduct|match penalty|gross", re.I)
EXPLICIT_NOTABLE_RE = re.compile(r"fight|misconduct|gross|penalty[\s-]+shot|match[\s-]+penalty", re.I)
ROUTINE_BENCH_RE = re.compile(
    r"delay(?:ing)?(?:[\s-]+of)?(?:[\s-]+the)?[\s-]+game|too[\s-]+many[\s-]+(?:men|players)|bench[\s-]+minor",
    re.I,
)
FIGHT_RE = re.compile(r"fight", re.I)
MAJOR_MINUTES = 5

KINDS = ("minor", "major", "scrum", "fight")
NOTABLE_KINDS = frozenset(KINDS[1:])


def is_fight(infraction: Any) -> bool:
    return bool(FIGHT_RE.search(str(infraction or "")))


def is_explicit_notable_penalty(infraction: Any) -> bool:
    return bool(EXPLICIT_NOTABLE_RE.search(str(infraction or "")))


def is_administrative_penalty(infraction: Any) -> bool:
    label = str(infraction or "")
    # A sheet can name both an administrative infraction and an explicit serious call,
    # such as delay of game followed by a penalty shot. Generic "Major" is less specific.
    return bool(ROUTINE_BENCH_RE.search(label) and not is_explicit_notable_penalty(label))


def is_consequential_penalty(infraction: Any, minutes: Any) -> bool:
    """A major (5+ minutes) or a named major, fight, misconduct or match penalty."""
    return penalty_minutes(minutes) >= MAJOR_MINUTES or bool(CONSEQUENTIAL_RE.search(str(infraction or "")))


def penalty_minutes(minutes: Any) -> int:
    try:
        return int(minutes or 0)
    except (TypeError, ValueError, OverflowError):
        return 0


def cluster_by_stoppage(
    items: Sequence[T],
    key: Callable[[T], tuple],
    *,
    tolerance_s: float = SCRUM_CLOCK_TOLERANCE_S,
) -> List[List[T]]:
    """Cluster items by (period, seconds): same period, consecutive gap <= tolerance_s.

    Chaining is on the previous item's time, so a run of penalties each a few seconds apart is
    one stoppage.  Items keep input order inside a cluster; clusters come out in time order.
    """
    keyed = sorted(((key(it), it) for it in items),
                   key=lambda x: (x[0][0], x[0][1] is None, x[0][1] or 0))
    clusters: List[List[T]] = []
    last: tuple = ()
    for (period, secs), it in keyed:
        if clusters and last[0] == period and last[1] is not None and secs is not None and secs - last[1] <= tolerance_s:
            clusters[-1].append(it)
        else:
            clusters.append([it])
        last = (period, secs)
    return clusters


def _classify(calls: Sequence[tuple], player_count: int, *, for_review: bool) -> str:
    if any(is_fight(inf) for inf, _ in calls):
        return "fight"
    if player_count >= SCRUM_MIN_PENALTIES:
        return "scrum"
    if any(is_consequential_penalty(inf, mins) or
           (for_review and is_explicit_notable_penalty(inf)) for inf, mins in calls):
        return "major"
    return "minor"


def incident_kind(infractions_minutes: Sequence[tuple]) -> str:
    """Classify the legacy all-penalties cut, which keeps coincident calls together."""
    return _classify(infractions_minutes, len(infractions_minutes), for_review=False)


def review_incident_kind(infractions_minutes: Sequence[tuple], participants: Sequence[Any]) -> str:
    """Classify a review candidate using distinct players and highlight-worthy calls."""
    relevant = [(inf, mins, player) for (inf, mins), player in zip(infractions_minutes, participants, strict=True)
                if not is_administrative_penalty(inf)]
    player_count = len({player for _, _, player in relevant if player is not None})
    return _classify([(inf, mins) for inf, mins, _ in relevant], player_count, for_review=True)


def scrum_summary(penalties: Sequence[Dict[str, Any]]) -> str:
    """Overlay text: '3 penalties: Roughing (A), Roughing (B), Slashing (C)'."""
    n = len(penalties)
    parts = [f"{p.get('infraction', 'Penalty')} ({p.get('player', '?')})" for p in penalties]
    head = f"{n} penalt{'y' if n == 1 else 'ies'}"
    return f"{head}: " + ", ".join(parts)
