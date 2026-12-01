"""Canonical identity and validation shared by the catalog and feed adapters."""

import re
import unicodedata
from datetime import datetime, timezone


class InputError(ValueError):
    """An input needs correction before it can enter the projection."""


def required_text(value, field):
    if not isinstance(value, str) or not value.strip():
        raise InputError(f"{field} must be non-empty text")
    return value.strip()


def normalized(value):
    text = unicodedata.normalize("NFKD", value.casefold())
    letters = "".join(c for c in text if not unicodedata.combining(c))
    return " ".join(re.findall(r"[^\W_]+", letters))


def slug(value):
    key = normalized(required_text(value, "slug")).replace(" ", "-")
    if not key:
        raise InputError("slug must contain letters or numbers")
    return key


DIVISION = re.compile(r"\bU\s*(\d{1,2})[\s-]*(aaa|aa|a|b|c|dev|int|adv)\b", re.I)


def division_key(value):
    value = required_text(value, "division")
    matches = {(age, tier.upper()) for age, tier in DIVISION.findall(value)}
    if len(matches) != 1:
        raise InputError(f"expected one age group and tier in {value!r}")
    age, tier = matches.pop()
    return f"U{int(age)}-{tier}"


def team_alias(value, division):
    value = required_text(value, "team name")
    # Remove matching age/tier wherever the feed inserts it. Keep squad names and numbers.
    def omit(match):
        return " " if division_key(match[0]) == division else match[0]

    key = normalized(DIVISION.sub(omit, value))
    if not key:
        raise InputError("team name must contain a name beyond the division")
    return key


def timestamp(value):
    try:
        date = datetime.fromisoformat(required_text(value, "timestamp"))
        if date.utcoffset() is not None:
            return date.astimezone(timezone.utc).isoformat(timespec="microseconds")
    except (ValueError, OverflowError):
        pass
    raise InputError("timestamp must be ISO 8601 with a UTC offset")


def external_id(value):
    if type(value) is int and value >= 0:
        return str(value)
    return required_text(value, "external ID")


def object_rows(value, field):
    if not isinstance(value, list):
        raise InputError(f"{field} must be an array")
    return value


def object_row(value):
    if not isinstance(value, dict):
        raise InputError("row must be an object")
    return value
