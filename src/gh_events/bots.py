"""Bot rule, kept free of Spark so it can be read, tested and reused on its own.

An event is from automation when its actor matches any rule, checked in this order:

1. `app_suffix`  - login ends in "[bot]". GitHub gives every GitHub App account this suffix
                   (dependabot[bot], github-actions[bot], renovate[bot]). Authoritative.
2. `name_pattern`- login ends in "-bot", "_bot", "-robot" or "_robot", or is exactly "bot"/"robot"
                   (k8s-ci-robot, some-org-bot). A naming convention for classic machine users; a
                   heuristic, so it can miss bots with other names and could flag a human named so.
3. `high_volume` - the actor emitted more than HIGH_VOLUME_EVENTS_PER_HOUR events in a single
                   clock hour. 500 an hour is one every 7 seconds for an hour: scripted, whoever owns
                   the account. Flagged for the whole UTC day.

Silver keeps every event and records `is_bot` and `bot_reason`; gold aggregates exclude bots.
"""

from __future__ import annotations

import re

APP_SUFFIX_RE = r"\[bot\]$"
NAME_PATTERN_RE = r"(?i)(^|[-_])(ro)?bot$"
HIGH_VOLUME_EVENTS_PER_HOUR = 500

_APP = re.compile(APP_SUFFIX_RE)
_NAME = re.compile(NAME_PATTERN_RE)


def classify_login(login: str | None) -> str | None:
    """Rules 1 and 2 for a single login. Rule 3 needs event counts, so only Spark applies it."""
    if not login:
        return None
    if _APP.search(login):
        return "app_suffix"
    if _NAME.search(login):
        return "name_pattern"
    return None
