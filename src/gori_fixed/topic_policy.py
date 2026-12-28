"""Topic eligibility policy: hard-skip, operator start list, holds.

User decision 2026-12-27 (missing-topics audit): SKIP ONLY the
hard-excluded roots below; START the 12 open topics + 2 held closed
topics listed. Everything else keeps the closed-topic default, and
``allow_override=1`` (the old panel start flag) is honoured again
end-to-end: snapshot scan, discovery plan, ledger allowed/claim.

Precedence, highest first:
  1. HARD_SKIP_ROOTS -- never scanned for copying, never claimable,
     even if allow_override=1 or the root is also start-listed.
  2. Operator hold -- ledger skip=1 without an auto-park marker.
     Only a START_ROOTS entry (explicit user decision) overrides it.
  3. Auto-park -- skip=1 with park_reason 'auto_*' (discovery parked
     a new/empty topic awaiting dest mapping). Distinct from an
     operator hold: auto-parked topics stay scannable and auto-start
     (dest-create + unskip) when media exists.
  4. Eligibility -- source closed, OR allow_override=1, OR
     start-listed. Open topics outside the allowlist stay excluded.

No schema change: hold kind is derived from skip + park_reason,
which both ledgers already carry.
"""
from __future__ import annotations

# SKIP ONLY these (user, 2026-12-27). 1 General, 93448 Doubt,
# 37758 Mock discussion, 37761 Blah, 105647 CHSL PAPER ANALYSIS,
# 141377 CDS journey 2026.
HARD_SKIP_ROOTS = frozenset((1, 37758, 37761, 93448, 105647, 141377))

# START these open topics (user, 2026-12-27).
START_OPEN_ROOTS = frozenset((
    120116, 120122, 124552, 125300, 129396, 130231, 132517, 133409,
    138930, 139798, 141258, 141767))
# START these held closed topics (user, 2026-12-27).
START_HELD_CLOSED_ROOTS = frozenset((141378, 141379))
START_ROOTS = START_OPEN_ROOTS | START_HELD_CLOSED_ROOTS

AUTO_PARK_PREFIX = "auto_"
AUTO_EMPTY_PARK = "auto_empty_topic"
AUTO_NEW_PARK = "auto_new_topic_awaiting_dest"


def _truthy(value):
    return value in (True, 1, "1", "true", "True")


def is_hard_skip(topic_root):
    return topic_root in HARD_SKIP_ROOTS


def is_start_listed(topic_root):
    return topic_root in START_ROOTS


def hold_kind(topic_root, led):
    """'hard_skip' | 'operator' | 'auto' | 'none' for a ledger row
    (dict with skip/park_reason, or None for an unknown topic)."""
    if is_hard_skip(topic_root):
        return "hard_skip"
    if not led:
        return "none"
    skip = led.get("skip")
    if skip is None and "allowed" in led:
        skip = not _truthy(led.get("allowed"))
    if not _truthy(skip):
        return "none"
    reason = led.get("park_reason") or ""
    if isinstance(reason, str) and reason.startswith(AUTO_PARK_PREFIX):
        return "auto"
    return "operator"


def eligibility(topic_root, source_closed, led):
    """(eligible, reason). reason is '' when eligible, else the
    exclusion reason the plan/snapshot reports."""
    if is_hard_skip(topic_root):
        return False, "hard_skip"
    kind = hold_kind(topic_root, led)
    if kind == "operator" and not is_start_listed(topic_root):
        return False, "held_skip"
    if _truthy(source_closed) or is_start_listed(topic_root) \
            or (led and _truthy(led.get("allow_override"))):
        return True, ""
    return False, "open"


def allow_override_for(topic_root, source_closed, led=None):
    """allow_override value discovery writes for a started topic:
    1 when the topic is open-but-started (start list or existing
    override), else preserve the ledger value / 0."""
    if is_start_listed(topic_root) and not _truthy(source_closed):
        return 1
    if led and _truthy(led.get("allow_override")):
        return 1
    return 0


def _in_list(roots):
    return "(" + ",".join(str(int(r)) for r in sorted(roots)) + ")"


def allowed_sql(prefix=""):
    """SQL boolean for the Turso topics table (legacy column names):
    copyable = not hard-skip, not skipped, and (closed OR
    allow_override=1 OR start-listed). Dest mapping is NOT required
    here; pending_topics/claim add it where copying is concerned."""
    p = prefix
    return (f"({p}old_root NOT IN {_in_list(HARD_SKIP_ROOTS)} "
            f"AND {p}skip = 0 "
            f"AND ({p}closed = 1 OR {p}allow_override = 1 "
            f"OR {p}old_root IN {_in_list(START_ROOTS)}))")


def sqlite_allowed_sql(prefix=""):
    """Same policy for the sqlite reference ledger (topic_root /
    dest_topic_id column names)."""
    p = prefix
    return (f"({p}topic_root NOT IN {_in_list(HARD_SKIP_ROOTS)} "
            f"AND {p}skip = 0 "
            f"AND ({p}closed = 1 OR {p}allow_override = 1 "
            f"OR {p}topic_root IN {_in_list(START_ROOTS)}))")
