"""Site read path: dedupe defence-in-depth + cache/auth discipline.

Old site: status IN ('done','dead') ORDER BY old_msg_id, no dedupe -- two
done rows or done+dead placeholder for one old_msg_id both showed.
Fixed query works even on a legacy table WITHOUT the unique index.
Cache: authenticated course lists are private; a shared edge cache keyed
only by URL would serve one viewer's list to another / serve a stale
pre-repair list (cache-poison shape). Key includes topic + ledger epoch +
auth scope, and private responses are no-store at shared caches.
"""
from __future__ import annotations

from urllib.parse import quote

SITE_DEDUPE_SQL = """
SELECT * FROM (
  SELECT u.*, ROW_NUMBER() OVER (
    PARTITION BY u.topic_root, u.old_msg_id
    ORDER BY (u.status='done') DESC, u.new_msg_id DESC) AS rn
  FROM uploads u
  WHERE u.topic_root=? AND u.status IN ('done','dead')
    AND u.new_msg_id IS NOT NULL AND u.new_msg_id>0
) WHERE rn=1 ORDER BY old_msg_id
"""


# Fast path once UNIQUE(topic_root, old_msg_id) exists (post-migration):
# no window function, one index range scan in old_msg_id order.
# INDEXED BY is load-bearing: without it the planner picks
# uploads_known_new + a temp B-tree sort (measured 0.55s vs 0.30s at
# 38,507 rows). Caller must only pass deduped=True after verifying
# BOTH the unique index and uploads_site are present; on a legacy
# table it would show duplicate rows again (or fail on the hint).
SITE_ROWS_SQL = """
SELECT * FROM uploads INDEXED BY uploads_site
WHERE topic_root=? AND status IN ('done','dead')
  AND new_msg_id IS NOT NULL AND new_msg_id>0
ORDER BY old_msg_id
"""


def site_rows(db, topic_root, *, allowed_topics, deduped=False):
    """IDOR guard: caller passes the viewer's allowed topic set; a topic
    outside it returns nothing (not another course's rows)."""
    if isinstance(allowed_topics, (str, bytes)):
        return []
    if isinstance(topic_root, bool) or not isinstance(topic_root, int):
        return []
    allowed = (allowed_topics if isinstance(allowed_topics, (set, frozenset))
               else set(allowed_topics))
    if topic_root not in allowed:
        return []
    sql = SITE_ROWS_SQL if deduped else SITE_DEDUPE_SQL
    return [dict(r) for r in db.execute(sql, (topic_root,))]


def cache_key(topic_root, epoch, auth_scope):
    # Quoted components: epoch/scope containing ':scope=' etc. must not
    # collide with another topic/epoch/scope key (cache poisoning).
    if isinstance(topic_root, bool) or not isinstance(topic_root, int):
        raise ValueError("topic_root must be int")
    if isinstance(epoch, bool) or not isinstance(epoch, (int, str)) \
            or not str(epoch):
        raise ValueError("epoch must be a non-empty int/str")
    if not isinstance(auth_scope, str) or not auth_scope:
        raise ValueError("auth_scope must be a non-empty str")
    return (f"site:v2:topic={topic_root}:epoch={quote(str(epoch), safe='')}"
            f":scope={quote(str(auth_scope), safe='')}")


def cache_headers(authenticated: bool, *, public: bool = False):
    """Default private/no-store (sweep2 F17): a wrong authenticated
    flag must never make a private listing shared-cacheable.
    Public caching only via explicit public=True on an allowlisted
    route whose payload is identical for all viewers (blocked
    topics never enter it), and never when authenticated."""
    if authenticated or not public:
        return {"Cache-Control": "private, no-store",
                "Vary": "Authorization, Cookie"}
    return {"Cache-Control": "public, max-age=60",
            "Vary": "Accept-Encoding"}
