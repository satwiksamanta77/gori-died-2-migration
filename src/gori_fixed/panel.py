"""Panel/cron control-plane validation (simulation of the fixed API).

BugHunter lenses: mass-assignment (extra fields), IDOR (worker writing a
topic it does not hold), exceptional conditions (malformed payloads must
fail CLOSED with a clean error, never partially apply), auth (control
endpoints admin-only, fencing token mandatory), SSRF (bridge fetch URL
allowlist), session lifecycle, CI/CD workflow audit, dispatch counting.
Sweep2 adds: worker-bound bulk (F6), server-generated expiring/revocable
sessions + __Host- cookie + Telegram-session lease/fencing (F8),
CSRF/CORS/framing/next contracts (F9), stored-XSS helpers (F10),
LIKE/search bounds (F11), rate-limit + constant-time compare (F13),
bridge signed-URL binding (F15), extended workflow audit (F15).
Pure functions; the real Worker must enforce the same rules server-side.
"""
from __future__ import annotations

import hashlib
import hmac
import html
import ipaddress
import re
import secrets
import time
from urllib.parse import unquote, urlparse

_BULK_ITEM_KEYS = {"old_msg_id", "new_msg_id", "status", "cursor", "placeholder"}
_STATUSES = {"done", "dead"}  # skipped would seal a hole; never writable
INT64_MAX = (1 << 63) - 1


class PanelError(ValueError):
    """Clean, generic rejection. Never leak stack/SQL to the caller."""


def validate_bulk_payload(payload, *, claim_topic_root, fencing_token,
                          expected_worker_id, max_old_msg_id=None,
                          manifest_ids=None):
    """Return normalized items or raise PanelError (sweep2 F6).

    The payload's worker_id MUST equal the claim holder
    (expected_worker_id, required argument -- a validator that never
    compares the worker is how a non-holder writes with a leaked
    fencing token). Also rejects: missing/wrong fencing token,
    cross-topic items (IDOR), mass-assignment fields, non-int ids,
    bool-as-int, unknown/skipped status, done/dead without a real
    new_msg_id, non-bool placeholder, placeholder-not-dead,
    duplicate old_msg_id (incl. conflicting duplicates), one
    new_msg_id for two source rows, unbounded cursor, items beyond
    max_old_msg_id / outside manifest_ids when those bounds are
    supplied. Zero partial apply: validation precedes any write."""
    if not isinstance(expected_worker_id, str) or not expected_worker_id:
        raise PanelError("expected_worker_id (claim holder) required")
    if not isinstance(payload, dict):
        raise PanelError("payload must be an object")
    extra = set(payload) - {"topic_root", "worker_id", "fencing_token", "items"}
    if extra:
        raise PanelError(f"unexpected fields: {sorted(extra)}")
    if (isinstance(payload.get("topic_root"), bool)
            or not isinstance(payload.get("topic_root"), int)
            or payload.get("topic_root") != claim_topic_root):
        raise PanelError("topic mismatch")
    if payload.get("worker_id") != expected_worker_id:
        raise PanelError("worker_id missing or != claim holder")
    tok = payload.get("fencing_token")
    if isinstance(tok, bool) or not isinstance(tok, int) or tok != fencing_token:
        raise PanelError("fencing token required/mismatch")
    if max_old_msg_id is not None and (
            isinstance(max_old_msg_id, bool)
            or not isinstance(max_old_msg_id, int) or max_old_msg_id <= 0):
        raise PanelError("max_old_msg_id must be a positive int")
    manifest = None
    if manifest_ids is not None:
        if isinstance(manifest_ids, (str, bytes)):
            raise PanelError("manifest_ids must be a collection of ints")
        manifest = set(manifest_ids)
    items = payload.get("items")
    if not isinstance(items, list) or not items or len(items) > 500:
        raise PanelError("items must be a list of 1..500")
    out = []
    seen_old, seen_new = set(), set()
    for it in items:
        if not isinstance(it, dict) or set(it) - _BULK_ITEM_KEYS:
            raise PanelError("item fields not allowed")
        for k in ("old_msg_id", "new_msg_id", "cursor"):
            v = it.get(k)
            if isinstance(v, bool) or not isinstance(v, int):
                raise PanelError(f"{k} must be int")
        if it["old_msg_id"] <= 0 or it["cursor"] < 0:
            raise PanelError("ids/cursor out of range")
        if max(it["old_msg_id"], it["new_msg_id"], it["cursor"]) > INT64_MAX:
            raise PanelError("ids/cursor out of int64 range")
        if it.get("status", "done") not in _STATUSES:
            raise PanelError("unknown status")
        if it["new_msg_id"] <= 0:
            raise PanelError("done/dead requires new_msg_id>0")
        if "placeholder" in it and not isinstance(it["placeholder"], bool):
            raise PanelError("placeholder must be bool")
        if it.get("placeholder") and it.get("status", "done") != "dead":
            raise PanelError("placeholder must settle dead")
        if it["cursor"] > it["old_msg_id"]:
            raise PanelError("cursor beyond item seals un-copied messages")
        if max_old_msg_id is not None and it["old_msg_id"] > max_old_msg_id:
            raise PanelError("old_msg_id beyond topic top_msg/manifest")
        if manifest is not None and it["old_msg_id"] not in manifest:
            raise PanelError("old_msg_id not in registered manifest")
        if it["old_msg_id"] in seen_old:
            raise PanelError("duplicate old_msg_id in bulk")
        if it["new_msg_id"] in seen_new:
            raise PanelError("new_msg_id claimed by two source messages")
        seen_old.add(it["old_msg_id"]); seen_new.add(it["new_msg_id"])
        out.append(dict(it))
    return out


def authorize(action, *, role, is_topic_holder=False):
    """Control plane: dispatch/setallow/repair are admin-only; bulk only
    by the current claim holder; site read by any authenticated viewer."""
    if action in ("dispatch", "setallow", "setskip", "repair", "unquarantine"):
        return role == "admin"
    if action == "bulk":
        return role == "worker" and is_topic_holder
    if action == "site_read":
        return role in ("viewer", "admin")
    return False


def count_active_runs(pages):
    """GitHub runs across ALL pages; queued/waiting/pending/in_progress all
    count. Old check read per_page=30 page 1 and missed the rest, so a
    stale queued run woke as an extra wave."""
    active = {"queued", "waiting", "pending", "in_progress", "requested"}
    # Malformed page/row must fail CLOSED (raise), never count as 0 active
    # and dispatch an extra wave over a running one.
    if not isinstance(pages, (list, tuple)):
        raise PanelError("pages must be a list")
    total = 0
    for page in pages:
        if not isinstance(page, (list, tuple)):
            raise PanelError("page must be a list")
        for r in page:
            if not isinstance(r, dict) or not isinstance(r.get("status"), str):
                raise PanelError("run row malformed")
            if r["status"] in active:
                total += 1
    return total


# ------------------------------------------------------------------- SSRF
def validate_fetch_url(url, *, allowed_hosts):
    """SSRF guard for any bridge/panel URL fetch (sweep2 F18): https
    only, exact host allowlist, no credentials, no private/metadata
    IP literals, no fragment/backslash/control/traversal encodings.
    allowed_hosts entries are "host" (port 443 only) or explicit
    "host:port" pairs -- any other port is refused. Redirects must
    be re-validated hop-by-hop (validate_redirect_chain) or not
    followed; DNS-rebinding/size/time caps are the fetcher's job
    (resolve-and-pin or private-IP-blocking proxy, capped body)."""
    if not isinstance(url, str) or isinstance(allowed_hosts, str):
        raise PanelError("url not allowed")
    if any(ord(c) < 0x20 or ord(c) == 0x7F for c in url) or "\\" in url:
        raise PanelError("url not allowed")
    try:
        u = urlparse(url)
        port = u.port
    except Exception:
        raise PanelError("bad url")
    if u.scheme != "https" or not u.hostname or u.username or u.password:
        raise PanelError("url not allowed")
    if u.fragment:
        raise PanelError("url not allowed")
    path = unquote(u.path or "/")
    if (any(seg == ".." for seg in path.split("/"))
            or "\\" in path or "\x00" in path):
        raise PanelError("url not allowed")  # traversal encoding
    host = u.hostname.casefold().rstrip(".")
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if ip is not None and (ip.is_private or ip.is_loopback
                           or ip.is_link_local or ip.is_reserved
                           or ip.is_unspecified or ip.is_multicast):
        raise PanelError("url not allowed")
    allowed = {}
    for h in allowed_hosts:
        if not isinstance(h, str) or not h:
            continue
        h = h.casefold().rstrip(".")
        if ":" in h and not h.startswith("["):
            hh, _, pp = h.rpartition(":")
            if pp.isdigit():
                allowed.setdefault(hh, set()).add(int(pp))
                continue
        allowed.setdefault(h, set()).add(443)
    if host not in allowed or (port or 443) not in allowed[host]:
        raise PanelError("host/port not allowlisted")
    return url


def validate_redirect_chain(urls, *, allowed_hosts, max_hops=5):
    """Every redirect hop re-validated against the same allowlist;
    a chain leaving the allowlist (or to a private host) is refused
    before the fetcher follows it."""
    if isinstance(urls, (str, bytes)) or not urls or len(urls) > max_hops + 1:
        raise PanelError("redirect chain too long/empty")
    for u in urls:
        validate_fetch_url(u, allowed_hosts=allowed_hosts)
    return list(urls)


# ------------------------------------------------------- sessions (F8/F13)
SESSION_MAX_AGE_CAP = 30 * 24 * 3600  # 30d; never the old 1-year cookie


def session_cookie(value, *, max_age=3600):
    """__Host- prefixed cookie (Secure + Path=/ + no Domain, enforced
    by browsers). Value allowlist-charset: cookie/header injection
    (CRLF, '; Domain=...') is rejected, max_age bounded."""
    if (not isinstance(value, str) or not value
            or not re.fullmatch(r"[A-Za-z0-9._~+/=-]+", value)):
        raise PanelError("bad session value")
    if (isinstance(max_age, bool) or not isinstance(max_age, int)
            or max_age <= 0 or max_age > SESSION_MAX_AGE_CAP):
        raise PanelError("bad max_age")
    return (f"__Host-session={value}; Path=/; Max-Age={max_age}; "
            "Secure; HttpOnly; SameSite=Lax")


class SessionStore:
    """Server-side sessions (sweep2 F8).

    * Ids are generated HERE with a CSPRNG (>=128-bit); a caller-
      chosen id is never accepted (fixation by construction).
    * Only sha256(id) is stored; a store leak yields no live ids.
    * Absolute + idle expiry; logout and revoke_all (password
      change) invalidate server-side immediately.
    * Login rotates only the presented replace_sid; it does NOT
      kill the user's other sessions (forced-logout DoS chain).
    * Telegram-session custody gets lease + fencing token like a
      topic claim: an expired holder can be taken over, a stale
      holder cannot release/extend over the new holder.
    Clock injectable for tests; the Worker mirrors this in D1/KV."""

    def __init__(self, *, absolute_ttl=7 * 24 * 3600, idle_ttl=12 * 3600,
                 clock=time.time):
        for name, v in (("absolute_ttl", absolute_ttl),
                        ("idle_ttl", idle_ttl)):
            if isinstance(v, bool) or not isinstance(v, (int, float)) or v <= 0:
                raise PanelError(f"{name} must be > 0")
        self.absolute_ttl = min(absolute_ttl, SESSION_MAX_AGE_CAP)
        self.idle_ttl = idle_ttl
        self._clock = clock
        self._live = {}        # sha256(sid) -> {user, created, seen}
        self._tg_holders = {}  # session_id -> {shard, token, expires}
        self._tg_counter = 0

    @staticmethod
    def _key(sid):
        return hashlib.sha256(sid.encode()).hexdigest()

    def login(self, user, *, replace_sid=None, now=None):
        if not isinstance(user, str) or not user:
            raise PanelError("bad login")
        now = self._clock() if now is None else now
        if replace_sid is not None:
            self.logout(replace_sid)
        sid = secrets.token_urlsafe(32)  # 256-bit CSPRNG, server-chosen
        self._live[self._key(sid)] = {"user": user, "created": now,
                                      "seen": now}
        return sid

    def valid(self, sid, *, now=None):
        if not isinstance(sid, str) or not sid:
            return False
        now = self._clock() if now is None else now
        row = self._live.get(self._key(sid))
        if row is None:
            return False
        if (now - row["created"] > self.absolute_ttl
                or now - row["seen"] > self.idle_ttl):
            del self._live[self._key(sid)]  # expired: revoke on sight
            return False
        row["seen"] = now
        return True

    def user_for(self, sid, *, now=None):
        return (self._live[self._key(sid)]["user"]
                if self.valid(sid, now=now) else None)

    def logout(self, sid):
        if isinstance(sid, str):
            self._live.pop(self._key(sid), None)

    def revoke_all(self, user):
        """Password change / compromise: every session of the user dies."""
        self._live = {k: v for k, v in self._live.items()
                      if v["user"] != user}

    def acquire_telegram_session(self, session_id, shard, *, now=None,
                                 ttl=3600):
        """Returns a fencing token (truthy) or None if a live holder
        exists. Expired custody is takeable; token increments."""
        if not isinstance(session_id, str) or not session_id \
                or not isinstance(shard, str) or not shard:
            raise PanelError("bad telegram session acquire")
        if isinstance(ttl, bool) or not isinstance(ttl, (int, float)) or ttl <= 0:
            raise PanelError("ttl must be > 0")
        now = self._clock() if now is None else now
        holder = self._tg_holders.get(session_id)
        if holder is not None and holder["expires"] > now:
            if holder["shard"] == shard:
                holder["expires"] = now + ttl  # renew own custody
                return holder["token"]
            return None
        self._tg_counter += 1
        self._tg_holders[session_id] = {
            "shard": shard, "token": self._tg_counter,
            "expires": now + ttl}
        return self._tg_counter

    def release_telegram_session(self, session_id, shard, token):
        holder = self._tg_holders.get(session_id)
        if (holder is not None and holder["shard"] == shard
                and holder["token"] == token):
            del self._tg_holders[session_id]
            return True
        return False


def secrets_equal(a, b) -> bool:
    """Constant-time secret comparison (F13); type/length-safe."""
    if not isinstance(a, str) or not isinstance(b, str) or not a or not b:
        return False
    return hmac.compare_digest(a.encode(), b.encode())


class RateLimiter:
    """Per-key fixed-window limiter contract (F13): login/trigger/
    fleet-auth endpoints throttle per IP+account with generic
    errors; the Worker mirrors with CF rate-limit rules/counters.
    Fail-closed on malformed keys/limits."""

    def __init__(self, *, limit, window_seconds, clock=time.time):
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise PanelError("limit must be a positive int")
        if (isinstance(window_seconds, bool)
                or not isinstance(window_seconds, (int, float))
                or window_seconds <= 0):
            raise PanelError("window_seconds must be > 0")
        self.limit, self.window, self._clock = limit, window_seconds, clock
        self._hits = {}

    def allow(self, key, *, now=None) -> bool:
        if not isinstance(key, str) or not key:
            return False
        now = self._clock() if now is None else now
        hits = [t for t in self._hits.get(key, [])
                if now - t < self.window]
        if len(hits) >= self.limit:
            self._hits[key] = hits
            return False
        hits.append(now)
        self._hits[key] = hits
        return True


# ------------------------------------------- web contracts (F9/F10/F11)
def security_headers(*, frame_ancestors="'none'"):
    """Panel/site response headers contract (F9/F10). Panel JS must
    be external (no inline script) so script-src 'self' holds."""
    if frame_ancestors not in ("'none'", "'self'"):
        raise PanelError("frame_ancestors must be 'none' or 'self'")
    return {
        "Content-Security-Policy": (
            "default-src 'self'; script-src 'self'; object-src 'none'; "
            f"base-uri 'none'; frame-ancestors {frame_ancestors}"),
        "X-Frame-Options": "DENY" if frame_ancestors == "'none'"
        else "SAMEORIGIN",
        "Strict-Transport-Security": "max-age=31536000; includeSubDomains",
        "X-Content-Type-Options": "nosniff",
        "Referrer-Policy": "no-referrer",
    }


def check_csrf(*, origin, allowed_origins, sec_fetch_site=None):
    """Cookie-authenticated POST gate (F9): exact Origin allowlist
    (never reflection, never 'null') and/or Sec-Fetch-Site same-site.
    SameSite=None cookies make this mandatory, not optional."""
    if isinstance(allowed_origins, (str, bytes)) or not allowed_origins:
        raise PanelError("allowed_origins required")
    if sec_fetch_site in ("same-origin", "same-site", "none"):
        return True
    if isinstance(origin, str) and origin in set(allowed_origins):
        return True
    raise PanelError("CSRF: origin not allowed")


def cors_headers(*, origin, allowed_origins):
    """Exact-origin CORS (F9): credentials only for the allowlisted
    Pages origin; no reflection, no '*', no 'null', Vary: Origin."""
    if isinstance(allowed_origins, (str, bytes)):
        raise PanelError("allowed_origins must be a collection")
    if not isinstance(origin, str) or origin not in set(allowed_origins):
        return {"Vary": "Origin"}
    return {"Access-Control-Allow-Origin": origin,
            "Access-Control-Allow-Credentials": "true",
            "Vary": "Origin"}


def safe_next_path(next_value, *, default="/"):
    """Post-login redirect target (F9): same-site absolute paths
    only; scheme-relative //evil, backslash, and absolute URLs
    fall back to default (open-redirect guard)."""
    if (not isinstance(next_value, str) or not next_value.startswith("/")
            or next_value.startswith("//") or "\\" in next_value
            or any(ord(c) < 0x20 for c in next_value)):
        return default
    return next_value


def escape_html_text(value) -> str:
    """Telegram captions/filenames/titles are TEXT, never HTML
    (F10): panel/SPA renderers escape or use textContent/{value};
    no innerHTML/{@html} with Telegram-derived strings, ever."""
    if value is None:
        return ""
    return html.escape(str(value), quote=True)


def validate_link_url(url):
    """href/src built from captions/links (F10): https/t.me only;
    javascript:/data:/vbscript: rejected."""
    if not isinstance(url, str):
        raise PanelError("bad link url")
    u = urlparse(url)
    if u.scheme != "https" or not u.hostname or u.username or u.password:
        raise PanelError("link url not allowed")
    return url


def escape_like_pattern(q) -> str:
    """LIKE wildcard escaping (F11): use with ESCAPE '\\' so %/_
    in search text match literally, never enumerate."""
    if not isinstance(q, str):
        raise PanelError("search query must be str")
    return q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


_SEARCH_SORTS = {"old_msg_id", "-old_msg_id", "file_name", "-file_name"}


def validate_search_params(q="", *, limit=50, offset=0, sort="old_msg_id"):
    """Search bounds contract (F11): q length cap, limit/offset
    caps, sort column allowlist (never caller-supplied SQL)."""
    if not isinstance(q, str) or len(q) > 200:
        raise PanelError("search query too long/not str")
    if isinstance(limit, bool) or not isinstance(limit, int) \
            or not 1 <= limit <= 100:
        raise PanelError("limit must be 1..100")
    if isinstance(offset, bool) or not isinstance(offset, int) \
            or not 0 <= offset <= 10000:
        raise PanelError("offset must be 0..10000")
    if sort not in _SEARCH_SORTS:
        raise PanelError("sort not allowlisted")
    return {"q": q, "like": "%" + escape_like_pattern(q) + "%",
            "limit": limit, "offset": offset, "sort": sort}


# --------------------------------------------- bridge sig binding (F15)
def bridge_signature(secret, *, peer, msg_id, exp, dl):
    """v2 bridge sig binds peer+msg+exp+dl (F15): a signed URL for
    one file cannot be replayed with a different peer/dl. Secret is
    caller-supplied from env, never stored/logged here."""
    if not isinstance(secret, (str, bytes)) or not secret:
        raise PanelError("bridge secret required")
    for name, v in (("peer", peer), ("msg_id", msg_id), ("exp", exp)):
        if isinstance(v, bool) or not isinstance(v, int):
            raise PanelError(f"{name} must be int")
    if not isinstance(dl, bool):
        raise PanelError("dl must be bool")
    key = secret.encode() if isinstance(secret, str) else secret
    msg = f"v2:{peer}:{msg_id}:{exp}:{1 if dl else 0}".encode()
    return hmac.new(key, msg, hashlib.sha256).hexdigest()


def verify_bridge_signature(secret, sig, *, peer, msg_id, exp, dl,
                            now=None, max_ttl=2 * 3600):
    now = time.time() if now is None else now
    if not isinstance(sig, str) or not sig:
        return False
    if isinstance(exp, bool) or not isinstance(exp, int):
        return False
    if exp <= now or exp - now > max_ttl:
        return False  # expired, or minted with an over-long TTL
    try:
        expected = bridge_signature(secret, peer=peer, msg_id=msg_id,
                                    exp=exp, dl=dl)
    except PanelError:
        return False
    return hmac.compare_digest(sig, expected)


# ------------------------------------------------- workflow audit (F15)
_UNTRUSTED_EXPR = re.compile(
    r"\$\{\{\s*(github\.event\.|github\.head_ref|inputs\.|"
    r"client_payload)")
_SHA_PIN = re.compile(r"^[0-9a-f]{40}$")


def audit_workflow_yaml(text):
    """Read-only CI/CD audit (Action stays disabled; nothing is run).

    Extended sweep2 F15: the old checker missed, in one YAML,
    pull_request_target without PR-head checkout, job-level write
    permissions, unpinned actions/checkout@main, multiline run: |
    interpolation, curl|bash and printenv -- it flagged only
    persist-credentials. This checker flags all of those shapes.
    It is a lint, not a proof: pin actions by SHA, least-privilege
    top-level permissions, inputs via env: only. Names only."""
    if not isinstance(text, str):
        raise PanelError("workflow text must be str")
    findings = []
    if re.search(r"(?m)^\s*pull_request_target\s*:", text) \
            or "pull_request_target" in text:
        if re.search(r"ref:\s*\$\{\{\s*github\.event\.pull_request\.head",
                     text):
            findings.append(
                "pull_request_target checks out PR head (pwnrequest)")
        else:
            findings.append(
                "pull_request_target trigger (secrets + untrusted PR "
                "context; review or remove)")
    if "workflow_run" in text:
        findings.append("workflow_run trigger (privileged follow-on; review)")
    # run: interpolation, incl. multiline block scalars (run: | / >)
    lines = text.splitlines()
    in_run_block, run_indent = False, 0
    interp = secret_interp = False
    for line in lines:
        stripped = line.strip()
        indent = len(line) - len(line.lstrip())
        m = re.match(r"^-?\s*run:\s*(.*)$", stripped)
        if m:
            rest = m.group(1)
            if _UNTRUSTED_EXPR.search(rest):
                interp = True
            if re.search(r"\$\{\{\s*secrets\.", rest):
                secret_interp = True
            in_run_block = rest in ("|", ">", "|-", ">-", "|+", ">+")
            run_indent = indent
            continue
        if in_run_block:
            if stripped and indent <= run_indent:
                in_run_block = False
            else:
                if _UNTRUSTED_EXPR.search(line):
                    interp = True
                if re.search(r"\$\{\{\s*secrets\.", line):
                    secret_interp = True
    if interp:
        findings.append("untrusted event/input interpolation in run: shell")
    if secret_interp:
        findings.append("secret interpolated in run: shell (use env:)")
    if re.search(r"permissions:\s*write-all", text):
        findings.append("permissions: write-all")
    # any write permission, inline {contents: write} or block form
    for m in re.finditer(r"(?m)^\s*([a-z-]+):\s*write\s*$", text):
        findings.append(f"write permission granted: {m.group(1)}: write")
    for m in re.finditer(r"([a-z-]+):\s*write(?=[,}])", text):
        findings.append(f"write permission granted: {m.group(1)}: write")
    if re.search(r"\bid-token:\s*write\b", text):
        findings.append("id-token: write (OIDC; only if strictly needed)")
    # unpinned actions: uses: owner/repo@ref where ref is not a SHA
    for m in re.finditer(r"(?m)^\s*-?\s*uses:\s*([^\s#]+)", text):
        ref = m.group(1).strip("'\"")
        if ref.startswith("./") or ref.startswith("docker://"):
            continue
        if "@" not in ref:
            findings.append(f"action without ref pin: {ref}")
            continue
        pin = ref.rsplit("@", 1)[1]
        if not _SHA_PIN.match(pin):
            findings.append(
                f"action not pinned by full SHA: {ref} "
                "(tags/branches are mutable)")
    if re.search(r"\b(curl|wget)\b[^\n]*\|\s*(sudo\s+)?(bash|sh|zsh)\b",
                 text) or re.search(r"\b(bash|sh)\s+<\(\s*(curl|wget)\b",
                                    text):
        findings.append("curl/wget piped to shell (unverified code exec)")
    if re.search(r"(?m)^\s*-?\s*(run:\s*)?.*\b(printenv|env\s*\||export\s+-p)\b",
                 text):
        findings.append("environment dump in workflow (secret leakage)")
    if re.search(r"echo[^\n]*\$\{\{\s*secrets\.", text):
        findings.append("secret echoed in run step (log leakage)")
    checkouts = len(re.findall(r"uses:\s*actions/checkout@", text))
    persisted_off = len(re.findall(r"persist-credentials:\s*false", text))
    if checkouts > persisted_off:
        findings.append(
            "checkout persists credentials (set persist-credentials: false)")
    # de-dupe, keep order
    seen, out = set(), []
    for f in findings:
        if f not in seen:
            seen.add(f); out.append(f)
    return out
