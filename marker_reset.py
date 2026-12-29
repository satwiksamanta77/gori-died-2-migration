#!/usr/bin/env python3
"""TEMPORARY marker delete+reset+clean (2026-12-28). Remove after use.
Modes:
  delete --scope pilot|rest   shard0: delete done marker rows (excl.
    skip-6 topic 93448 rows, clean-edited instead) + orphan 123319,
    per slice <=100: pre-verify id/topic/author/marker/cap-hash,
    delete, re-fetch verify gone, Turso reset slice pending.
    Pilot scope = topic_root 139798 only (8 rows).
  clean --shard 0|2  clean-edit captions exact/blank in place:
    shard0: dead placeholder 122637; shard2: dead 122648 + skip-6
    122649-122652 (blank). Source caption fetched live, hash-checked
    against plan, edit parse_mode=None, re-fetch verify exact.
  verify --ids ... / --topic dest --root root
    read-only: targeted ids marker scan + dest topic tail captions
    vs source exact (hashes only in output).
No caption text / titles / file names in logs or artifacts.
"""
import argparse, asyncio, hashlib, json, os, re, sys, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))
PLAN = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                   "marker_reset_plan.json")))
# row: [new, dest_topic, root, old, status, worker, slot, cap16, src16]
SKIP_ROOTS = {1, 37758, 37761, 93448, 105647, 141377}
DEAD = {122637, 122648}
ORPHAN = 123319
MARKER_RE = re.compile(r"\[gori:v1:[0-9a-f]+\]")

def sha16(s): return hashlib.sha256((s or "").encode()).hexdigest()[:16]
def log(**kw): print(json.dumps(kw), flush=True)

def topic_of(msg):
    rt = getattr(msg, "reply_to", None)
    for attr in ("reply_to_top_id", "reply_to_msg_id"):
        v = getattr(rt, attr, None)
        if isinstance(v, int) and v > 0:
            return v
    return 1

async def connect():
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    client = TelegramClient(StringSession(os.environ["TELEGRAM_SESSION"]),
                            int(os.environ["TELEGRAM_API_ID"]),
                            os.environ["TELEGRAM_API_HASH"],
                            flood_sleep_threshold=0, request_retries=0,
                            connection_retries=1, retry_delay=1)
    await client.connect()
    if not await client.is_user_authorized():
        raise RuntimeError("session not authorized")
    return client

async def flood_retry(coro_fn, label):
    for attempt in range(8):
        try:
            return await coro_fn()
        except Exception as e:
            secs = getattr(e, "seconds", None)
            if secs is None or attempt == 7:
                raise
            log(event="floodwait", label=label, seconds=int(secs))
            await asyncio.sleep(min(int(secs) + 2, 900))

async def get_msgs(client, chat, ids):
    msgs = await flood_retry(lambda: client.get_messages(chat, ids=ids), "get")
    if not isinstance(msgs, list):
        msgs = [msgs]
    return {m.id: m for m in msgs if m is not None and getattr(m, "id", None)}

def turso():
    from gori_deploy.turso_ledger import TursoClient
    return TursoClient()

def reset_slice(client_db, rows):
    """rows: plan rows verified gone. One txn, epoch asserted."""
    expected = os.environ.get("EXPECTED_DB_EPOCH", "").strip()
    if not expected:
        raise RuntimeError("EXPECTED_DB_EPOCH missing")
    now = time.time()
    def unit(s):
        epoch = s.execute("SELECT value FROM meta WHERE key='db_epoch'").one()
        if not epoch or epoch["value"] != expected:
            raise RuntimeError("epoch mismatch, abort reset")
        reset = already = 0
        roots = set()
        for r in rows:
            new, dest, root, old = r[0], r[1], r[2], r[3]
            if new == ORPHAN:
                continue
            cur = s.execute(
                "SELECT status,new_msg_id FROM uploads WHERE topic_root=? AND old_msg_id=?",
                (root, old)).one()
            if cur is None:
                raise RuntimeError(f"ledger row missing {root}/{old}")
            if cur["status"] == "pending" and cur["new_msg_id"] is None:
                already += 1; roots.add(root); continue
            if cur["status"] != "done" or cur["new_msg_id"] != new:
                raise RuntimeError(
                    f"ledger mismatch {root}/{old} status={cur['status']} new={cur['new_msg_id']} expected done/{new}")
            u = s.execute(
                "UPDATE uploads SET status='pending', new_msg_id=NULL, attempts=0,"
                " placeholder=0, park_reason='marker_reset_2026-12-28', retry_after=NULL,"
                " worker_id=NULL, slot_batch_id=NULL, slot_shard=NULL, slot_created_at=NULL,"
                " fencing_token=0, updated_at=? WHERE topic_root=? AND old_msg_id=?"
                " AND status='done' AND new_msg_id=?",
                (now, root, old, new), idempotent=True)
            if u.rows_written != 1:
                raise RuntimeError(f"reset update rows={u.rows_written} {root}/{old}")
            reset += 1; roots.add(root)
        for root in roots:
            s.execute(
                "UPDATE topics SET done=(SELECT COUNT(*) FROM uploads WHERE topic_root=? AND status='done'),"
                " dead=(SELECT COUNT(*) FROM uploads WHERE topic_root=? AND status='dead')"
                " WHERE old_root=?", (root, root, root), idempotent=True)
            head_row = s.execute(
                "SELECT MIN(x) AS h FROM ("
                " SELECT MIN(old_msg_id) AS x FROM uploads WHERE topic_root=? AND status IN ('intent','sent_unverified','parked','pending','failed')"
                " UNION ALL SELECT MIN(m.old_msg_id) FROM source_manifest m WHERE m.topic_root=?"
                " AND NOT EXISTS (SELECT 1 FROM uploads u WHERE u.topic_root=m.topic_root AND u.old_msg_id=m.old_msg_id AND u.status IN ('done','dead','skipped')))",
                (root, root)).one()
            head = head_row["h"] if head_row else None
            if head is not None:
                prefix = s.execute(
                    "SELECT COALESCE(MAX(old_msg_id),0) AS p FROM uploads WHERE topic_root=? AND old_msg_id<? AND status IN ('done','dead','skipped')",
                    (root, head)).one()["p"]
                s.execute("UPDATE topics SET cursor=MIN(COALESCE(cursor,0),?) WHERE old_root=?",
                          (prefix, root), idempotent=True)
        return {"reset": reset, "already": already, "roots": sorted(roots)}
    return client_db.run_transaction(unit)

async def do_delete(scope):
    rows = [r for r in PLAN if (r[4] == "done" and r[2] not in SKIP_ROOTS)
            or r[0] == ORPHAN]
    if scope.startswith("slot"):
        shard=int(scope[4:])
        rows=[r for r in rows if r[6]==shard]
    elif scope == "pilot":
        rows = [r for r in rows if r[2] == 139798]
    elif scope == "rest":
        rows = [r for r in rows if r[2] != 139798]
    rows.sort(key=lambda r: r[0])
    log(event="delete_start", scope=scope, total=len(rows))
    client = await connect()
    dest = int(os.environ["NEW_CHAT_ID"])
    me = await client.get_me()
    db = turso()
    done_ids, skipped = [], []
    try:
        for i in range(0, len(rows), 100):
            sl = rows[i:i + 100]
            ids = [r[0] for r in sl]
            found = await get_msgs(client, dest, ids)
            to_delete, already_gone = [], []
            for r in sl:
                m = found.get(r[0])
                if m is None:
                    already_gone.append(r); continue
                cap = m.message or ""
                problems = []
                if topic_of(m) != r[1]: problems.append(f"topic {topic_of(m)}!={r[1]}")
                if not (getattr(m, "sender_id", None) in (me.id, dest)
                        or getattr(m, "out", False)):
                    problems.append("author_mismatch")
                    log(event="author_diag", id=r[0],
                        sender_hash=sha16(str(getattr(m,"sender_id",None))),
                        me_hash=sha16(str(me.id)), out=bool(getattr(m,"out",False)),
                        from_type=type(getattr(m,"from_id",None)).__name__)
                if not MARKER_RE.search(cap): problems.append("no_marker")
                if sha16(cap) != r[7]: problems.append("cap_hash_changed")
                if problems:
                    skipped.append({"id": r[0], "problems": problems})
                    log(event="skip_row", id=r[0], problems=problems)
                else:
                    to_delete.append(r)
            if to_delete:
                dids = [r[0] for r in to_delete]
                await flood_retry(lambda: client.delete_messages(dest, dids), "delete")
                after = await get_msgs(client, dest, dids)
                still = [x for x in dids if x in after]
                if still:
                    raise RuntimeError(f"still present after delete: {still[:10]}")
            gone_rows = to_delete + already_gone
            # Only reset rows we verified gone AND (deleted by us or
            # already gone with ledger still done/pending). Skipped
            # rows are NOT reset.
            res = reset_slice(db, gone_rows) if gone_rows else {"reset": 0, "already": 0}
            done_ids.extend(r[0] for r in gone_rows)
            log(event="slice_done", upto=i + len(sl), deleted=len(to_delete),
                already_gone=len(already_gone), skipped=len(skipped), **res)
            with open("marker_reset_checkpoint.json", "w") as f:
                json.dump({"scope": scope, "gone_ids": done_ids, "skipped": skipped}, f)
    finally:
        await client.disconnect()
    log(event="delete_complete", scope=scope, gone=len(done_ids), skipped=skipped)
    if skipped:
        return 2
    return 0

async def do_clean(shard):
    targets = [122637] if shard == 0 else [122648, 122649, 122650, 122651, 122652]
    rows = {r[0]: r for r in PLAN}
    client = await connect()
    dest = int(os.environ["NEW_CHAT_ID"]); src = int(os.environ["OLD_CHAT_ID"])
    me = await client.get_me()
    out = []
    try:
        for tid in targets:
            r = rows[tid]
            dm = (await get_msgs(client, dest, [tid])).get(tid)
            if dm is None:
                raise RuntimeError(f"dest {tid} missing")
            if not (getattr(dm, "sender_id", None) in (me.id, dest)
                    or getattr(dm, "out", False)):
                raise RuntimeError(f"dest {tid} author mismatch shard{shard}")
            if topic_of(dm) != r[1]:
                raise RuntimeError(f"dest {tid} topic mismatch")
            sm = (await get_msgs(client, src, [r[3]])).get(r[3])
            if sm is None:
                raise RuntimeError(f"source {r[3]} missing")
            exact = sm.message or ""
            if sha16(exact) != r[8]:
                raise RuntimeError(f"source caption hash changed for {tid}")
            if (dm.message or "") != exact:
                await flood_retry(
                    lambda: client.edit_message(dest, tid, text=exact, parse_mode=None),
                    "edit")
            after = (await get_msgs(client, dest, [tid])).get(tid)
            ok = after is not None and (after.message or "") == exact \
                and not MARKER_RE.search(after.message or "")
            out.append({"id": tid, "exact_len": len(exact), "blank": exact == "", "ok": ok})
            log(event="cleaned", id=tid, exact_len=len(exact), blank=exact == "", ok=ok)
            if not ok:
                raise RuntimeError(f"clean verify failed {tid}")
    finally:
        await client.disconnect()
    with open("marker_clean_checkpoint.json", "w") as f:
        json.dump(out, f)
    return 0

async def do_verify(ids, dest_topic, root):
    client = await connect()
    dest = int(os.environ["NEW_CHAT_ID"]); src = int(os.environ["OLD_CHAT_ID"])
    try:
        if ids:
            found = {}
            for i in range(0, len(ids), 100):
                found.update(await get_msgs(client, dest, ids[i:i+100]))
            marker = [i for i, m in found.items() if MARKER_RE.search(m.message or "")]
            log(event="verify_ids", requested=len(ids), present=len(found),
                marker_present=sorted(marker))
            with open("marker_verify.json", "w") as f:
                json.dump({"requested": ids, "present": sorted(found),
                           "marker_present": sorted(marker)}, f)
            return 0 if not marker else 2
        # topic tail vs ledger done rows for root (Turso read)
        db = turso()
        rows = db.execute(
            "SELECT old_msg_id,new_msg_id,status FROM uploads WHERE topic_root=? AND status='done' ORDER BY old_msg_id",
            (root,)).rows
        new_ids = [r["new_msg_id"] for r in rows if r["new_msg_id"]]
        found = await get_msgs(client, dest, new_ids)
        src_found = await get_msgs(client, src, [r["old_msg_id"] for r in rows])
        bad = []
        for r in rows:
            dm = found.get(r["new_msg_id"]); sm = src_found.get(r["old_msg_id"])
            if dm is None or sm is None:
                bad.append({"old": r["old_msg_id"], "new": r["new_msg_id"], "why": "missing"})
            elif (dm.message or "") != (sm.message or ""):
                bad.append({"old": r["old_msg_id"], "new": r["new_msg_id"], "why": "caption_not_exact",
                            "dest_len": len(dm.message or ""), "src_len": len(sm.message or "")})
            elif topic_of(dm) != dest_topic:
                bad.append({"old": r["old_msg_id"], "new": r["new_msg_id"], "why": "wrong_topic"})
        marker = [i for i, m in found.items() if MARKER_RE.search(m.message or "")]
        log(event="verify_topic", root=root, dest_topic=dest_topic, done=len(rows),
            present=len(found), marker=sorted(marker), bad=bad)
        with open("marker_verify.json", "w") as f:
            json.dump({"root": root, "dest_topic": dest_topic, "done": len(rows),
                       "present": len(found), "marker": sorted(marker), "bad": bad,
                       "new_ids": new_ids}, f)
        return 0 if not bad and not marker else 2
    finally:
        await client.disconnect()



async def do_diag(dest_id, src_id):
    client = await connect()
    dest=int(os.environ["NEW_CHAT_ID"]); src=int(os.environ["OLD_CHAT_ID"])
    try:
        dm=(await get_msgs(client,dest,[dest_id])).get(dest_id)
        sm=(await get_msgs(client,src,[src_id])).get(src_id)
        dc=dm.message or "" if dm else None
        sc=sm.message or "" if sm else None
        diff=None
        if dc is not None and sc is not None:
            for i,(a,b) in enumerate(zip(dc,sc)):
                if a!=b: diff=i; break
            else: diff=min(len(dc),len(sc)) if len(dc)!=len(sc) else None
        log(event="diag",dest_id=dest_id,src_id=src_id,
            dest_len=len(dc) if dc is not None else None,
            src_len=len(sc) if sc is not None else None,
            dest_hash=sha16(dc or ""),src_hash=sha16(sc or ""),
            first_diff=diff,
            dest_entities=[type(e).__name__ for e in (getattr(dm,"entities",None) or [])][:20],
            src_entities=[type(e).__name__ for e in (getattr(sm,"entities",None) or [])][:20],
            dest_topic=topic_of(dm) if dm else None,
            dest_out=bool(getattr(dm,"out",False)) if dm else None)
        # try clean edit and report error type only
        try:
            await client.edit_message(dest,dest_id,text=sc,parse_mode=None)
            log(event="diag_edit",ok=True)
        except Exception as e:
            log(event="diag_edit",ok=False,error=type(e).__name__,msg=str(e)[:200])
        after=(await get_msgs(client,dest,[dest_id])).get(dest_id)
        ac=after.message or "" if after else None
        log(event="diag_after",len=len(ac) if ac is not None else None,
            hash=sha16(ac or ""),exact=(ac==sc))
    finally:
        await client.disconnect()
    return 0

def do_backup():
    """Export all non-FTS tables to backup/ (workflow encrypts it)."""
    import datetime
    db = turso()
    os.makedirs("backup", exist_ok=True)
    schema = db.execute("SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name").rows
    json.dump(schema, open("backup/schema.json","w"), indent=1)
    skip = ("topics_fts","uploads_fts","sqlite_stat")
    tables = [r["name"] for r in schema if r["type"]=="table" and not r["name"].startswith(skip)]
    manifest = {"exported_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                "excluded_derived":[r["name"] for r in schema if r["type"]=="table" and r["name"].startswith(skip)],
                "tables":{}}
    for t in tables:
        cols = db.execute(f"PRAGMA table_info({t})").rows
        colnames=[c["name"] for c in cols]
        pk=[c["name"] for c in sorted([c for c in cols if c["pk"]],key=lambda c:c["pk"])] or ["rowid"]
        total=db.execute(f"SELECT COUNT(*) n FROM {t}").one()["n"]
        rows=[]; last=None
        while True:
            sel="rowid AS __rowid, *" if pk==["rowid"] else "*"
            where=""; args=()
            if last is not None:
                if len(pk)==1: where=f" WHERE {pk[0]}>?"; args=(last[0],)
                else: where=f" WHERE ({','.join(pk)})>({','.join('?'*len(pk))})"; args=tuple(last)
            batch=db.execute(f"SELECT {sel} FROM {t}{where} ORDER BY {','.join(pk)} LIMIT 2000",args).rows
            if not batch: break
            rows.extend(batch); last=[batch[-1][x if x!="rowid" else "__rowid"] for x in pk]
            if len(batch)<2000: break
        assert len(rows)==total,(t,len(rows),total)
        path=f"backup/{t}.json"
        json.dump({"columns":colnames,"pk":pk,"rows":rows},open(path,"w"))
        manifest["tables"][t]={"rows":total,"sha256":hashlib.sha256(open(path,"rb").read()).hexdigest(),
                               "bytes":os.path.getsize(path),"pk":pk}
        log(event="backup_table",table=t,rows=total)
    json.dump(manifest,open("backup/manifest.json","w"),indent=1)
    log(event="backup_complete",tables=len(tables))
    return 0

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["delete", "clean", "verify", "backup", "diag"])
    ap.add_argument("--scope", default="rest")
    ap.add_argument("--shard", type=int, default=0)
    ap.add_argument("--ids", default="")
    ap.add_argument("--dest-topic", type=int, default=0)
    ap.add_argument("--root", type=int, default=0)
    a = ap.parse_args()
    if os.environ.get("GORI_MARKER_RESET_CONFIRM") != "MARKER-RESET-2026-12-28":
        print("confirm env missing"); return 4
    if a.mode == "diag":
        return asyncio.run(do_diag(a.dest_topic, a.root))
    if a.mode == "backup":
        return do_backup()
    if a.mode == "delete":
        return asyncio.run(do_delete(a.scope))
    if a.mode == "clean":
        return asyncio.run(do_clean(a.shard))
    ids = [int(x) for x in a.ids.split(",") if x.strip()]
    if a.ids == "all":
        ids = [r[0] for r in PLAN]
    return asyncio.run(do_verify(ids, a.dest_topic, a.root))

if __name__ == "__main__":
    sys.exit(main())
