"""AIMD flood controller (Gemini speed rollout, 2026-12-23).

Telegram FloodWait is per-method-family in practice: GetFile parts,
Save(Big)FilePart parts, SendMedia, editMessage and search/history
reads flood independently, so one global backoff either over-throttles
healthy legs or under-throttles the flooded one. Buckets:

  getfile   parallel download parts   -> concurrency cap (AIMD)
  savepart  parallel upload parts     -> concurrency cap (AIMD)
  send      SendMedia/SendMessage/bot -> commit pace seconds (AIMD)
  edit      editMessage (slot edit)   -> pace tracked for reporting;
                                         the slot engine owns its own
                                         flood sleep/park policy
  search    search/history reads      -> counts only (verify path
                                         already sleeps + retries)

AIMD shape: on a flood in a bucket, concurrency halves (floor 1) /
pace doubles (cap ``max_pace_seconds``). Recovery is additive and
flood-free only: every ``recover_after`` consecutive successes in a
concurrency bucket raises its cap by 1 (ceiling ``max_connections``);
every successful send lowers pace by ``pace_recover_step`` toward --
never below -- ``base_pace_seconds``. A flood resets the success
streak, so recovery can never run through a flood.

This controller never sleeps and never retries: ``flood_sleep_
threshold=0`` stays on the Telethon client and the engine/adapter
own FloodWait policy exactly as before. It only sizes the NEXT
attempt's parallelism/pace. Thread-safe: the prefetch worker records
getfile/savepart outcomes while the main thread records send.
"""
from __future__ import annotations

import threading

BUCKETS = ("getfile", "savepart", "send", "edit", "search")
_CONCURRENCY_BUCKETS = ("getfile", "savepart")
_PACE_BUCKETS = ("send", "edit")


class FloodController:
    def __init__(self, max_connections=4, base_pace_seconds=3.2,
                 max_pace_seconds=60.0, recover_after=8,
                 pace_recover_step=0.2):
        if isinstance(max_connections, bool) \
                or not isinstance(max_connections, int) \
                or not 1 <= max_connections <= 8:
            raise ValueError("max_connections must be an int 1..8")
        for name, v in (("base_pace_seconds", base_pace_seconds),
                        ("max_pace_seconds", max_pace_seconds),
                        ("pace_recover_step", pace_recover_step)):
            if isinstance(v, bool) or not isinstance(v, (int, float)) \
                    or v != v or v in (float("inf"), float("-inf")) \
                    or v < 0:
                raise ValueError(f"{name} must be finite >= 0")
        if max_pace_seconds < base_pace_seconds:
            raise ValueError("max_pace_seconds must be >= base pace")
        if isinstance(recover_after, bool) \
                or not isinstance(recover_after, int) or recover_after < 1:
            raise ValueError("recover_after must be a positive int")
        self.max_connections = max_connections
        self.base_pace_seconds = float(base_pace_seconds)
        self.max_pace_seconds = float(max_pace_seconds)
        self.recover_after = recover_after
        self.pace_recover_step = float(pace_recover_step)
        self._lock = threading.Lock()
        self._state = {b: {"cap": max_connections,
                           "pace": float(base_pace_seconds),
                           "streak": 0, "floods": 0,
                           "flood_seconds": 0.0, "successes": 0}
                       for b in BUCKETS}

    @staticmethod
    def _bucket(bucket):
        if bucket not in BUCKETS:
            raise ValueError(f"unknown flood bucket {bucket!r} "
                             f"(want one of {BUCKETS})")
        return bucket

    def on_flood(self, bucket, seconds=0.0):
        """Multiplicative decrease for exactly this bucket."""
        self._bucket(bucket)
        try:
            seconds = max(0.0, float(seconds or 0.0))
        except (TypeError, ValueError):
            seconds = 0.0
        with self._lock:
            st = self._state[bucket]
            st["floods"] += 1
            st["flood_seconds"] += seconds
            st["streak"] = 0
            if bucket in _CONCURRENCY_BUCKETS:
                st["cap"] = max(1, st["cap"] // 2)
            if bucket in _PACE_BUCKETS:
                st["pace"] = min(self.max_pace_seconds,
                                 max(st["pace"] * 2.0,
                                     st["pace"] + self.base_pace_seconds))
            return dict(st)

    def on_success(self, bucket):
        """Additive recovery, flood-free successes only."""
        self._bucket(bucket)
        with self._lock:
            st = self._state[bucket]
            st["successes"] += 1
            st["streak"] += 1
            if bucket in _CONCURRENCY_BUCKETS \
                    and st["streak"] >= self.recover_after:
                st["streak"] = 0
                st["cap"] = min(self.max_connections, st["cap"] + 1)
            if bucket in _PACE_BUCKETS:
                st["pace"] = max(self.base_pace_seconds,
                                 st["pace"] - self.pace_recover_step)
            return dict(st)

    def cap(self, bucket):
        """Current concurrency cap for getfile/savepart (1..max)."""
        self._bucket(bucket)
        with self._lock:
            return self._state[bucket]["cap"]

    def pace(self, bucket="send"):
        """Current commit pace seconds for send/edit (>= base)."""
        self._bucket(bucket)
        with self._lock:
            return self._state[bucket]["pace"]

    def snapshot(self):
        """JSON-safe per-bucket state for the timing log line."""
        with self._lock:
            return {b: {"cap": st["cap"],
                        "pace_s": round(st["pace"], 3),
                        "floods": st["floods"],
                        "flood_seconds": round(st["flood_seconds"], 3),
                        "successes": st["successes"]}
                    for b, st in self._state.items()}
