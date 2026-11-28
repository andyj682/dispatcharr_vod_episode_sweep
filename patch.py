"""
Scheduled, watchlist-driven VOD episode sweep for current Dispatcharr.

Problem (recap)
---------------
Dispatcharr materialises VOD episode streams lazily and PER-RELATION (per
provider AND per category), 24h-gated, and only for the one relation a client
browses via XC `get_series_info`. `get_series` advertises just the highest-
priority relation per series, so an incremental client (e.g. an Emby .strm
generator) that syncs on `last_modified` only ever refreshes that top relation.
A new episode that first appears on a *different* relation (a second provider, or
the same provider's separate "... 4K" category) is therefore never fetched, so
it never materialises and never shows up over XC. Nothing on the Dispatcharr
side refreshes episodes on a schedule.

Fix
---
Keep a **watchlist** of the series a client actually syncs, and once a day
refresh ALL relations of each watched series:

    batch_refresh_series_episodes.delay(account_id, series_ids=[...])   # per XC account

`series_ids` forces every one of that account's relations for the series and
bypasses the 24h gate, so the whole candidate set is warmed across providers and
categories. Since 1.2.0 a run refreshes only what is DUE -- new and carried-over
work, airing shows, provider-changed shows and a rotating slice of the rest
(see "Tiered refresh" below). Because that refresh also bumps each relation's `updated_at` (the
value XC surfaces as `last_modified`), the client's normal incremental sync then
notices the series and re-pulls the newly-materialised episodes.

Watchlist by observation
------------------------
The plugin wraps `xc_get_series_info` (the call a client makes per series it
syncs) and records the resolved Series PK into a durable `CoreSettings` row. This
is self-seeding (a client can't emit episodes without calling get_series_info at
least once) and self-sustaining (the daily refresh bumps last_modified, so the
client keeps calling get_series_info, which keeps re-observing). A generous TTL
ages out only series that are genuinely no longer synced.

Triggering -- two paths, deduped by a shared daily claim
--------------------------------------------------------
Dispatcharr's **default** Celery worker is a prefork pool whose consumer (main
process) never imports plugins, so a plugin `@shared_task` dispatched there is
rejected as "Received unregistered task". But the **threads-pool `dvr` worker**
imports plugins in its single (consumer) process, so it CAN run a plugin task.
So the sweep has two triggers, and whichever fires first each day wins (a shared
Redis `SET NX vodsweep:daily:<date>` claim makes the other a no-op):

  1. **Scheduled (primary):** a beat `PeriodicTask` runs the plugin `@shared_task`
     `run_sweep` at the configured hour, ROUTED TO THE `dvr` QUEUE (the only
     worker that can run it). This fires on a fixed daily timer -- independent of
     client traffic -- so it can run BEFORE the client's daily sync, which means
     new episodes surface in ONE sync instead of two. Disable via the
     "Auto-run daily sweep" setting.
  2. **Opportunistic tick (fallback):** the observation hook, on the first
     `get_series_info` at/after the hour each day, claims the day and runs the
     sweep in a background thread. Covers the case where beat/the dvr worker is
     unavailable (fails safe to the older, traffic-triggered behaviour).

Either path calls `run_sweep_impl()`, which only ever enqueues the CORE task
`batch_refresh_series_episodes` (registered on the default worker) -- so the
actual provider work always runs normally in Celery regardless of which worker
triggered it.

Everything is fail-open: observation and both triggers never affect the XC
response, and any failure leaves native behaviour untouched.

Signature-agnostic wrapper
--------------------------
"Fail-open" covers what happens *inside* the wrapper and is useless for what
happens *before it is entered*. A parameter added to core's `xc_get_series_info`
would raise `TypeError` while binding arguments -- ahead of the `_ACTIVE` guard
and the internal `try` -- and the XC router does not catch it, so an upstream
signature change would mean HTTP 500 on every series request rather than a quiet
loss of function. The wrapper therefore accepts `*args, **kwargs` and forwards
them at every call of the original, and logs once if it ever sees any.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time

logger = logging.getLogger("plugins.dispatcharr_vod_episode_sweep")

# Dispatcharr's LOGGING dictConfig names the loggers it manages (`apps`,
# `celery`, `core.*`, `django.geventpool`, root) and gives each its own handler
# with propagate=False. `plugins.*` is NOT among them, so a plugin logger has no
# handler, no level, and inherits root's EFFECTIVE level. That is fine in uWSGI
# (root at INFO), but Celery's prefork pool reconfigures root in each forked
# child and leaves it at WARNING -- which discards every plugin `logger.info()`
# at the logger, before any handler sees it, making a working plugin look
# identical to an absent one. Adopting `apps`'s level fixes that while still
# honouring DISPATCHARR_LOG_LEVEL; the NOTSET guard leaves an operator (or a
# test) that deliberately set a level in control.
if logger.level == logging.NOTSET:
    logger.setLevel(logging.getLogger("apps").getEffectiveLevel() or logging.INFO)

try:
    from celery import shared_task
except Exception:  # pragma: no cover - celery is always present at runtime
    def shared_task(*dargs, **dkwargs):
        def deco(fn):
            return fn
        if len(dargs) == 1 and callable(dargs[0]) and not dkwargs:
            return dargs[0]
        return deco


# --------------------------------------------------------------------------- #
# Constants / tunables
# --------------------------------------------------------------------------- #

# Must match the installed plugin folder name.
PLUGIN_KEY = "dispatcharr_vod_episode_sweep"

# Durable watchlist storage (its own CoreSettings row).
WATCHLIST_CORE_KEY = "dispatcharr_vod_episode_sweep_watchlist"
WATCHLIST_CORE_NAME = "Dispatcharr VOD Episode Sweep - watchlist"

# Beat PeriodicTask name + the plugin task's explicit registered name. The task
# is routed to a queue whose worker actually loads plugins (see DEFAULT_SCHEDULE_
# QUEUE) -- the prefork default worker's consumer would reject it as unregistered.
SWEEP_PERIODIC_NAME = "dispatcharr_vod_episode_sweep"
SWEEP_TASK_PATH = "dispatcharr_vod_episode_sweep.run_sweep"
# Auto-retry chain. Dispatched with a countdown to the SAME plugin-capable
# queue as the sweep task -- the prefork default worker's consumer rejects
# plugin task names outright.
RETRY_TASK_PATH = "dispatcharr_vod_episode_sweep.run_retry"
# Dispatcharr's threads-pool worker (single process => its consumer imports
# plugins via worker_process_init, so it can run a plugin @shared_task).
DEFAULT_SCHEDULE_QUEUE = "dvr"

DEFAULT_SWEEP_HOUR = 3          # earliest local hour (system TZ) for the daily sweep
DEFAULT_TTL_DAYS = 30           # drop a watched series after this long unseen

# Throttle: split each account's watched series into chunks and space the chunk
# tasks out (Celery countdown) so provider get_series_info calls don't burst.
DEFAULT_BATCH_SIZE = 20         # series per background refresh task (0 = one/account)
DEFAULT_SPACING_SECONDS = 15.0  # delay added between successive chunk tasks (0 = none)

# Auto-retry: after a sweep, re-attempt whatever is STILL stale, a bounded
# number of times. Worth doing because provider failures are independent, so
# each pass clears most of what the last one missed; a pass with nothing stale
# does nothing and ends the chain.
DEFAULT_AUTO_RETRY = True
# 1.2.0: the chain retries until nothing is stale or it gives up on what is
# left, so this is a daily CAP, not a fixed count. Tiering made each day's
# work small enough that a provider failing half its calls at random still
# clears in ~8 cheap passes.
DEFAULT_RETRY_PASSES = 12
MAX_RETRY_PASSES = 24           # hard ceiling, whatever the setting says
# A pass must not audit staleness until the previous pass's tasks have actually
# RUN, not merely been dispatched -- they carry countdowns up to spread_seconds.
# This is the margin added on top of that spread before the next pass fires.
RETRY_SETTLE_SECONDS = 300
# Per-account give-up, so one dead provider doesn't hold the chain open all day
# (other accounts keep going):
#   * unreachable at pre-flight this many passes in a row. Retries of a down
#     account are spaced by a growing backoff (30, then 60 minutes), so it is
#     given up only after ~90 minutes of outage, not three quick passes.
#   * or this many passes in a row clearing under LOW_PROGRESS_SHARE of what
#     was sent: logins work but episode lookups fail (2026-10-27: every
#     get_series_info a 502 while the pre-flight's login passed). Two in a row,
#     because one pass can read low just by auditing before its tasks ran.
UNREACHABLE_STRIKES_TO_GIVE_UP = 3
UNREACHABLE_BACKOFF_SECONDS = 1800
LOW_PROGRESS_SHARE = 0.10
LOW_PROGRESS_PASSES = 2
# A chain belongs to one sweep; never let one run into the next day's.
CHAIN_MAX_AGE_SECONDS = 20 * 3600

# A watched relation not episode-refreshed in this long is flagged as stale
# (likely a provider error last cycle). Sized just over the daily cadence.
STALE_HOURS = 25

# Hard ceiling for the status action's message. The result appears in a toast
# notification that silently shows only so much: measured live, ~420
# characters showed in full and ~435 were cut mid-line (nothing in Dispatcharr
# shortens the text itself, so the limit is the toast's size, and blank lines
# cost space too). An earlier 700 here was never measured and did not protect
# anything. Stay inside it, and order the message so anything lost is the
# least important part.
STATUS_MAX_CHARS = 400

# In-process: skip re-recording the same series to the DB more than once per
# this window (bounds writes during a client's burst of get_series_info calls).
OBSERVE_DEDUPE_SECONDS = 3600.0

CONFIG_TTL_SECONDS = 5.0        # in-process cache of the plugin settings read
MAX_WATCHLIST = 20000           # defensive cap on watchlist size

# Daily-tick coordination (cross-worker) key.
DAILY_PREFIX = "vodsweep:daily:"
DAILY_KEY_TTL = 129600          # 36h, so the day-key self-expires

# One sweep or manual retry at a time, cluster-wide (1.2.1). On Dispatcharr
# 0.34 a button that outlasts the UI's wait shows a timeout while the work
# carries on in the background; clicking again must not start a second run.
# The TTL only matters if a worker dies holding the lock.
RUN_LOCK_KEY = "vodsweep:run"
RUN_LOCK_TTL = 1800
RUN_LOCK_BUSY = "another sweep or retry is still running"

# Public, read-only contract for other plugins (1.3.0): which watched series
# each sweep found airing or about to air. Bump only for a change a reader
# must handle; see README "For other plugins".
AIRING_CONTRACT_VERSION = 1

# --- Tiered refresh (1.2.0) -------------------------------------------------
# Most watched shows are not airing, so refreshing every relation every day
# spends nearly all of the provider budget on shows that cannot have changed.
# Each run instead refreshes what is DUE: new and carried-over work, shows that
# are airing ("hot"), shows a provider says it changed ("promoted"), and a
# rotating slice of everything else ("cold"). See "Tiered refresh" below.
DEFAULT_TIERED = True
DEFAULT_HOT_AIRED_DAYS = 10     # hot for this long after an episode airs
HOT_UPCOMING_DAYS = 3           # ...and from this long before the next one
DEFAULT_FALLBACK_HOT_DAYS = 14  # stored-date window when TMDB has nothing usable
DEFAULT_ROTATION_DAYS = 7       # every cold show is refreshed at least this often
OVERDUE_SLACK_DAYS = 2          # a cold show this far past its rotation is due anyway
DEFAULT_PROVIDER_PROMOTION = True
# A provider stamping most of its listing at once is noise, not news: ignore its
# change dates for the run rather than promote everything it carries.
PROMOTION_NOISE_SHARE = 0.25
PROMOTION_NOISE_MIN = 20
# The provider's own XC `last_modified`, as Dispatcharr's catalog refresh stored
# it on the relation. Read as a JSON key transform so the rest of the (large)
# custom_properties blob never leaves the database.
PROVIDER_LM_FIELD = "custom_properties__basic_data__last_modified"
# Dispatch / retry priority: new, carried over from an earlier run, hot,
# promoted, cold.
TIER_RANK = {"n": 0, "r": 1, "h": 2, "p": 3, "c": 4}

# --- Watchlist expiry (1.2.0) -----------------------------------------------
# A show is dropped only when the client was given reasons to re-sync it and
# ignored them, not merely because time passed: with tiering, an old show is
# bumped weekly at best, and only when its top provider answers. See
# "Watchlist expiry" below.
CHANCE_GRACE_SECONDS = 2 * 86400  # time the client gets to react to a bump
CHANCES_TO_EXPIRE = 3             # ignored bumps before a show may expire
EXPIRY_CEILING_DAYS = 120         # unseen this long expires regardless
MAX_PENDING_NEW = 5000            # cap on the "new to the watchlist" queue

# --- TMDB (1.2.0) -----------------------------------------------------------
TMDB_CORE_KEY = "dispatcharr_vod_episode_sweep_tmdb"
TMDB_CORE_NAME = "Dispatcharr VOD Episode Sweep - TMDB cache"
TMDB_TASK_PATH = "dispatcharr_vod_episode_sweep.run_tmdb_refresh"
TMDB_API_BASE = "https://api.themoviedb.org/3"
TMDB_BATCH = 200                # lookups per task run (the task re-queues itself)
TMDB_DAILY_CAP = 1500           # lookups per day, all runs together
TMDB_SPACING_SECONDS = 0.3      # between lookups; far under TMDB's rate limit
TMDB_TIMEOUT_SECONDS = 10
TMDB_SAVE_EVERY = 25            # persist the cache every N lookups
TMDB_FIRST_DELAY_SECONDS = 60   # after a sweep's dispatch, so it never delays it

# --------------------------------------------------------------------------- #
# Module state
# --------------------------------------------------------------------------- #

_ACTIVE = False
_orig_xc_get_series_info = None
_PATCH_TAG = "_vodsweep_patched"

# One-shot flag for the signature-drift sensor (see _log_unexpected_args_once).
_extra_args_logged = False

_pid_logged = set()

# What core's XC series_id means on this release; see _xc_series_id_mode.
_series_id_mode = None

# One-shot flag: the pre-flight hit a code-level error (see _provider_reachable).
_probe_code_error_logged = False

_observe_lock = threading.Lock()
_recent_observed = {}           # series_id-input -> monotonic deadline

_wl_lock = threading.Lock()
_wl_cache = None
_wl_cache_ts = 0.0

_cfg_lock = threading.Lock()
_cfg_cache = None
_cfg_cache_ts = 0.0

_daily_lock = threading.Lock()
_daily_checked_date = None      # per-worker: date we've already handled this run cycle
_ip_daily_date = None           # per-worker fallback claim when Redis is down


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #

def _get_redis():
    try:
        from core.utils import RedisClient
        return RedisClient.get_client()
    except Exception:
        return None


def _log_pid_once(where: str) -> None:
    key = f"{where}:{os.getpid()}"
    if key not in _pid_logged:
        _pid_logged.add(key)
        logger.info("[VOD-SWEEP] active in worker pid=%s at %s", os.getpid(), where)


def _as_float(value, default):
    try:
        f = float(value)
        return f if f > 0 else default
    except (TypeError, ValueError):
        return default


def _as_bool(value, default):
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).lower() not in ("false", "0", "no", "off", "")


def _as_int_in(value, default, lo, hi):
    try:
        i = int(value)
    except (TypeError, ValueError):
        return default
    return i if lo <= i <= hi else default


def _debug_file_path() -> str:
    """Where the human-readable watchlist dump is written. Overridable in tests."""
    return os.path.join(os.path.dirname(os.path.abspath(__file__)), "watchlist_debug.json")


# --------------------------------------------------------------------------- #
# Timezone: use Dispatcharr's configured system TZ, not the container's clock
# --------------------------------------------------------------------------- #
# The daily-tick hour gate and the human-facing timestamps must reflect the
# timezone the user configured in Dispatcharr, NOT the container's process clock
# (often UTC). Otherwise "earliest sweep hour = 6" silently means 6 AM UTC.

_tz_lock = threading.Lock()
_tz_cache = None                # resolved ZoneInfo, or None to use process-local
_tz_cache_ts = 0.0
_tz_resolved = False


def _get_system_tzinfo():
    """Cached ZoneInfo for Dispatcharr's system timezone, or None (process-local)
    if it can't be resolved (no tz name, no tzdata, etc.)."""
    global _tz_cache, _tz_cache_ts, _tz_resolved
    now = time.time()
    with _tz_lock:
        if _tz_resolved and (now - _tz_cache_ts) < 300:
            return _tz_cache
    tz = None
    try:
        from core.models import CoreSettings
        tz_name = CoreSettings.get_system_time_zone()
        if tz_name:
            from zoneinfo import ZoneInfo
            tz = ZoneInfo(tz_name)
    except Exception:
        tz = None
    with _tz_lock:
        _tz_cache = tz
        _tz_cache_ts = time.time()
        _tz_resolved = True
    return tz


def _invalidate_tz_cache() -> None:
    global _tz_resolved, _tz_cache
    with _tz_lock:
        _tz_resolved = False
        _tz_cache = None


def _now_local():
    """Current datetime in Dispatcharr's system timezone (falls back to the
    process-local clock if the TZ can't be resolved)."""
    from datetime import datetime
    tz = _get_system_tzinfo()
    return datetime.now(tz) if tz is not None else datetime.now()


def _fmt_epoch(epoch) -> str:
    """Render a unix epoch as 'YYYY-MM-DD HH:MM:SS' in the system timezone."""
    from datetime import datetime
    tz = _get_system_tzinfo()
    try:
        if tz is not None:
            return datetime.fromtimestamp(float(epoch), tz).strftime("%Y-%m-%d %H:%M:%S")
        return datetime.fromtimestamp(float(epoch)).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return str(epoch)


# --------------------------------------------------------------------------- #
# Settings (PluginConfig.settings, TTL-cached, read out-of-band)
# --------------------------------------------------------------------------- #

def _read_plugin_settings() -> dict:
    from apps.plugins.models import PluginConfig
    row = PluginConfig.objects.filter(key=PLUGIN_KEY).values("settings").first()
    if not row:
        return {}
    return row.get("settings") or {}


def _load_config(force: bool = False) -> dict:
    global _cfg_cache, _cfg_cache_ts
    now = time.time()
    with _cfg_lock:
        if not force and _cfg_cache is not None and (now - _cfg_cache_ts) < CONFIG_TTL_SECONDS:
            return _cfg_cache
    try:
        settings = _read_plugin_settings()
    except Exception as exc:
        logger.debug("[VOD-SWEEP] settings read failed (%s); using defaults", exc)
        settings = {}

    hour = settings.get("sweep_hour", DEFAULT_SWEEP_HOUR)
    try:
        hour = int(hour)
        if not (0 <= hour <= 23):
            hour = DEFAULT_SWEEP_HOUR
    except (TypeError, ValueError):
        hour = DEFAULT_SWEEP_HOUR

    try:
        batch_size = int(settings.get("sweep_batch_size", DEFAULT_BATCH_SIZE))
        if batch_size < 0:
            batch_size = DEFAULT_BATCH_SIZE
    except (TypeError, ValueError):
        batch_size = DEFAULT_BATCH_SIZE
    try:
        spacing = float(settings.get("sweep_spacing_seconds", DEFAULT_SPACING_SECONDS))
        if spacing < 0:
            spacing = DEFAULT_SPACING_SECONDS
    except (TypeError, ValueError):
        spacing = DEFAULT_SPACING_SECONDS

    auto_retry = settings.get("auto_retry", DEFAULT_AUTO_RETRY)
    auto_retry = (auto_retry if isinstance(auto_retry, bool)
                  else str(auto_retry).lower() not in ("false", "0", "no", "off", ""))
    # Read from a NEW setting id: 1.1.x's "retry_passes" (saved as 2 on most
    # installs) meant a fixed count, and carrying it over would quietly cap
    # the new until-done chain at two passes.
    try:
        retry_passes = int(settings.get("retry_max_passes", DEFAULT_RETRY_PASSES))
    except (TypeError, ValueError):
        retry_passes = DEFAULT_RETRY_PASSES
    retry_passes = max(0, min(MAX_RETRY_PASSES, retry_passes))
    quiet_text = str(settings.get("retry_quiet_window") or "").strip()
    quiet = parse_quiet_window(quiet_text)

    scheduled = settings.get("scheduled_sweep", True)
    scheduled = scheduled if isinstance(scheduled, bool) else str(scheduled).lower() not in ("false", "0", "no", "off", "")
    queue = (settings.get("schedule_queue") or DEFAULT_SCHEDULE_QUEUE)
    queue = str(queue).strip() or DEFAULT_SCHEDULE_QUEUE

    # The plugin setting wins; Dispatcharr's own TMDB_API_KEY (read by core for
    # DVR metadata, container environment only) is the fallback.
    tmdb_key = str(settings.get("tmdb_api_key") or "").strip()
    if not tmdb_key:
        tmdb_key = str(os.environ.get("TMDB_API_KEY") or "").strip()

    cfg = {
        "sweep_hour": hour,
        "ttl_seconds": _as_float(settings.get("watchlist_ttl_days"), DEFAULT_TTL_DAYS) * 86400.0,
        "batch_size": batch_size,
        "spacing_seconds": spacing,
        "scheduled_sweep": scheduled,
        "schedule_queue": queue,
        "auto_retry": auto_retry,
        "retry_passes": retry_passes,
        # (start_minute, end_minute) of the day, or None. An unparseable value
        # is treated as no window, and status shows it as BAD.
        "quiet_window": quiet,
        "quiet_window_text": quiet_text,
        "tiered": _as_bool(settings.get("tiered_refresh"), DEFAULT_TIERED),
        "provider_promotion": _as_bool(settings.get("provider_promotion"),
                                       DEFAULT_PROVIDER_PROMOTION),
        "hot_aired_days": _as_int_in(settings.get("hot_aired_days"),
                                     DEFAULT_HOT_AIRED_DAYS, 1, 60),
        "fallback_hot_days": _as_int_in(settings.get("fallback_hot_days"),
                                        DEFAULT_FALLBACK_HOT_DAYS, 1, 120),
        # Capped well under the expiry ceiling, so a cold show is always bumped
        # several times before it could expire.
        "rotation_days": _as_int_in(settings.get("cold_rotation_days"),
                                    DEFAULT_ROTATION_DAYS, 1, 28),
        "tmdb_key": tmdb_key,
    }
    with _cfg_lock:
        _cfg_cache = cfg
        _cfg_cache_ts = time.time()
    return cfg


def invalidate_config_cache() -> None:
    global _cfg_cache, _cfg_cache_ts
    with _cfg_lock:
        _cfg_cache = None
        _cfg_cache_ts = 0.0
    _invalidate_tz_cache()


def is_enabled() -> bool:
    """Whether this plugin's PluginConfig row is enabled (None row -> False)."""
    try:
        from apps.plugins.models import PluginConfig
        row = PluginConfig.objects.filter(key=PLUGIN_KEY).values("enabled").first()
        return bool(row and row.get("enabled"))
    except Exception:
        return True


# --------------------------------------------------------------------------- #
# Watchlist storage (dedicated CoreSettings row)
# --------------------------------------------------------------------------- #
# Shape: {"series": {"<pk>": <last_seen_epoch>}, "last_sweep": {...}|None,
#         "last_retry": {...}|None,
#         # 1.2.0 -- all optional, so 1.1.x reads the same row unchanged:
#         "chances": {"<pk>": [ignored_bump_count, last_counted_epoch]},
#         "pending_new": [<pk>, ...],          # new to the watchlist, not yet swept
#         "due": {"at_epoch": <sweep start>, "pairs": {"<acct>:<pk>": tier}},
#         "misses": {"<acct>:<pk>": <runs due and missed>},
#         # 1.3.0 -- PUBLIC (other plugins read it; see README):
#         "airing": {"v": 1, "at": <sweep start>,
#                    "series": {"<pk>": "airing" | "soon"}} | None}

def _empty_watchlist() -> dict:
    return {"series": {}, "last_sweep": None, "last_retry": None,
            "chances": {}, "pending_new": [], "due": None, "misses": {},
            "chain": None, "airing": None}


def _read_watchlist_raw() -> dict:
    from core.models import CoreSettings
    row = CoreSettings.objects.filter(key=WATCHLIST_CORE_KEY).values("value").first()
    if not row:
        return _empty_watchlist()
    val = row.get("value") or {}
    if not isinstance(val, dict):
        return _empty_watchlist()
    series = val.get("series")
    if not isinstance(series, dict):
        series = {}
    # NB: this rebuilds the dict key-by-key, so ANY new persisted field must be
    # listed here or it is silently dropped on read while still sitting in the
    # DB -- writes go through _mutate_watchlist, which preserves the whole row.
    def _dict(name):
        v = val.get(name)
        return v if isinstance(v, dict) else {}

    pending = val.get("pending_new")
    due = val.get("due")
    chain = val.get("chain")
    airing = val.get("airing")
    return {
        "chain": chain if isinstance(chain, dict) else None,
        "airing": airing if isinstance(airing, dict) else None,
        "series": series,
        "last_sweep": val.get("last_sweep"),
        "last_retry": val.get("last_retry"),
        "chances": _dict("chances"),
        "pending_new": pending if isinstance(pending, list) else [],
        "due": due if isinstance(due, dict) else None,
        "misses": _dict("misses"),
    }


def _mutate_watchlist(mutate) -> dict:
    """Apply mutate(data) to the watchlist row under a row lock; persist if the
    callback returns True (changed)."""
    from django.db import transaction
    from core.models import CoreSettings

    with transaction.atomic():
        row = CoreSettings.objects.select_for_update().filter(key=WATCHLIST_CORE_KEY).first()
        if row is None:
            data = _empty_watchlist()
            mutate(data)
            CoreSettings.objects.create(
                key=WATCHLIST_CORE_KEY, name=WATCHLIST_CORE_NAME, value=data,
            )
            _invalidate_watchlist_cache()
            return data
        data = row.value if isinstance(row.value, dict) else _empty_watchlist()
        if "series" not in data or not isinstance(data.get("series"), dict):
            data["series"] = {}
        changed = mutate(data)
        if changed:
            row.value = data
            row.save(update_fields=["value"])
            _invalidate_watchlist_cache()
    return data


def _invalidate_watchlist_cache() -> None:
    global _wl_cache, _wl_cache_ts
    with _wl_lock:
        _wl_cache = None
        _wl_cache_ts = 0.0


def get_watchlist(force: bool = False) -> dict:
    global _wl_cache, _wl_cache_ts
    now = time.time()
    with _wl_lock:
        if not force and _wl_cache is not None and (now - _wl_cache_ts) < CONFIG_TTL_SECONDS:
            return _wl_cache
    try:
        data = _read_watchlist_raw()
    except Exception as exc:
        logger.debug("[VOD-SWEEP] watchlist read failed (%s); treating as empty", exc)
        data = _empty_watchlist()
    with _wl_lock:
        _wl_cache = data
        _wl_cache_ts = time.time()
    return data


def record_series(series_pk) -> None:
    """Upsert a Series PK into the watchlist with last_seen=now.

    Two 1.2.0 side effects. A series NEW to the watchlist is queued so the
    next sweep refreshes all of its relations: the client's own first sync
    refreshes only the top-priority copy. And any observation clears the
    series' ignored-bump count, since the client has just shown it still
    follows the show.
    """
    key = str(series_pk)
    now = time.time()

    def _mut(data):
        series = data["series"]
        prev = series.get(key)
        if prev is not None and (now - float(prev)) < OBSERVE_DEDUPE_SECONDS:
            return False
        if key not in series:
            if len(series) >= MAX_WATCHLIST:
                oldest = min(series, key=lambda k: series[k])
                series.pop(oldest, None)
            pending = data.get("pending_new")
            if not isinstance(pending, list):
                pending = data["pending_new"] = []
            if key not in pending and len(pending) < MAX_PENDING_NEW:
                pending.append(key)
        series[key] = now
        chances = data.get("chances")
        if isinstance(chances, dict):
            chances.pop(key, None)
        return True

    _mutate_watchlist(_mut)


def clear_watchlist() -> int:
    """Empty the watchlist. Returns the number of entries removed."""
    removed = {"n": 0}

    def _mut(data):
        removed["n"] = len(data.get("series", {}))
        if removed["n"] == 0 and data.get("last_sweep") is None:
            return False
        data["series"] = {}
        data["chances"] = {}
        data["pending_new"] = []
        data["due"] = None
        data["misses"] = {}
        data["chain"] = None   # a running retry chain stops at its next pass
        data["airing"] = None  # nothing is watched, so nothing is airing
        return True

    _mutate_watchlist(_mut)
    _write_debug_file()
    return removed["n"]


# --------------------------------------------------------------------------- #
# Observation: wrap xc_get_series_info
# --------------------------------------------------------------------------- #

def _model_has_field(model, name):
    """True/False if `model` declares field `name`; None if that can't be told."""
    try:
        return any(f.name == name for f in model._meta.get_fields())
    except Exception:
        return None


def _xc_series_id_mode():
    """What core's XC `series_id` refers to: "series" or "relation" (None = unknown).

    Dispatcharr 0.33.0 changed the meaning in both XC endpoints at once:
    `get_series` now advertises the Series PK and `get_series_info` looks it up
    by `series_id`; up to 0.32.0 both used the M3USeriesRelation PK. There is
    no version API, so this is feature-detected. The marker is a PROXY: the
    per-language `Series.language` field shipped in the same release as the id
    change. It is not causally tied to it, so re-check it if a release ever
    changes one without the other.

    Deliberately no "try both" fallback: the two id ranges overlap, so an
    integer that is valid both ways would silently resolve to the wrong series
    in exactly the cases that matter.
    """
    global _series_id_mode
    if _series_id_mode is not None:
        return _series_id_mode
    try:
        from apps.vod.models import Series
    except Exception:
        return None
    has_language = _model_has_field(Series, "language")
    if has_language is None:
        return None  # don't cache an unknown -- try again on the next call
    _series_id_mode = "series" if has_language else "relation"
    logger.info(
        "[VOD-SWEEP] XC series_id = %s id on this Dispatcharr release",
        "Series" if _series_id_mode == "series" else "M3USeriesRelation",
    )
    return _series_id_mode


def _resolve_series_pk(series_id):
    """XC series_id -> Series PK, for a series with an active relation.

    0.33.0+: the id already IS the Series PK, so it is validated, not
    translated. Up to 0.32.0: it is a relation PK, translated to its Series.
    Unknown mode -> None (observe nothing rather than risk the wrong series).
    """
    from apps.vod.models import M3USeriesRelation
    mode = _xc_series_id_mode()
    if mode == "series":
        lookup = {"series_id": series_id}
    elif mode == "relation":
        lookup = {"id": series_id}
    else:
        return None
    return (
        M3USeriesRelation.objects
        .filter(m3u_account__is_active=True, **lookup)
        .values_list("series_id", flat=True)
        .first()
    )


def _observe(series_id) -> None:
    if series_id in (None, ""):
        return
    now = time.monotonic()
    with _observe_lock:
        deadline = _recent_observed.get(series_id)
        if deadline is not None and deadline > now:
            return
        _recent_observed[series_id] = now + OBSERVE_DEDUPE_SECONDS
        if len(_recent_observed) > 8192:
            for k in [k for k, d in _recent_observed.items() if d <= now]:
                _recent_observed.pop(k, None)
    try:
        series_pk = _resolve_series_pk(series_id)
        if series_pk is not None:
            record_series(series_pk)
            logger.debug("[VOD-SWEEP] watchlisted series pk=%s (via series_id=%s)",
                         series_pk, series_id)
    except Exception:
        logger.debug("[VOD-SWEEP] observe failed for series_id=%s (ignored)",
                     series_id, exc_info=True)


def _log_unexpected_args_once(args, kwargs) -> None:
    """One-shot sensor for upstream signature drift.

    Forwarding unknown parameters is what keeps the wrapper working -- but it
    also makes the change invisible, since nothing fails any more. So leave
    exactly one trace per process that a later compat check can find. Uses
    `warning` deliberately: it survives even where a pool has left root at
    WARNING, which is precisely where a plugin's INFO lines do not.
    """
    global _extra_args_logged
    if _extra_args_logged or not (args or kwargs):
        return
    _extra_args_logged = True
    logger.warning(
        "[VOD-SWEEP] xc_get_series_info was called with %s extra positional "
        "arg(s) and keyword(s) %s -- forwarded unchanged, so nothing is broken, "
        "but core's signature has changed: re-check this plugin against the "
        "current Dispatcharr release.",
        len(args), sorted(kwargs),
    )


def patched_xc_get_series_info(request, user, series_id, *args, **kwargs):
    """Observe the requested series + maybe fire the daily sweep, then return the
    native response unchanged.

    The trailing `*args, **kwargs` are load-bearing, not tidiness. If a release
    adds a parameter to core's `xc_get_series_info`, a fixed signature raises
    `TypeError` during ARGUMENT BINDING -- before this body runs, therefore
    before the `_ACTIVE` guard and before the `try` below, so neither can
    fail open. The XC router calls this inside `JsonResponse(...)` with no
    `try/except` of its own, so that `TypeError` would surface as an HTTP 500 on
    every series request and take the whole episode sync down. Accept anything,
    and forward it verbatim at EVERY call of the original -- the inactive path
    included, or disabling the feature would reintroduce the same crash.

    This wrapper is a pure observer: it always delegates and never alters what
    core returns, so forwarding is sufficient and there is nothing a new
    parameter could require us to honour on core's behalf.
    """
    if not _ACTIVE:
        return _orig_xc_get_series_info(request, user, series_id, *args, **kwargs)
    _log_pid_once("get_series_info")
    try:
        _log_unexpected_args_once(args, kwargs)
        _observe(series_id)
        _maybe_daily_sweep()
    except Exception:
        logger.debug("[VOD-SWEEP] observation hook error (ignored)", exc_info=True)
    return _orig_xc_get_series_info(request, user, series_id, *args, **kwargs)


# --------------------------------------------------------------------------- #
# Daily tick (opportunistic, Redis-locked, runs inline in the web worker)
# --------------------------------------------------------------------------- #

def _claim_daily(date_str) -> bool:
    """Atomically claim 'the sweep for <date_str>'. Returns True for exactly one
    caller per day (cross-worker via Redis; per-worker fallback if Redis down)."""
    global _ip_daily_date
    redis_client = _get_redis()
    if redis_client is not None:
        try:
            ok = redis_client.set(
                f"{DAILY_PREFIX}{date_str}", str(time.time()), nx=True, ex=DAILY_KEY_TTL
            )
            return bool(ok)
        except Exception:
            logger.debug("[VOD-SWEEP] redis daily claim failed; using in-process", exc_info=True)
    with _daily_lock:
        if _ip_daily_date == date_str:
            return False
        _ip_daily_date = date_str
        return True


def _acquire_run_lock():
    """Claim the run lock. Returns a token to release with, "" when Redis is
    unavailable (run unlocked: fail-open, as everywhere here), or None when
    another run holds it."""
    redis_client = _get_redis()
    if redis_client is None:
        return ""
    token = f"{os.getpid()}:{time.time()}"
    try:
        ok = redis_client.set(RUN_LOCK_KEY, token, nx=True, ex=RUN_LOCK_TTL)
    except Exception:
        logger.debug("[VOD-SWEEP] run lock unavailable; running unlocked", exc_info=True)
        return ""
    return token if ok else None


def _release_run_lock(token) -> None:
    """Release only our own claim: after a TTL expiry the key may be someone
    else's."""
    if not token:
        return
    redis_client = _get_redis()
    if redis_client is None:
        return
    try:
        held = redis_client.get(RUN_LOCK_KEY)
        if isinstance(held, bytes):
            held = held.decode("utf-8", "replace")
        if held == token:
            redis_client.delete(RUN_LOCK_KEY)
    except Exception:
        logger.debug("[VOD-SWEEP] run lock release failed (expires on its own)",
                     exc_info=True)


def _progress(report, percent, message) -> None:
    """Report progress to Dispatcharr 0.34+'s background-action UI. `report`
    is the action context's `report_progress`, absent on older releases and
    for scheduled runs. Never lets a progress failure touch the run."""
    if report is None:
        return
    try:
        report(int(percent), message)
    except Exception:
        logger.debug("[VOD-SWEEP] progress report failed (ignored)", exc_info=True)


def _spawn_sweep(reason="daily") -> None:
    t = threading.Thread(
        target=run_sweep_impl, name="vod-sweep", daemon=True,
    )
    t.start()
    logger.info("[VOD-SWEEP] %s sweep spawned", reason)


def _maybe_daily_sweep() -> None:
    """Cheap per-call gate: at most one Redis touch per worker per day. The first
    observation at/after the configured hour claims the day and runs the sweep."""
    global _daily_checked_date
    try:
        now = _now_local()
        today = now.strftime("%Y-%m-%d")
        hour = now.hour
        sweep_hour = int(_load_config()["sweep_hour"])
        with _daily_lock:
            if _daily_checked_date == today:
                return
            if hour < sweep_hour:
                return  # too early; re-check on a later call today (leave unmarked)
            _daily_checked_date = today
        if _claim_daily(today):
            logger.info("[VOD-SWEEP] daily tick fired (fallback) for %s (hour %s >= %s)",
                        today, hour, sweep_hour)
            _spawn_sweep(reason="tick")
    except Exception:
        logger.debug("[VOD-SWEEP] daily tick error (ignored)", exc_info=True)


@shared_task(name=SWEEP_TASK_PATH)
def run_sweep():
    """Beat entry point (primary trigger), dispatched to the plugin-capable queue.
    Dedups against the opportunistic tick via the shared daily Redis claim, so at
    most one sweep runs per day regardless of which path fired."""
    try:
        today = _now_local().strftime("%Y-%m-%d")
        if _claim_daily(today):
            logger.info("[VOD-SWEEP] scheduled sweep fired for %s", today)
            return run_sweep_impl()
        logger.info("[VOD-SWEEP] scheduled sweep for %s already handled; skipping", today)
        return {"skipped": "already ran today"}
    except Exception:
        logger.exception("[VOD-SWEEP] scheduled run_sweep error (ignored)")
        return {"skipped": "error"}


# --------------------------------------------------------------------------- #
# The sweep itself
# --------------------------------------------------------------------------- #

def _safe_err(exc) -> str:
    """Exception text with any URL stripped.

    Dispatcharr's own XC errors embed the provider username and password in the
    failing URL. This plugin must never copy that into its own log lines, so
    everything from " for url" onwards is dropped.
    """
    try:
        msg = str(exc).split(" for url")[0].strip()
    except Exception:
        msg = ""
    return f"{type(exc).__name__}: {msg[:80]}" if msg else type(exc).__name__


# --------------------------------------------------------------------------- #
# Tiered refresh (1.2.0)
# --------------------------------------------------------------------------- #
# Each run refreshes what is DUE rather than everything. Per (account, series)
# pair, in priority order:
#
#   n  new       a relation never refreshed, or a series new to the watchlist
#   r  carried   due on an earlier run and still not refreshed
#   h  hot       airing: TMDB's schedule, or stored dates where TMDB has nothing
#   p  promoted  the provider's own last_modified is newer than our last refresh
#   c  cold      everything else, on a rotation (plus anything overdue)
#
# Three signals decide "hot" and "promoted", in order of authority:
#
#   * TMDB's schedule (primary). It knows when the next episode airs, so a show
#     on a break is not hot, and becomes hot just before it returns.
#   * The provider's listing date (an independent override, never vetoed by
#     TMDB). It is the only signal for changes that have nothing to do with
#     airing: a new copy of an old show, backfilled seasons, fixed episodes.
#     Its failure mode is extra work for a day; TMDB's is missed episodes.
#   * Stored air dates and first-seen times (fallback) for shows TMDB has no
#     usable data for.
#
# Everything here is a pure function over plain rows; the thin DB adapters
# that feed it are below.

def _pair_key(account_id, series_pk) -> str:
    return f"{account_id}:{series_pk}"


def _epoch_of(value):
    """Unix epoch for a datetime / number, or None."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    try:
        return float(value.timestamp())
    except Exception:
        return None


def _to_date(value):
    """A date from a date / datetime / 'YYYY-MM-DD...' string, or None."""
    from datetime import date, datetime
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return datetime.strptime(str(value)[:10], "%Y-%m-%d").date()
    except Exception:
        return None


def _provider_lm(value, now=None):
    """The provider's XC `last_modified` as an epoch, or None if unusable.

    Providers send it as a string of seconds. Anything before 2000 or more than
    two days in the future is junk (zero, a millisecond value, a typo) and is
    ignored rather than trusted.
    """
    try:
        lm = float(value)
    except (TypeError, ValueError):
        return None
    now = time.time() if now is None else now
    if lm < 946684800 or lm > now + 2 * 86400:
        return None
    return lm


_NAME_STOPWORDS = {
    "the", "and", "for", "with", "from", "eng", "multi", "sub", "subs", "dub",
    "fhd", "uhd", "hdr", "series", "show", "tv",
}


def _name_words(name) -> set:
    """Significant lowercase words of a title, for a loose same-show check.

    Provider titles carry decoration TMDB titles don't: a language prefix
    ("EN - "), a year, a region tag, "4K", "MULTI SUB". Words under three
    letters and four-digit years are dropped along with that vocabulary.
    """
    import re
    s = str(name or "").lower()
    s = re.sub(r"^\s*[a-z]{2,3}\s*[-|:]\s+", "", s)   # "EN - ", "NF | "
    words = set()
    for w in re.findall(r"[a-z0-9]+", s):
        if len(w) < 3 or w in _NAME_STOPWORDS or re.fullmatch(r"(19|20)\d\d", w):
            continue
        words.add(w)
    return words


def tmdb_sane(series_name, series_year, entry) -> bool:
    """Does this TMDB entry plausibly describe this series?

    Provider-supplied TMDB ids are sometimes wrong. An entry is rejected when
    the first-air year differs from the series' year by more than one, or when
    the titles share no significant word. A title with no usable words (say, a
    number) passes on the year alone. A rejected entry sends the series to the
    stored-date fallback -- never to "not airing".
    """
    if not entry or entry.get("err"):
        return False
    try:
        if series_year and entry.get("year") and abs(int(series_year) - int(entry["year"])) > 1:
            return False
    except (TypeError, ValueError):
        pass
    mine = _name_words(series_name)
    theirs = _name_words(entry.get("name")) | _name_words(entry.get("oname"))
    if not mine or not theirs:
        return True
    return bool(mine & theirs)


def tmdb_airing_state(entry, today, aired_days, upcoming_days=HOT_UPCOMING_DAYS):
    """"airing", "soon" or None by TMDB's schedule.

    "airing": an episode aired within `aired_days`. "soon": none did, but the
    next one airs within `upcoming_days`. A cached "next episode" date that
    has since passed (or is today) reads as "airing" until it is `aired_days`
    old, so a show can't drop out just because the cache hasn't caught up
    with the premiere yet.
    """
    from datetime import timedelta
    if not entry:
        return None
    lo = today - timedelta(days=aired_days)
    last = _to_date(entry.get("last"))
    if last is not None and lo <= last <= today + timedelta(days=1):
        return "airing"
    nxt = _to_date(entry.get("next"))
    if nxt is not None and lo <= nxt <= today + timedelta(days=upcoming_days):
        return "airing" if nxt <= today else "soon"
    return None


def tmdb_hot(entry, today, aired_days, upcoming_days=HOT_UPCOMING_DAYS) -> bool:
    """Hot (on the daily refresh) by TMDB's schedule: airing or soon."""
    return tmdb_airing_state(entry, today, aired_days, upcoming_days) is not None


def tmdb_recheck_seconds(entry, today, aired_days) -> float:
    """How long a cached TMDB entry stays current.

    Hot or premiering soon: 2 days, so airing schedules stay accurate. Ended or
    canceled: 30 days. Not found: 30 days. A failed lookup: 1 day. Anything
    else (returning, in production): 7 days.
    """
    from datetime import timedelta
    day = 86400.0
    if not entry:
        return 0.0
    err = entry.get("err")
    if err == "not_found":
        return 30 * day
    if err:
        return 1 * day
    nxt = _to_date(entry.get("next"))
    if tmdb_hot(entry, today, aired_days) or (
            nxt is not None and nxt <= today + timedelta(days=14)):
        return 2 * day
    if str(entry.get("st") or "") in ("Ended", "Canceled", "Cancelled"):
        return 30 * day
    return 7 * day


def fallback_airing_state(signals, today, now_epoch, days):
    """"airing", "soon" or None by stored data, for a series TMDB has nothing
    usable for.

    "airing": an episode's stored air date falls within the last `days`, or an
    episode was first seen within `days`. "soon": neither, but a stored air
    date is in the future. "First seen" is only trustworthy over short
    windows: most stored episodes were first fetched when this plugin began
    refreshing everything.
    """
    from datetime import timedelta
    if not signals:
        return None
    last_air = _to_date(signals.get("last_air"))
    if last_air is not None and today - timedelta(days=days) <= last_air <= today:
        return "airing"
    last_new = _epoch_of(signals.get("last_new"))
    if last_new is not None and last_new >= now_epoch - days * 86400.0:
        return "airing"
    if last_air is not None and last_air > today:
        return "soon"
    return None


def fallback_hot(signals, today, now_epoch, days) -> bool:
    """Hot (on the daily refresh) by stored data: airing or soon."""
    return fallback_airing_state(signals, today, now_epoch, days) is not None


def _norm_tmdb_id(value):
    """A TMDB TV id as a digits-only string, or None."""
    s = str(value or "").strip()
    if s.lower().startswith("tv/"):
        s = s[3:]
    return s if s.isdigit() and s != "0" else None


def classify_airing(series_pks, signals, tmdb_items, cfg, today, now_epoch):
    """({series_pk: "airing" | "soon"}, counts) for the watched series on the
    daily refresh. Series in neither state are left out.

    `counts`: tmdb (hot by TMDB), fallback (hot by stored dates), known (with a
    usable TMDB entry), mismatch (TMDB entry rejected by the sanity check).
    """
    states = {}
    counts = {"tmdb": 0, "fallback": 0, "known": 0, "mismatch": 0}
    for pk in series_pks:
        sig = signals.get(pk) or {}
        entry = None
        tid = _norm_tmdb_id(sig.get("tmdb_id"))
        if tid and tmdb_items:
            entry = tmdb_items.get(tid)
        if entry and not entry.get("err"):
            if tmdb_sane(sig.get("name"), sig.get("year"), entry):
                counts["known"] += 1
                state = tmdb_airing_state(entry, today, cfg["hot_aired_days"])
                if state:
                    states[pk] = state
                    counts["tmdb"] += 1
                continue
            counts["mismatch"] += 1
        state = fallback_airing_state(sig, today, now_epoch, cfg["fallback_hot_days"])
        if state:
            states[pk] = state
            counts["fallback"] += 1
    return states, counts


def classify_hot(series_pks, signals, tmdb_items, cfg, today, now_epoch):
    """(hot series set, counts) -- which watched series are on the daily
    refresh, airing or soon. See classify_airing."""
    states, counts = classify_airing(series_pks, signals, tmdb_items, cfg, today, now_epoch)
    return set(states), counts


def airing_record(states, at_epoch):
    """The public `airing` field (contract v1, see README "For other plugins"):
    {"v": 1, "at": <sweep start epoch>, "series": {"<Series.id>": state}}."""
    return {
        "v": AIRING_CONTRACT_VERSION,
        "at": at_epoch,
        "series": {str(pk): st for pk, st in sorted((states or {}).items())},
    }


def update_misses(prev_pairs, prev_epoch, rows, misses):
    """Carry forward what the previous run left undone.

    A pair the previous sweep made due, with any relation still unrefreshed
    since that sweep began, has missed one more run. Everything else drops
    out. Pairs no longer present (unwatched, provider removed) drop out too.
    """
    if not isinstance(prev_pairs, dict) or not prev_epoch:
        return {}
    missed = set()
    for row in rows:
        key = _pair_key(row.get("m3u_account_id"), row.get("series_id"))
        if key not in prev_pairs:
            continue
        ler = _epoch_of(row.get("last_episode_refresh"))
        if ler is None or ler < float(prev_epoch):
            missed.add(key)
    return {k: int((misses or {}).get(k, 0) or 0) + 1 for k in missed}


def compute_due(rows, hot, cfg, today, now_epoch, pending_new=(), misses=None):
    """Decide what this run refreshes.

    Returns ({(account_id, series_pk): tier}, noisy_account_ids). `rows` are
    the watched relations of active XC accounts, each with
    `last_episode_refresh` and the provider's `last_modified`
    (PROVIDER_LM_FIELD). With tiering off every pair is due, as in 1.1.x.
    """
    rotation = max(1, int(cfg.get("rotation_days") or DEFAULT_ROTATION_DAYS))
    tiered = bool(cfg.get("tiered", True))
    promote = bool(cfg.get("provider_promotion", True))
    misses = misses or {}
    pending = {str(p) for p in (pending_new or ())}

    pairs = {}   # (aid, sid) -> {"new", "oldest", "promoted"}
    rel_n, promo_n = {}, {}
    for row in rows:
        aid, sid = row.get("m3u_account_id"), row.get("series_id")
        if aid is None or sid is None:
            continue
        p = pairs.setdefault((aid, sid), {"new": False, "oldest": None, "promoted": False})
        rel_n[aid] = rel_n.get(aid, 0) + 1
        ler = _epoch_of(row.get("last_episode_refresh"))
        if ler is None:
            p["new"] = True
            continue
        p["oldest"] = ler if p["oldest"] is None else min(p["oldest"], ler)
        lm = _provider_lm(row.get(PROVIDER_LM_FIELD), now_epoch)
        if lm is not None and lm > ler:
            if not p["promoted"]:
                promo_n[aid] = promo_n.get(aid, 0) + 1
            p["promoted"] = True

    noisy = {
        aid for aid, n in promo_n.items()
        if n >= PROMOTION_NOISE_MIN and n > PROMOTION_NOISE_SHARE * rel_n.get(aid, 0)
    }
    slot = today.toordinal() % rotation
    overdue_after = (rotation + OVERDUE_SLACK_DAYS) * 86400.0

    due = {}
    for (aid, sid), p in pairs.items():
        key = _pair_key(aid, sid)
        if p["new"] or str(sid) in pending:
            tier = "n"
        elif key in misses:
            tier = "r"
        elif not tiered:
            tier = "c"
        elif sid in hot:
            tier = "h"
        elif promote and p["promoted"] and aid not in noisy:
            tier = "p"
        elif (int(sid) % rotation == slot
              or (p["oldest"] is not None and now_epoch - p["oldest"] > overdue_after)):
            tier = "c"
        else:
            continue
        due[(aid, sid)] = tier
    return due, noisy


def due_by_account(due, misses=None):
    """({account_id: [series_pk, ...]}, rank) in dispatch priority order.

    Order: tier (new, carried, hot, promoted, cold), then most runs missed,
    then series id for determinism.
    """
    misses = misses or {}
    rank = {}
    by_account = {}
    for (aid, sid), tier in due.items():
        r = (TIER_RANK.get(tier, 9), -int(misses.get(_pair_key(aid, sid), 0) or 0), sid)
        rank[(aid, sid)] = r
        by_account.setdefault(aid, []).append(sid)
    for aid in by_account:
        by_account[aid].sort(key=lambda s, a=aid: rank[(a, s)])
    return by_account, rank


def update_chances(series, chances, visible, now, grace=CHANCE_GRACE_SECONDS):
    """Count the bumps each watched series' client has ignored.

    A chance is the client-visible `last_modified` (the top-priority
    relation's `updated_at`, as core's `get_series` reports it) moving past the
    series' last observation, with `grace` elapsed for the client to react.
    Each distinct bump counts once. Failed refreshes never save the relation,
    so they never count: a flaky provider cannot erode the watchlist.
    """
    out = {}
    for key, seen in (series or {}).items():
        entry = (chances or {}).get(key) or [0, None]
        try:
            count, last = int(entry[0]), entry[1]
        except Exception:
            count, last = 0, None
        try:
            v = (visible or {}).get(int(key))
        except (TypeError, ValueError):
            v = None
        try:
            if (v is not None and v > float(seen) and now - v >= grace
                    and (last is None or float(last) != float(v))):
                count, last = count + 1, v
        except (TypeError, ValueError):
            pass
        if count:
            out[key] = [count, last]
    return out


def is_expired(seen, chance_entry, now, ttl_seconds):
    """Expire only when the client ignored CHANCES_TO_EXPIRE bumps AND the
    series is older than the TTL -- or it hasn't been seen in the ceiling
    (EXPIRY_CEILING_DAYS, or the TTL if that is longer)."""
    try:
        age = now - float(seen)
    except (TypeError, ValueError):
        return False
    ceiling = max(EXPIRY_CEILING_DAYS * 86400.0, ttl_seconds)
    if age > ceiling:
        return True
    try:
        ignored = int((chance_entry or [0])[0])
    except Exception:
        ignored = 0
    return age > ttl_seconds and ignored >= CHANCES_TO_EXPIRE


# --- DB adapters (thin; the decisions above are pure) ----------------------- #

_adapter_warned = set()


def _warn_once(tag, exc):
    if tag not in _adapter_warned:
        _adapter_warned.add(tag)
        logger.warning("[VOD-SWEEP] %s unavailable (%s); continuing without it",
                       tag, _safe_err(exc))


def _relation_rows(series_pks):
    """Watched relations of active XC accounts, with what tiering needs.

    The provider date is read through a JSON key transform. Should a database
    or release ever reject that, the rows are fetched without it: promotion is
    off for the run, but the sweep itself still runs.
    """
    from apps.m3u.models import M3UAccount
    from apps.vod.models import M3USeriesRelation
    base = ("m3u_account_id", "m3u_account__name", "series_id", "last_episode_refresh")

    def _query(fields):
        return list(
            M3USeriesRelation.objects.filter(
                series_id__in=series_pks,
                m3u_account__is_active=True,
                m3u_account__account_type=M3UAccount.Types.XC,
            ).values(*fields)
        )
    try:
        return _query(base + (PROVIDER_LM_FIELD,))
    except Exception as exc:
        _warn_once("provider change dates", exc)
        return _query(base)


def _series_signals(series_pks):
    """{series_pk: {name, year, tmdb_id, last_air, last_new}} -- fail-open."""
    try:
        from django.db.models import Max
        from apps.vod.models import Series
        rows = (
            Series.objects.filter(pk__in=series_pks)
            .annotate(last_air=Max("episodes__air_date"),
                      last_new=Max("episodes__created_at"))
            .values("id", "name", "year", "tmdb_id", "last_air", "last_new")
        )
        return {r["id"]: r for r in rows}
    except Exception as exc:
        _warn_once("series air-date signals", exc)
        return {}


def _visible_bumps(series_pks):
    """{series_pk: epoch} of the `updated_at` core's `get_series` would report
    as `last_modified`: the active relation with the highest account priority,
    lowest id first -- the same order as core's
    `_xc_fetch_priority_distinct_relations`. Fail-open (empty)."""
    try:
        from apps.vod.models import M3USeriesRelation
        rows = M3USeriesRelation.objects.filter(
            series_id__in=series_pks, m3u_account__is_active=True,
        ).values("series_id", "m3u_account__priority", "id", "updated_at")
        best = {}
        for r in rows:
            if r.get("updated_at") is None:
                continue
            key = (-(r.get("m3u_account__priority") or 0), r.get("id") or 0)
            cur = best.get(r["series_id"])
            if cur is None or key < cur[0]:
                best[r["series_id"]] = (key, _epoch_of(r["updated_at"]))
        return {sid: ep for sid, (_, ep) in best.items() if ep is not None}
    except Exception as exc:
        _warn_once("client-visible bump times", exc)
        return {}


def _read_tmdb_cache() -> dict:
    """{"items": {tmdb_id: entry}, "meta": {...}} -- fail-open (empty)."""
    try:
        from core.models import CoreSettings
        row = CoreSettings.objects.filter(key=TMDB_CORE_KEY).values("value").first()
        val = (row or {}).get("value") or {}
        items = val.get("items") if isinstance(val, dict) else None
        meta = val.get("meta") if isinstance(val, dict) else None
        return {"items": items if isinstance(items, dict) else {},
                "meta": meta if isinstance(meta, dict) else {}}
    except Exception:
        return {"items": {}, "meta": {}}


def _write_tmdb_cache(items_update, meta_update) -> None:
    """Merge into the TMDB cache row under a row lock."""
    from django.db import transaction
    from core.models import CoreSettings
    with transaction.atomic():
        row = CoreSettings.objects.select_for_update().filter(key=TMDB_CORE_KEY).first()
        if row is None:
            CoreSettings.objects.create(
                key=TMDB_CORE_KEY, name=TMDB_CORE_NAME,
                value={"items": dict(items_update or {}), "meta": dict(meta_update or {})},
            )
            return
        val = row.value if isinstance(row.value, dict) else {}
        items = val.get("items") if isinstance(val.get("items"), dict) else {}
        meta = val.get("meta") if isinstance(val.get("meta"), dict) else {}
        items.update(items_update or {})
        meta.update(meta_update or {})
        row.value = {"items": items, "meta": meta}
        row.save(update_fields=["value"])


def _last_sweep_epoch():
    """Unix epoch at which the most recent sweep STARTED, or None."""
    try:
        rec = (get_watchlist() or {}).get("last_sweep") or {}
        val = rec.get("at_epoch")
        return float(val) if val else None
    except Exception:
        return None


def _stale_cutoff(hours=STALE_HOURS, now=None):
    """The moment a relation must have been refreshed after, to count as fresh.

    Takes the LATER of two cutoffs, because each catches something the other
    misses:

    * **The start of the most recent sweep.** This is the question that
      actually matters -- "did the last sweep succeed in refreshing this?" --
      and it is answerable the instant the sweep's tasks finish. A fixed
      lookback cannot answer it: with a ~24h cadence and a 25h window, a
      relation that fails this morning is still only ~24.5h past its previous
      success an hour later, so it stays invisible until the following day.
      That made a retry running shortly after a sweep structurally unable to
      see the failures it exists to repair.
    * **now - hours.** A floor. If sweeps stop running altogether the first
      cutoff freezes and nothing would ever look stale again; this keeps
      everything ageing into staleness so a dead sweep stays visible.

    Normal operation uses the sweep time; a stalled sweep falls back to the
    window.
    """
    from datetime import timedelta, timezone as _dt_timezone, datetime
    from django.utils import timezone as dj_tz

    if now is None:
        now = dj_tz.now()
    window = now - timedelta(hours=hours)
    epoch = _last_sweep_epoch()
    if not epoch:
        return window
    try:
        swept = datetime.fromtimestamp(float(epoch), _dt_timezone.utc)
    except Exception:
        return window
    return max(window, swept)


def _stale_rows(series_pks, hours=STALE_HOURS):
    """Watched relations not episode-refreshed in >hours, as rows of
    (m3u_account_id, m3u_account__name, series_id).

    THE single definition of "stale", shared by the health summary and the
    retry pass so the two can never drift apart. Keyed on
    `last_episode_refresh` which -- unlike the `episodes_fetched` flag --
    survives the listing scan's clobbering. A null timestamp counts as stale
    (never refreshed).
    """
    from django.db.models import Q
    from apps.m3u.models import M3UAccount
    from apps.vod.models import M3USeriesRelation

    cutoff = _stale_cutoff(hours)
    rows = list(
        M3USeriesRelation.objects.filter(
            series_id__in=series_pks,
            m3u_account__is_active=True,
            m3u_account__account_type=M3UAccount.Types.XC,
        )
        .filter(Q(last_episode_refresh__isnull=True) | Q(last_episode_refresh__lt=cutoff))
        .values("m3u_account_id", "m3u_account__name", "series_id",
                "last_episode_refresh")
    )
    return _restrict_to_due(rows)


def _restrict_to_due(rows):
    """Keep only stale rows the last sweep actually made DUE.

    With tiered refresh most relations are deliberately left alone on most
    days, so "not refreshed since the sweep began" would flag nearly every cold
    show. Stale therefore means "due in the last sweep and still not refreshed"
    -- plus anything never refreshed at all, which is always due. Each kept row
    is annotated with how many earlier runs it was already due and missed
    (`_misses`) and its tier (`_tier`), which drive the age buckets and retry
    order.

    With no recorded due set (a sweep from before 1.2.0, or none yet) every
    watched relation counts, which is exactly the 1.1.x definition.
    """
    data = get_watchlist()
    due = (data.get("due") or {}).get("pairs")
    if not isinstance(due, dict):
        return rows
    misses = data.get("misses") or {}
    out = []
    for row in rows:
        key = _pair_key(row.get("m3u_account_id"), row.get("series_id"))
        if key in due or row.get("last_episode_refresh") is None:
            row["_misses"] = int(misses.get(key, 0) or 0)
            row["_tier"] = due.get(key, "n")
            out.append(row)
    return out


def _stale_cycles(last_refresh, now) -> int:
    """How many ~daily cycles a relation has been stale. 0 == never refreshed."""
    if last_refresh is None:
        return 0
    try:
        hours = (now - last_refresh).total_seconds() / 3600.0
    except Exception:
        return 0
    return max(1, int(hours // 24))


def _row_cycles(row, now) -> int:
    """Age of a stale row in runs (0 == never refreshed).

    A row from a due set counts the runs it has been due and missed, today's
    included: 1 = due today, 2 = also missed the previous run. Elapsed time
    would be wrong there, because a cold show legitimately goes a week between
    refreshes. Rows without that annotation (no due set yet) fall back to
    elapsed days, the 1.1.x measure.
    """
    if row.get("last_episode_refresh") is None:
        return 0
    if "_misses" in row:
        return 1 + int(row.get("_misses") or 0)
    return _stale_cycles(row.get("last_episode_refresh"), now)


def _stale_age_buckets(rows, now=None):
    """{'never': n, '1': n, '2': n, '3+': n} -- stale relations by age in cycles.

    Why this is worth surfacing: when a provider fails a fraction of its
    requests at RANDOM, the chance of the SAME relation missing N cycles in a
    row is p**N, which falls away steeply for any plausible p. So a relation
    stale across several cycles is very unlikely to be merely unlucky -- it is
    a genuine dead-content candidate (a title the provider dropped, or an
    `external_series_id` it no longer recognises). That separates the two
    populations far more sharply than counting failures, which mixes them
    together. How many cycles counts as suspicious depends on your provider's
    own failure rate; compare the bucket counts across passes to judge it.
    """
    if now is None:
        from django.utils import timezone as dj_tz
        now = dj_tz.now()
    out = {"never": 0, "1": 0, "2": 0, "3+": 0}
    for row in rows:
        cycles = _row_cycles(row, now)
        if cycles == 0:
            out["never"] += 1
        elif cycles >= 3:
            out["3+"] += 1
        else:
            out[str(cycles)] += 1
    return out


def _stale_by_account(series_pks, hours=STALE_HOURS):
    """{account_name: stale relation count} -- the health summary. A non-zero
    count means those relations did not refresh last cycle (provider errors),
    or have never been swept."""
    out = {}
    for row in _stale_rows(series_pks, hours):
        name = row.get("m3u_account__name")
        out[name] = out.get(name, 0) + 1
    return out


def _stale_series_by_account(series_pks, hours=STALE_HOURS, rows=None, now=None):
    """{account_id: [series_pk, ...]} -- the retry set, WORST-STALE FIRST.

    NOTE THE GRANULARITY: core's `batch_refresh_series_episodes` takes SERIES
    ids, not relation ids, so retrying a series re-refreshes every relation of
    that series on that account, stale or not. In practice the stale set is
    close to 1:1 with series, and targeting individual relations would mean
    patching core, which this plugin deliberately does not do.

    Ordering is by how long the series' WORST relation has been stale
    (never-refreshed first, then oldest). Chunks are dispatched with an
    increasing countdown, so the longest-suffering relations get attempted
    first and are the least likely to be left out if a pass is cut short or
    the provider degrades partway through.
    """
    if rows is None:
        rows = _stale_rows(series_pks, hours)
    if now is None:
        from django.utils import timezone as dj_tz
        now = dj_tz.now()

    worst = {}  # (account_id, series_id) -> (max cycles stale, best tier rank)
    for row in rows:
        key = (row["m3u_account_id"], row["series_id"])
        cycles = _row_cycles(row, now)
        # 0 means "never refreshed" -- treat as the most stale of all.
        rank = float("inf") if cycles == 0 else cycles
        tier = TIER_RANK.get(row.get("_tier"), 0)
        prev_rank, prev_tier = worst.get(key, (-1, 99))
        worst[key] = (max(rank, prev_rank), min(tier, prev_tier))

    by_account = {}
    for (account_id, series_id), (rank, tier) in worst.items():
        by_account.setdefault(account_id, []).append((rank, tier, series_id))
    # Equally stale: airing shows before cold ones.
    return {
        aid: [sid for _, _, sid in sorted(pairs, key=lambda p: (-p[0], p[1], p[2]))]
        for aid, pairs in by_account.items()
    }


def _provider_reachable(account_id, attempts=2) -> bool:
    """Pre-flight: does this account's XC panel answer an authentication call?

    **Deliberately FAILS OPEN.** Anything short of a confident, repeated
    failure returns True, because wrongly skipping a healthy account costs that
    provider a whole day of refreshes -- worse than attempting it and having
    most calls succeed. Only a panel that fails every attempt is skipped.

    Scope: this catches a TOTAL outage. A partially degraded panel (failing
    some fraction of requests at random) will usually pass, and should -- most
    of its refreshes will work. `refresh_series_episodes` authenticates before
    every lookup, so a dead panel otherwise produces one failed handshake per
    relation: hundreds of doomed calls and hundreds of error lines.
    """
    try:
        from apps.m3u.models import M3UAccount
        from core.xtream_codes import Client as XtreamCodesClient
    except Exception:
        return True  # can't probe -> never block the sweep
    try:
        account = M3UAccount.objects.filter(id=account_id).first()
        if account is None:
            return True
    except Exception:
        return True

    global _probe_code_error_logged
    last = None
    for _ in range(max(1, int(attempts))):
        try:
            with XtreamCodesClient(
                account.server_url,
                account.username,
                account.password,
                account.get_user_agent_string(),
            ) as client:
                client.authenticate()
            return True
        except (TypeError, AttributeError) as exc:
            # A code-level error means core's client or account API changed
            # (renamed method, new constructor signature), not that the panel
            # is down. Counting it as "down" would skip EVERY account and
            # dispatch nothing, silently -- the one way this probe could fail
            # closed. So fail open, and leave one warning naming the error so
            # the API drift is still visible to a compat check.
            if not _probe_code_error_logged:
                _probe_code_error_logged = True
                logger.warning(
                    "[VOD-SWEEP] pre-flight could not probe providers (%s); "
                    "skipping the check rather than the accounts -- core's XC "
                    "client API has likely changed, re-check this plugin "
                    "against the current Dispatcharr release.",
                    _safe_err(exc),
                )
            return True
        except Exception as exc:
            last = exc
    logger.warning(
        "[VOD-SWEEP] account=%s failed %s pre-flight auth attempt(s) (%s); "
        "skipping it this pass -- its relations stay stale until the panel "
        "recovers",
        account_id, attempts, _safe_err(last),
    )
    return False


def _filter_reachable(by_account, summary, names=None):
    """Drop accounts whose panel is not answering, recording each skip.

    A skip is recorded in the summary AND logged at warning level on purpose: a
    quietly smaller sweep, a climbing stale count and no explanation is exactly
    the silent degradation this plugin exists to make visible. Names are
    recorded alongside ids when known, because status shows them and a bare
    database id meant nothing to the person reading it.
    """
    reachable = {}
    for account_id, account_pks in by_account.items():
        if _provider_reachable(account_id):
            reachable[account_id] = account_pks
        else:
            summary["skipped_accounts"].append(account_id)
            if names and names.get(account_id):
                summary.setdefault("skipped_names", []).append(str(names[account_id]))
    if summary["skipped_accounts"]:
        logger.warning(
            "[VOD-SWEEP] skipped %s unreachable account(s) this pass: %s",
            len(summary["skipped_accounts"]), summary["skipped_accounts"],
        )
    return reachable


def _dispatch_refresh(by_account, batch_size, spacing, rank=None):
    """Chunk each account's series and enqueue the CORE refresh task with a
    staggered countdown. Returns (tasks_enqueued, spread_seconds).

    Shared by the daily sweep and the stale-retry pass so both throttle
    identically. Fail-open per chunk: a broker error is logged and skipped
    rather than aborting the pass.

    Each account's list is expected in priority order already. With `rank`
    ({(account_id, series_pk): sortable}), chunks from ALL accounts are also
    interleaved by the rank of their first series, so one account's cold
    shows never queue ahead of another account's new or airing ones.
    """
    from apps.vod.tasks import batch_refresh_series_episodes

    planned = []  # (sort key, account_id, chunk)
    for a_idx, (account_id, account_pks) in enumerate(by_account.items()):
        if batch_size and batch_size > 0:
            chunks = [account_pks[i:i + batch_size]
                      for i in range(0, len(account_pks), batch_size)]
        else:
            chunks = [account_pks]
        for c_idx, chunk in enumerate(chunks):
            first = rank.get((account_id, chunk[0]), ()) if (rank and chunk) else ()
            planned.append(((first, c_idx, a_idx) if rank else (a_idx, c_idx),
                            account_id, chunk))
        logger.info(
            "[VOD-SWEEP] queueing %s task(s) for account=%s (%s series)",
            len(chunks), account_id, len(account_pks),
        )
    planned.sort(key=lambda p: p[0])

    tasks = 0
    idx = 0  # global chunk index -> staggered countdown across all accounts
    for _, account_id, chunk in planned:
        countdown = int(idx * spacing) if spacing > 0 else 0
        try:
            batch_refresh_series_episodes.apply_async(
                args=[account_id], kwargs={"series_ids": chunk},
                countdown=countdown,
            )
            tasks += 1
            idx += 1
        except Exception as exc:
            logger.warning("[VOD-SWEEP] enqueue failed account=%s: %s", account_id, exc)
    spread = int((idx - 1) * spacing) if (idx and spacing > 0) else 0
    return tasks, spread


def _series_names(series_pks):
    try:
        from apps.vod.models import Series
        return {
            row["id"]: row["name"]
            for row in Series.objects.filter(id__in=series_pks).values("id", "name")
        }
    except Exception:
        return {}


def _write_debug_file(last_sweep=None):
    try:
        data = get_watchlist(force=True)
        series = data.get("series", {})
        pks = [int(k) for k in series.keys() if str(k).isdigit()]
        names = _series_names(pks) if pks else {}
        entries = sorted(
            (
                {
                    "series_pk": int(k),
                    "name": names.get(int(k), "?"),
                    "last_seen_epoch": int(float(v)),
                    "last_seen": _fmt_epoch(v),
                }
                for k, v in series.items() if str(k).isdigit()
            ),
            key=lambda e: e["last_seen_epoch"],
            reverse=True,
        )
        payload = {
            "generated_at": _now_local().strftime("%Y-%m-%d %H:%M:%S"),
            "plugin": PLUGIN_KEY,
            "count": len(entries),
            "last_sweep": last_sweep if last_sweep is not None else data.get("last_sweep"),
            "watchlist": entries,
        }
        path = _debug_file_path()
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2)
        return path
    except Exception:
        logger.debug("[VOD-SWEEP] could not write debug file (ignored)", exc_info=True)
        return None


def _prune_expired(ttl_seconds, visible=None):
    """Update each series' ignored-bump count, then drop what has expired.

    1.1.x dropped anything unseen for the TTL. That relied on every watched
    show being bumped daily; with tiered refresh an old show is bumped weekly
    at best, and only when its top provider answers, so a time-only rule would
    quietly drop shows the client still follows. See `update_chances` and
    `is_expired`. `visible` is {series_pk: client-visible bump epoch}; None
    leaves the counts untouched (only the ceiling can then expire anything).
    """
    if ttl_seconds <= 0:
        return 0
    now = time.time()
    pruned = {"n": 0}

    def _mut(data):
        series = data["series"]
        chances = data.get("chances") if isinstance(data.get("chances"), dict) else {}
        changed = False
        if visible is not None:
            new_chances = update_chances(series, chances, visible, now)
            if new_chances != chances:
                changed = True
            chances = new_chances
            data["chances"] = chances
        gone = [k for k, v in series.items() if is_expired(v, chances.get(k), now, ttl_seconds)]
        for k in gone:
            series.pop(k, None)
            chances.pop(k, None)
        if gone:
            pending = data.get("pending_new")
            if isinstance(pending, list):
                data["pending_new"] = [p for p in pending if p not in set(gone)]
        pruned["n"] = len(gone)
        return changed or bool(gone)

    _mutate_watchlist(_mut)
    return pruned["n"]


def _record_sweep_state(summary, due_pairs=None, misses=None, dispatched=None,
                        chain=None, airing=None) -> None:
    """Persist a sweep's record, its due set and carried-over counts together,
    so staleness audits always read a due set that matches `last_sweep`.

    `dispatched` is the set of series pks actually sent to a provider; those
    leave the "new to the watchlist" queue. A new series whose only provider
    was unreachable stays queued for the next run.

    `airing` is the public field (`airing_record`), or None with tiering off:
    always written, so a reader never sees an old list as current.
    """
    def _mut(data):
        data["last_sweep"] = summary
        data["airing"] = airing
        # Always written: a new sweep replaces (and so stops) any older chain.
        data["chain"] = chain
        if due_pairs is not None:
            data["due"] = {"at_epoch": summary.get("at_epoch"), "pairs": due_pairs}
            data["misses"] = dict(misses or {})
        if dispatched:
            done = {str(p) for p in dispatched}
            pending = data.get("pending_new")
            if isinstance(pending, list):
                data["pending_new"] = [p for p in pending if str(p) not in done]
        return True
    _mutate_watchlist(_mut)


def _record_retry_result(summary) -> None:
    """Persist the retry outcome separately from `last_sweep`.

    A retry is a repair, not a trigger, so it must not overwrite the sweep's
    record -- but it does need to be durable, or the only trace of it is the
    action response the operator happened to be looking at.
    """
    def _mut(data):
        data["last_retry"] = summary
        return True
    _mutate_watchlist(_mut)


def format_run_record(label, rec) -> str:
    """One compact line for a stored run record.

    The raw dict repr runs to ~180 characters, and the UI's action-result box
    truncates: v1.1.0 first shipped status dumping the dicts and the message
    was cut off mid-field, hiding the per-account stale breakdown entirely.
    Keep this terse.
    """
    if not rec:
        return f"{label}: none yet"
    # Month-day and minutes are enough here; the year was pure toast space.
    bits = [str(rec.get("at", "?"))[5:16]]
    # No "watched" count here: the header already shows it, and the space is
    # needed (a sweep's count only differs from it by that day's TTL prune).
    # Nor (1.2.0) the dispatch spread, "retry xN", an account count, or a
    # retry's task count: the logs have them, any account that matters is
    # named below, and the tier counts and chain state needed the room. The
    # sweep keeps its task count, the one measure of how much a day costs.
    if rec.get("retried_series") is not None:
        bits.append(f"{rec['retried_series']} retried")
    else:
        bits.append(f"{rec.get('tasks', 0)} tasks")
    if rec.get("trigger"):
        bits.append(str(rec["trigger"]))
    out = f"{label}: " + " | ".join(bits)
    if rec.get("stale_total") is not None:
        # Total only. The per-account split is in the live audit and in the
        # logs; repeating it here is what made these lines grow with the
        # number of accounts until the UI clipped them.
        out += f" | stale before {rec['stale_total']}"
    if rec.get("skipped"):
        out += f" | skipped: {rec['skipped']}"
    if rec.get("skipped_names"):
        out += f" | UNREACHABLE {', '.join(rec['skipped_names'])}"
    elif rec.get("skipped_accounts"):
        out += f" | UNREACHABLE {rec['skipped_accounts']}"
    # Auto-retry chain (1.2.0): answers "is it done or still going?" without
    # reading logs, and names any provider it stopped trying for the day.
    if rec.get("held_names"):
        out += f" | WAITING {', '.join(rec['held_names'])}"
    if rec.get("gave_up_names"):
        out += f" | GAVE UP {', '.join(rec['gave_up_names'])}"
    if rec.get("next"):
        out += f" | next {rec['next']}"
    elif rec.get("done"):
        out += " | done"
    return out


def build_status_message(cfg, watchlist, live, pid, active, id_mode=None,
                         tmdb=None) -> str:
    """Assemble the status action's message.

    This lives here rather than in plugin.py so it can be TESTED. The UI's
    result box clips a long message silently, and did so twice in practice --
    both times losing the per-account stale breakdown, which is exactly what
    you want during an incident. Three things guard against that now:

      * the LIVE audit comes first, so anything clipped is the least useful
        part rather than the most;
      * the stored sweep/retry records carry totals only, so their length no
        longer grows with the number of accounts;
      * the whole message is capped with a visible marker, so a future
        overrun announces itself instead of vanishing mid-field.
    """
    if not (cfg.get("auto_retry") and cfg.get("retry_passes")):
        retry = " retry=off"
    elif cfg["retry_passes"] != DEFAULT_RETRY_PASSES:
        retry = f" retry=x{cfg['retry_passes']}"
    else:
        retry = ""   # the default stays quiet, like the queue and TTL
    by_acct = ", ".join(
        f"{k} {v}" for k, v in sorted((live.get("by_account") or {}).items())
    )
    age = live.get("by_age") or {}
    age_str = " ".join(f"{k}={age.get(k, 0)}" for k in ("never", "1", "2", "3+"))

    # Settings echo, terse on purpose: it duplicates the settings page and is
    # here only so a pasted status carries its own context. Defaults-shaped
    # values stay quiet (queue, TTL); the abnormal states are spelled out in
    # capitals.
    extras = ""
    if cfg.get("schedule_queue", DEFAULT_SCHEDULE_QUEUE) != DEFAULT_SCHEDULE_QUEUE:
        extras += f" q={cfg['schedule_queue']}"
    if round(cfg["ttl_seconds"] / 86400.0) != DEFAULT_TTL_DAYS:
        extras += f" ttl={cfg['ttl_seconds'] / 86400.0:.0f}d"
    if cfg.get("quiet_window_text"):
        extras += (f" quiet {cfg['quiet_window_text']}" if cfg.get("quiet_window")
                   else " quiet BAD")
    # Today's due set by tier (new / carried / hot / promoted / cold), from the
    # last sweep -- how much of the watchlist a run actually touches.
    due = (watchlist.get("last_sweep") or {}).get("due") or {}
    if not cfg.get("tiered", True):
        tiers = " TIERS OFF"
    elif due:
        tiers = " due " + " ".join(f"{t}{due.get(t, 0)}" for t in ("n", "r", "h", "p", "c"))
    else:
        tiers = ""
    head = (
        f"{'' if active else 'PATCH INACTIVE '}pid={pid} xc_ids={id_mode or '?'} "
        f"watched={len(watchlist.get('series', {}))}"
        f"{(' tmdb ' + tmdb) if tmdb else ''}\n"
        f"sweep {cfg['sweep_hour']:02d}:00"
        f"{'' if cfg['scheduled_sweep'] else ' AUTO-RUN OFF'}{retry} "
        f"batch={cfg['batch_size']}/{cfg['spacing_seconds']:.0f}s"
        f"{extras}{tiers}"
    )

    stale = f"STALE NOW {live.get('total', 0)}"
    if by_acct:
        stale += f" | {by_acct}"
    stale += f"\nage(runs): {age_str}"
    if live.get("error"):
        stale += f"\naudit error: {live['error']}"

    body = "\n".join([
        head,
        stale,
        format_run_record("last sweep", watchlist.get("last_sweep")),
        format_run_record("last retry", watchlist.get("last_retry")),
    ])
    if len(body) > STATUS_MAX_CHARS:
        body = body[:STATUS_MAX_CHARS - 4].rstrip() + " ..."
    return body


def live_stale_summary() -> dict:
    """Audit staleness RIGHT NOW, for the status action.

    `last_sweep` carries a snapshot taken before that sweep fanned out, so it
    can be up to a day old and says nothing about the current state -- which is
    an easy way to misread the system entirely. This gives the live picture,
    broken down per account and by how long things have been stale.
    """
    out = {"total": 0, "by_account": {}, "by_age": {}, "error": None}
    try:
        data = get_watchlist(force=True)
        pks = [int(k) for k in data.get("series", {}).keys() if str(k).isdigit()]
        if not pks:
            return out
        rows = _stale_rows(pks)
        out["total"] = len(rows)
        counts = {}
        for row in rows:
            name = row.get("m3u_account__name")
            counts[name] = counts.get(name, 0) + 1
        out["by_account"] = counts
        out["by_age"] = _stale_age_buckets(rows)
    except Exception as exc:
        out["error"] = _safe_err(exc)
        logger.debug("[VOD-SWEEP] live stale audit failed (ignored)", exc_info=True)
    return out


def run_sweep_impl(progress=None) -> dict:
    """Refresh every relation of each DUE watched series (all of them with
    tiering off), per carrying XC account, by enqueuing the CORE
    batch_refresh_series_episodes task. Runs inline in the calling process
    (the beat task's worker, or the action's). Fail-open; safe to call from
    anywhere. `progress` is the action context's `report_progress`, if any.

    Takes the run lock, so a second sweep or manual retry started while this
    one is still deciding and dispatching returns at once instead.
    """
    from django.db import close_old_connections

    summary = {
        "at": _now_local().strftime("%Y-%m-%d %H:%M:%S"),
        # Machine-readable counterpart to `at`: the staleness cutoff is derived
        # from this, and parsing the localized display string back would be
        # both fragile and ambiguous across DST.
        "at_epoch": time.time(),
        "watched": 0, "accounts": 0, "tasks": 0, "pruned": 0,
        "spread_seconds": 0, "stale_total": 0, "stale_by_account": {},
        "skipped_accounts": [], "auto_retry_passes": 0, "skipped": None,
    }
    lock = None
    try:
        if not is_enabled():
            summary["skipped"] = "plugin disabled"
            return summary
        lock = _acquire_run_lock()
        if lock is None:
            summary["skipped"] = RUN_LOCK_BUSY
            logger.info("[VOD-SWEEP] sweep not started: %s", RUN_LOCK_BUSY)
            return summary
        _progress(progress, 5, "Reading the watchlist")

        cfg = _load_config(force=True)
        before = get_watchlist(force=True)
        before_pks = [int(k) for k in before.get("series", {}).keys() if str(k).isdigit()]
        visible = _visible_bumps(before_pks) if before_pks else {}
        summary["pruned"] = _prune_expired(cfg["ttl_seconds"], visible=visible)

        data = get_watchlist(force=True)
        pks = [int(k) for k in data.get("series", {}).keys() if str(k).isdigit()]
        summary["watched"] = len(pks)
        if not pks:
            _record_sweep_state(
                summary, due_pairs={}, misses={},
                airing=airing_record({}, summary["at_epoch"]) if cfg["tiered"] else None)
            _write_debug_file(last_sweep=summary)
            logger.info("[VOD-SWEEP] sweep: watchlist empty, nothing to do")
            return summary

        # Health check: relations of watched series that didn't refresh last cycle
        # (surfaces a silently-failing provider before we fan out again).
        try:
            stale = _stale_by_account(pks)
            summary["stale_by_account"] = stale
            summary["stale_total"] = sum(stale.values())
            if summary["stale_total"]:
                logger.warning(
                    "[VOD-SWEEP] %s watched relation(s) not episode-refreshed "
                    "since the previous sweep (provider errors last cycle, or "
                    "not yet swept): %s",
                    summary["stale_total"], stale,
                )
        except Exception:
            logger.debug("[VOD-SWEEP] staleness audit failed (ignored)", exc_info=True)

        # Decide what is due (see "Tiered refresh").
        _progress(progress, 20, "Deciding what is due")
        rows = _relation_rows(pks)
        names = {r["m3u_account_id"]: r.get("m3u_account__name") for r in rows}
        prev_due = data.get("due") or {}
        misses = update_misses(prev_due.get("pairs"), prev_due.get("at_epoch"),
                               rows, data.get("misses"))
        today = _now_local().date()
        now_epoch = time.time()
        if cfg["tiered"]:
            signals = _series_signals(pks)
            items = _read_tmdb_cache()["items"] if cfg["tmdb_key"] else {}
            airing_states, hot_counts = classify_airing(
                pks, signals, items, cfg, today, now_epoch)
            hot = set(airing_states)
            airing = airing_record(airing_states, summary["at_epoch"])
            summary["tmdb_known"] = hot_counts["known"]
            summary["tmdb_ids"] = sum(
                1 for s in signals.values() if _norm_tmdb_id(s.get("tmdb_id")))
            summary["tmdb_mismatch"] = hot_counts["mismatch"]
        else:
            hot = set()
            airing = None
        due, noisy = compute_due(rows, hot, cfg, today, now_epoch,
                                 pending_new=data.get("pending_new") or (),
                                 misses=misses)
        counts = {}
        for tier in due.values():
            counts[tier] = counts.get(tier, 0) + 1
        summary["due"] = counts
        summary["due_pairs"] = len(due)
        if noisy:
            summary["noisy_accounts"] = sorted(str(names.get(a, a)) for a in noisy)
            logger.warning(
                "[VOD-SWEEP] ignoring provider change dates this run for %s: "
                "too many relations changed at once to be real news",
                summary["noisy_accounts"],
            )
        by_account, rank = due_by_account(due, misses)
        due_pairs = {_pair_key(a, s): t for (a, s), t in due.items()}

        # Pre-flight each account before fanning out: one request apiece saves
        # hundreds of doomed refreshes when a provider's panel is down. A
        # skipped account's pairs stay in the due set, so they read as stale
        # and are carried into the next run.
        _progress(progress, 50, "Checking providers")
        by_account = _filter_reachable(by_account, summary, names)
        summary["accounts"] = len(by_account)

        _progress(progress, 80, "Queueing refreshes")
        summary["tasks"], summary["spread_seconds"] = _dispatch_refresh(
            by_account, cfg["batch_size"], cfg["spacing_seconds"], rank=rank,
        )
        dispatched = {s for sids in by_account.values() for s in sids}

        # Start the auto-retry chain. It must not audit until this sweep's
        # tasks have actually RUN -- they carry countdowns up to spread_seconds
        # -- so the first pass waits out the spread plus a settle margin. The
        # sweep's own dispatch and pre-flight count as the chain's first
        # observation: a provider unreachable now is already on its first
        # strike. Recorded in the summary so "was a retry armed?" is
        # answerable after the fact rather than only inferable from logs.
        # Writing the chain (None when off) also retires any older one.
        chain = None
        if cfg["auto_retry"] and cfg["retry_passes"] >= 1:
            chain, _ = chain_record(
                new_chain(summary["at_epoch"]),
                {str(a): len(s) for a, s in by_account.items() if s},
                [str(a) for a in summary["skipped_accounts"]],
                {str(a): n for a, n in names.items() if n},
                time.time(),
            )
            delay = quiet_adjusted_delay(
                cfg["quiet_window"], _now_local(),
                summary["spread_seconds"] + RETRY_SETTLE_SECONDS,
            )
            if schedule_auto_retry(1, delay, sweep_at=summary["at_epoch"],
                                   reason="after sweep"):
                summary["auto_retry_passes"] = cfg["retry_passes"]
                chain["next_at"] = time.time() + delay
            else:
                chain["done"] = "could not schedule"

        # Keep the TMDB cache current for the NEXT run, after this run's
        # refreshes are queued so a slow TMDB never delays them.
        if cfg["tiered"] and cfg["tmdb_key"]:
            schedule_tmdb_refresh(TMDB_FIRST_DELAY_SECONDS, reason="after sweep")

        _record_sweep_state(summary, due_pairs=due_pairs, misses=misses,
                            dispatched=dispatched, chain=chain, airing=airing)
        _write_debug_file(last_sweep=summary)
        logger.info(
            "[VOD-SWEEP] sweep done: %s watched, %s due %s, %s account(s), %s "
            "task(s) spread over ~%ss, %s pruned, %s stale before",
            summary["watched"], summary["due_pairs"], summary["due"],
            summary["accounts"], summary["tasks"], summary["spread_seconds"],
            summary["pruned"], summary["stale_total"],
        )
        return summary
    except Exception:
        logger.exception("[VOD-SWEEP] sweep failed (ignored)")
        return summary
    finally:
        _release_run_lock(lock)
        try:
            close_old_connections()
        except Exception:
            pass


# --------------------------------------------------------------------------- #
# Retry chain: until done, per-account give-up, optional quiet window (1.2.0)
# --------------------------------------------------------------------------- #
#
# 1.1.x made a fixed two passes after the sweep. With a flaky provider that
# left a tail for the operator to clear by hand, five clicks on a bad day. Now
# the chain keeps going while anything is stale, and stops on its own when:
#   * nothing is stale;
#   * everything still stale belongs to accounts it has given up on for the
#     day (see UNREACHABLE_STRIKES_TO_GIVE_UP / LOW_PROGRESS_PASSES);
#   * the daily pass cap is reached, or the chain is older than
#     CHAIN_MAX_AGE_SECONDS;
#   * a newer sweep (or Clear watchlist) has replaced it.
# The chain's state lives in the watchlist row under "chain", keyed to the
# sweep that started it, so a pass from a superseded chain recognizes itself
# and stops instead of running alongside the new one. Account ids are string
# keys throughout: the row is JSON, and int keys come back as strings.

def parse_quiet_window(text):
    """'HH:MM-HH:MM' -> (start_minute, end_minute) of the day, else None.

    May wrap past midnight ('23:30-00:30'). Empty, malformed, or equal ends
    all mean "no window": a typo must not silently stop every retry.
    """
    import re
    m = re.fullmatch(r"\s*(\d{1,2}):(\d{2})\s*-\s*(\d{1,2}):(\d{2})\s*", str(text or ""))
    if not m:
        return None
    h1, m1, h2, m2 = (int(x) for x in m.groups())
    if h1 > 23 or h2 > 23 or m1 > 59 or m2 > 59:
        return None
    start, end = h1 * 60 + m1, h2 * 60 + m2
    return None if start == end else (start, end)


def quiet_wait_seconds(window, now_dt):
    """Seconds from `now_dt` until the quiet window ends; 0 outside it."""
    if not window:
        return 0
    s, e = window[0] * 60, window[1] * 60
    sec = now_dt.hour * 3600 + now_dt.minute * 60 + now_dt.second
    if s < e:
        return (e - sec) if s <= sec < e else 0
    if sec >= s:                      # wraps midnight, before 00:00
        return 86400 - sec + e
    return (e - sec) if sec < e else 0


def quiet_adjusted_delay(window, now_dt, delay):
    """`delay`, pushed past the quiet window if the pass would start in it."""
    from datetime import timedelta
    delay = max(0, int(delay))
    if not window:
        return delay
    return delay + quiet_wait_seconds(window, now_dt + timedelta(seconds=delay))


def new_chain(sweep_at):
    return {"sweep_at": sweep_at, "pass": 0, "sent": {}, "strikes": {},
            "low": {}, "next_try": {}, "gave_up": {}, "names": {},
            "next_at": None, "done": None}


def chain_assess(chain, stale_by_id, now):
    """Before a pass: score the previous pass's progress per account, and
    pick the accounts to leave out of this one.

    `chain["sent"]` is what the previous pass (or the sweep) dispatched per
    account; whatever of it is still stale now did not clear. Returns
    (chain, exclude_ids, held_ids, newly_given_up_ids). Held = unreachable
    last time and still inside its backoff.
    """
    low = dict(chain.get("low") or {})
    gave_up = dict(chain.get("gave_up") or {})
    newly = []
    for aid, n in (chain.get("sent") or {}).items():
        n = int(n or 0)
        if aid in gave_up or n <= 0:
            continue
        left = min(n, int(stale_by_id.get(aid, 0) or 0))
        if (n - left) / float(n) < LOW_PROGRESS_SHARE:
            low[aid] = int(low.get(aid, 0)) + 1
            if low[aid] >= LOW_PROGRESS_PASSES:
                gave_up[aid] = "no progress"
                newly.append(aid)
        else:
            low.pop(aid, None)
    held = sorted(
        a for a, t in (chain.get("next_try") or {}).items()
        if a not in gave_up and stale_by_id.get(a) and float(t) > now
    )
    chain = dict(chain, low=low, gave_up=gave_up)
    return chain, set(gave_up) | set(held), held, newly


def chain_record(chain, dispatched_by_id, unreachable_ids, names, now):
    """After a pass: remember what went out (scored by the next pass) and
    count pre-flight failures. Returns (chain, newly_given_up_ids).

    An unreachable account is retried after a growing backoff rather than on
    the next quick pass, so "3 strikes" spans ~90 minutes of real outage, and
    a panel that is down briefly is not given up on in a quarter of an hour.
    """
    strikes = dict(chain.get("strikes") or {})
    next_try = dict(chain.get("next_try") or {})
    gave_up = dict(chain.get("gave_up") or {})
    newly = []
    for aid in dispatched_by_id:
        strikes.pop(aid, None)
        next_try.pop(aid, None)
    for aid in unreachable_ids:
        strikes[aid] = int(strikes.get(aid, 0)) + 1
        if strikes[aid] >= UNREACHABLE_STRIKES_TO_GIVE_UP:
            gave_up[aid] = "unreachable"
            next_try.pop(aid, None)
            newly.append(aid)
        else:
            next_try[aid] = now + UNREACHABLE_BACKOFF_SECONDS * 2 ** (strikes[aid] - 1)
    known = dict(chain.get("names") or {})
    known.update({str(k): str(v) for k, v in (names or {}).items() if v})
    chain = dict(chain, sent={a: int(n) for a, n in dispatched_by_id.items() if n},
                 strikes=strikes, next_try=next_try, gave_up=gave_up, names=known)
    return chain, newly


def chain_next(chain, stale_by_id, spread, passes_done, max_passes, now):
    """Whether to run another pass, and when: (delay_seconds | None, reason).

    `stale_by_id` is this pass's audit, taken before it dispatched.
    """
    gave_up = chain.get("gave_up") or {}
    open_ids = [a for a, n in stale_by_id.items() if n and a not in gave_up]
    if not open_ids:
        return None, ("gave up on the rest" if any(stale_by_id.values())
                      else "nothing stale")
    if passes_done >= max_passes:
        return None, "pass cap reached"
    if chain.get("sent"):
        # Wait out this pass's own dispatch spread before auditing again.
        return int(spread) + RETRY_SETTLE_SECONDS, "retrying"
    # Nothing went out: every open account is unreachable or backing off, so
    # sleep until the first one is due rather than spending passes on it.
    tries = [float(t) for a, t in (chain.get("next_try") or {}).items() if a in open_ids]
    wait = (min(tries) - now) if tries else 0
    return max(RETRY_SETTLE_SECONDS, int(wait)), "waiting on unreachable"


def _chain_names(chain, ids):
    names = chain.get("names") or {}
    return [names.get(a, a) for a in sorted(ids)]


def _set_chain(sweep_at, chain, summary=None) -> bool:
    """Persist chain state (and, with `summary`, the pass's retry record in the
    same write), but only if the chain is still the current one. Returns False
    when a newer sweep or Clear watchlist has replaced it."""
    ok = {"v": False}

    def _mut(data):
        current = data.get("chain")
        if not isinstance(current, dict) or current.get("sweep_at") != sweep_at:
            return False
        data["chain"] = chain
        if summary is not None:
            data["last_retry"] = summary
        ok["v"] = True
        return True
    _mutate_watchlist(_mut)
    return ok["v"]


def schedule_auto_retry(pass_no, after_seconds, sweep_at=None, reason="sweep") -> bool:
    """Dispatch auto-retry pass `pass_no` of the chain started by the sweep at
    `sweep_at`, `after_seconds` from now.

    Routed to the configured plugin-capable queue: a plugin `@shared_task` sent
    to the default prefork queue is rejected outright by that worker's consumer
    ("Received unregistered task"), which is the constraint this plugin has
    been built around from the start. Fail-open -- if dispatch fails the sweep
    itself is unaffected and the manual action still exists.
    """
    try:
        pass_no = int(pass_no)
    except (TypeError, ValueError):
        return False
    if pass_no < 1:
        return False
    try:
        cfg = _load_config()
        queue = cfg["schedule_queue"]
        countdown = max(0, int(after_seconds))
        run_retry.apply_async(
            args=[pass_no, sweep_at], countdown=countdown, queue=queue,
        )
        logger.info(
            "[VOD-SWEEP] auto-retry: pass %s queued after %ss on queue '%s' (%s)",
            pass_no, countdown, queue, reason,
        )
        return True
    except Exception as exc:
        logger.warning("[VOD-SWEEP] could not schedule auto-retry: %s", exc)
        return False


@shared_task(name=RETRY_TASK_PATH)
def run_retry(pass_no=1, sweep_at=None):
    """One auto-retry pass, then schedule the next if it is still worth doing.

    See the section comment above for when the chain stops. A clean day costs
    a single audit and no provider calls at all.
    """
    try:
        pass_no = max(1, int(pass_no))
    except (TypeError, ValueError):
        pass_no = 1
    out = {"skipped": None, "pass": pass_no}
    try:
        if sweep_at is None:
            # Queued by a version before 1.2.0's chain (args = passes left).
            out["skipped"] = "superseded"
            logger.info("[VOD-SWEEP] auto-retry: pass from an older chain, ignored")
            return out
        cfg = _load_config(force=True)
        chain = get_watchlist(force=True).get("chain")
        if not isinstance(chain, dict) or chain.get("sweep_at") != sweep_at:
            out["skipped"] = "superseded"
            logger.info("[VOD-SWEEP] auto-retry: chain superseded by a newer sweep, stopping")
            return out
        if chain.get("done") or int(chain.get("pass") or 0) >= pass_no:
            out["skipped"] = "already run"   # duplicate delivery
            return out
        now = time.time()

        def _finish(reason):
            _set_chain(sweep_at, dict(chain, done=reason, next_at=None))
            logger.info("[VOD-SWEEP] auto-retry: chain ended (%s)", reason)
            out["skipped"] = reason
            return out

        if not cfg["auto_retry"] or cfg["retry_passes"] < 1:
            return _finish("auto-retry turned off")
        if now - float(sweep_at) > CHAIN_MAX_AGE_SECONDS:
            return _finish("chain too old")
        wait = quiet_wait_seconds(cfg["quiet_window"], _now_local())
        if wait:
            # Not a pass: same number, re-queued for when the window ends.
            if schedule_auto_retry(pass_no, wait, sweep_at=sweep_at, reason="quiet window"):
                _set_chain(sweep_at, dict(chain, next_at=now + wait))
                out["skipped"] = "quiet window"
                return out
            return _finish("could not schedule")

        state = {"chain": chain, "held": [], "newly": []}

        def _hook(stale_by_id):
            c, exclude, held, newly = chain_assess(state["chain"], stale_by_id, now)
            state.update(chain=c, held=held, newly=newly)
            return exclude

        summary = retry_stale_impl(
            trigger=f"auto {pass_no}/{cfg['retry_passes']}", chain_hook=_hook,
        )
        if summary.get("skipped") in ("plugin disabled", "watchlist empty"):
            return _finish(summary["skipped"])

        c, newly = chain_record(
            state["chain"],
            summary.get("dispatched_by_id") or {},
            [str(a) for a in summary.get("skipped_accounts") or []],
            summary.get("names_by_id") or {},
            time.time(),
        )
        c["pass"] = pass_no
        given_up = state["newly"] + newly
        if given_up:
            logger.warning(
                "[VOD-SWEEP] auto-retry: giving up for today on %s (%s); their "
                "relations stay stale for tomorrow's sweep or a manual retry",
                _chain_names(c, given_up),
                ", ".join(sorted({c["gave_up"][a] for a in given_up})),
            )
        delay, reason = chain_next(c, summary.get("stale_by_id") or {},
                                   summary.get("spread_seconds", 0), pass_no,
                                   cfg["retry_passes"], time.time())
        if delay is not None:
            delay = quiet_adjusted_delay(cfg["quiet_window"], _now_local(), delay)
            if schedule_auto_retry(pass_no + 1, delay, sweep_at=sweep_at, reason=reason):
                c["next_at"] = time.time() + delay
                summary["next"] = _fmt_epoch(c["next_at"])[11:16]
            else:
                c["done"], c["next_at"] = "could not schedule", None
        else:
            c["done"], c["next_at"] = reason, None
            summary["done"] = True
            logger.info(
                "[VOD-SWEEP] auto-retry: chain complete after %s pass(es) (%s); "
                "%s relation(s) still stale %s",
                pass_no, reason, summary.get("stale_total"),
                summary.get("stale_by_account"),
            )
        if c.get("gave_up"):
            summary["gave_up_names"] = _chain_names(c, c["gave_up"])
        if state["held"]:
            summary["held_names"] = _chain_names(c, state["held"])
        if not _set_chain(sweep_at, c, summary):
            logger.info("[VOD-SWEEP] auto-retry: chain superseded mid-pass")
        return summary
    except Exception:
        logger.exception("[VOD-SWEEP] auto-retry pass failed (ignored)")
        return out


# --------------------------------------------------------------------------- #
# Stale-retry pass (manual, cheap counterpart to a full sweep)
# --------------------------------------------------------------------------- #

def retry_stale_impl(trigger="manual", chain_hook=None, progress=None) -> dict:
    """Re-refresh ONLY the relations currently flagged stale.

    Why this exists: a provider panel that fails a fraction of its requests at
    random leaves a different slice of relations unrefreshed each pass. Because
    those failures are independent, re-attempting just the stragglers clears
    most of them -- and the stale set is normally a small fraction of the
    watchlist, so it costs a fraction of a full sweep. Repeat it and the
    remainder shrinks geometrically.

    It does NOT touch the daily Redis claim, so it can never suppress the
    scheduled sweep. Fail-open throughout, like every other path here.

    `chain_hook` is the auto-retry chain's: called with this audit's stale
    counts per account id, it returns the account ids to leave out (given up
    on, or backing off after a failed pre-flight). With a hook the caller
    records the result, together with its chain state. A manual retry passes
    none, so it always tries every account: the operator asked for it.

    A manual retry (no hook) takes the run lock, like the sweep. Chain passes
    don't: they are queued by the chain itself, never by a click, and one
    landing beside a manual run only re-sends refreshes, which is harmless.
    """
    from django.db import close_old_connections

    summary = {
        "at": _now_local().strftime("%Y-%m-%d %H:%M:%S"),
        "trigger": trigger,
        "stale_total": 0, "stale_by_account": {}, "stale_by_age": {},
        "retried_series": 0, "accounts": 0, "tasks": 0, "spread_seconds": 0,
        "skipped_accounts": [], "skipped": None,
        # Per account id, for the chain (names can collide or change).
        "stale_by_id": {}, "dispatched_by_id": {}, "names_by_id": {},
    }
    record = _record_retry_result if chain_hook is None else (lambda _s: None)
    lock = ""
    try:
        if not is_enabled():
            summary["skipped"] = "plugin disabled"
            return summary
        if chain_hook is None:
            lock = _acquire_run_lock()
            if lock is None:
                summary["skipped"] = RUN_LOCK_BUSY
                logger.info("[VOD-SWEEP] retry not started: %s", RUN_LOCK_BUSY)
                return summary
        _progress(progress, 5, "Finding stale relations")

        cfg = _load_config(force=True)
        data = get_watchlist(force=True)
        pks = [int(k) for k in data.get("series", {}).keys() if str(k).isdigit()]
        if not pks:
            summary["skipped"] = "watchlist empty"
            logger.info("[VOD-SWEEP] retry: watchlist empty, nothing to do")
            return summary

        # Audited fresh on every call, BEFORE dispatching -- so clicking retry
        # again after the previous pass has drained is how you read its result.
        # Broken out per account because a skipped (unreachable) provider keeps
        # its whole backlog, which would otherwise mask a real improvement
        # elsewhere in the total.
        rows = _stale_rows(pks)
        counts, by_id = {}, {}
        for row in rows:
            name = row.get("m3u_account__name")
            counts[name] = counts.get(name, 0) + 1
            aid = str(row.get("m3u_account_id"))
            by_id[aid] = by_id.get(aid, 0) + 1
        summary["stale_by_account"] = counts
        summary["stale_by_id"] = by_id
        summary["stale_total"] = len(rows)
        summary["stale_by_age"] = _stale_age_buckets(rows)
        # Worst-stale first: the longest-suffering relations are dispatched in
        # the earliest chunks. Rows are reused so the audit and the retry set
        # are guaranteed to describe the same instant.
        by_account = _stale_series_by_account(pks, rows=rows)
        if not by_account:
            summary["skipped"] = "nothing stale"
            record(summary)
            logger.info("[VOD-SWEEP] retry: nothing stale, nothing to do")
            return summary

        names = {r.get("m3u_account_id"): r.get("m3u_account__name") for r in rows}
        summary["names_by_id"] = {str(k): v for k, v in names.items() if v}
        if chain_hook is not None:
            exclude = chain_hook(dict(by_id)) or set()
            by_account = {a: s for a, s in by_account.items() if str(a) not in exclude}
        _progress(progress, 40, "Checking providers")
        by_account = _filter_reachable(by_account, summary, names)
        summary["accounts"] = len(by_account)
        summary["retried_series"] = sum(len(v) for v in by_account.values())
        summary["dispatched_by_id"] = {str(a): len(s) for a, s in by_account.items() if s}

        _progress(progress, 80, "Queueing refreshes")
        summary["tasks"], summary["spread_seconds"] = _dispatch_refresh(
            by_account, cfg["batch_size"], cfg["spacing_seconds"],
        )
        record(summary)
        logger.info(
            "[VOD-SWEEP] retry done: %s stale relation(s) %s, retried %s series "
            "across %s account(s), %s task(s) spread over ~%ss",
            summary["stale_total"], summary["stale_by_age"],
            summary["retried_series"], summary["accounts"],
            summary["tasks"], summary["spread_seconds"],
        )
        return summary
    except Exception:
        logger.exception("[VOD-SWEEP] retry failed (ignored)")
        return summary
    finally:
        _release_run_lock(lock)
        try:
            close_old_connections()
        except Exception:
            pass


# --------------------------------------------------------------------------- #
# TMDB lookups (background; keeps the schedule cache current)
# --------------------------------------------------------------------------- #
# TMDB decides refresh CADENCE only. It never adds or removes a watched series:
# only the client's syncs say what is followed. The sweep reads the cache from
# earlier runs, so a slow or unreachable TMDB never delays a refresh, and any
# series without a usable entry falls back to stored air dates.

class TmdbAuthError(Exception):
    pass


class TmdbRateLimited(Exception):
    pass


def _tmdb_err(exc) -> str:
    """Error text safe to log: `requests` puts the full URL -- api_key query
    parameter included -- into its connection errors."""
    import re
    msg = re.sub(r"api_key=[^&\s'\"]+", "api_key=***", str(exc))
    msg = re.split(r"\s(?:for|with) url", msg)[0].strip()
    return f"{type(exc).__name__}: {msg[:80]}" if msg else type(exc).__name__


def _tmdb_fetch(tmdb_id, key) -> dict:
    """One TMDB TV lookup -> a compact cache entry (without `f`).

    Accepts either credential TMDB issues: a v4 read-access token (sent as a
    bearer header) or a v3 API key (sent as a query parameter).
    """
    import requests
    headers = {"Accept": "application/json"}
    params = {}
    if key.startswith("eyJ"):
        headers["Authorization"] = f"Bearer {key}"
    else:
        params["api_key"] = key
    resp = requests.get(f"{TMDB_API_BASE}/tv/{tmdb_id}", params=params,
                        headers=headers, timeout=TMDB_TIMEOUT_SECONDS)
    if resp.status_code == 404:
        return {"err": "not_found"}
    if resp.status_code in (401, 403):
        raise TmdbAuthError(f"HTTP {resp.status_code}")
    if resp.status_code == 429:
        raise TmdbRateLimited("HTTP 429")
    resp.raise_for_status()
    d = resp.json() or {}
    first = str(d.get("first_air_date") or "")
    return {
        "name": d.get("name"),
        "oname": d.get("original_name"),
        "year": int(first[:4]) if first[:4].isdigit() else None,
        "st": d.get("status"),
        "last": (d.get("last_episode_to_air") or {}).get("air_date"),
        "next": (d.get("next_episode_to_air") or {}).get("air_date"),
    }


def tmdb_lookups_due(tmdb_ids, items, today, now_epoch, aired_days):
    """TMDB ids whose cache entry is missing or past its re-check time.

    Never-looked-up ids first, then the longest-unchecked.
    """
    due = []
    for tid in tmdb_ids:
        entry = items.get(tid)
        if not entry:
            due.append((0, 0.0, tid))
            continue
        fetched = float(entry.get("f") or 0)
        if now_epoch - fetched >= tmdb_recheck_seconds(entry, today, aired_days):
            due.append((1, fetched, tid))
    return [tid for _, _, tid in sorted(due)]


def schedule_tmdb_refresh(after_seconds=0, reason="") -> bool:
    """Queue a TMDB lookup run on the plugin-capable queue (fail-open)."""
    try:
        cfg = _load_config()
        run_tmdb_refresh.apply_async(
            countdown=max(0, int(after_seconds)), queue=cfg["schedule_queue"],
        )
        logger.info("[VOD-SWEEP] TMDB lookups queued in %ss (%s)", int(after_seconds), reason)
        return True
    except Exception as exc:
        logger.warning("[VOD-SWEEP] could not queue TMDB lookups: %s", _safe_err(exc))
        return False


@shared_task(name=TMDB_TASK_PATH)
def run_tmdb_refresh():
    return tmdb_refresh_impl()


def tmdb_refresh_impl() -> dict:
    """Refresh up to TMDB_BATCH stale cache entries; re-queue while more are
    due and the day's budget lasts. Stops at once on a rejected key or a rate
    limit. Fail-open throughout."""
    from django.db import close_old_connections
    summary = {"looked_up": 0, "remaining": 0, "stopped": None, "skipped": None}
    try:
        if not is_enabled():
            summary["skipped"] = "plugin disabled"
            return summary
        cfg = _load_config(force=True)
        key = cfg["tmdb_key"]
        if not key or not cfg["tiered"]:
            summary["skipped"] = "no TMDB key" if not key else "tiers off"
            return summary
        data = get_watchlist(force=True)
        pks = [int(k) for k in data.get("series", {}).keys() if str(k).isdigit()]
        signals = _series_signals(pks)
        ids = sorted({t for t in (_norm_tmdb_id(s.get("tmdb_id")) for s in signals.values()) if t})
        cache = _read_tmdb_cache()
        items, meta = cache["items"], cache["meta"]
        today = _now_local().date()
        now = time.time()
        day = today.isoformat()
        used = int(meta.get("count") or 0) if meta.get("day") == day else 0
        due = tmdb_lookups_due(ids, items, today, now, cfg["hot_aired_days"])
        budget = max(0, min(TMDB_BATCH, TMDB_DAILY_CAP - used))

        updates = {}
        done = 0
        for tid in due[:budget]:
            try:
                entry = _tmdb_fetch(tid, key)
            except TmdbAuthError as exc:
                summary["stopped"] = "TMDB rejected the key"
                meta["auth_error"] = str(exc)
                logger.warning("[VOD-SWEEP] TMDB rejected the API key (%s); "
                               "falling back to stored air dates", exc)
                break
            except TmdbRateLimited:
                summary["stopped"] = "rate limited"
                logger.warning("[VOD-SWEEP] TMDB rate limit hit; resuming next run")
                break
            except Exception as exc:
                entry = {"err": "error"}
                logger.debug("[VOD-SWEEP] TMDB lookup %s failed: %s", tid, _tmdb_err(exc))
            entry["f"] = time.time()
            updates[tid] = entry
            done += 1
            if len(updates) >= TMDB_SAVE_EVERY:
                _write_tmdb_cache(updates, {"day": day, "count": used + done})
                updates = {}
            if TMDB_SPACING_SECONDS > 0:
                time.sleep(TMDB_SPACING_SECONDS)
        if summary["stopped"] != "TMDB rejected the key":
            meta.pop("auth_error", None)
        _write_tmdb_cache(updates, {
            "day": day, "count": used + done, "last_run": time.time(),
            "auth_error": meta.get("auth_error"),
        })
        summary["looked_up"] = done
        summary["remaining"] = max(0, len(due) - done)
        if (summary["remaining"] and not summary["stopped"]
                and used + done < TMDB_DAILY_CAP and done):
            schedule_tmdb_refresh(5, reason="more lookups due")
        logger.info("[VOD-SWEEP] TMDB: %s looked up, %s still due%s", done,
                    summary["remaining"],
                    f" ({summary['stopped']})" if summary["stopped"] else "")
        return summary
    except Exception:
        logger.exception("[VOD-SWEEP] TMDB refresh failed (ignored)")
        return summary
    finally:
        try:
            close_old_connections()
        except Exception:
            pass


def tmdb_status(cfg, watchlist) -> str:
    """Short TMDB state for Show status: 'off', 'BAD KEY', or
    '<known>/<with id>' (usable entries / watched series carrying a TMDB id)
    as of the last sweep."""
    if not cfg.get("tmdb_key"):
        return "off"
    if _read_tmdb_cache()["meta"].get("auth_error"):
        return "BAD KEY"
    last = (watchlist or {}).get("last_sweep") or {}
    if last.get("tmdb_ids") is None:
        return "pending"
    return f"{last.get('tmdb_known', 0)}/{last.get('tmdb_ids', 0)}"


# --------------------------------------------------------------------------- #
# Beat schedule (primary daily trigger, routed to the plugin-capable queue)
# --------------------------------------------------------------------------- #

def ensure_schedule() -> bool:
    """Create/update the daily beat PeriodicTask for `run_sweep`, routed to the
    plugin-capable queue -- or remove it if the scheduled sweep is disabled.
    Idempotent and fail-open. Returns True if the schedule is now present."""
    try:
        cfg = _load_config(force=True)
        if not cfg["scheduled_sweep"]:
            remove_schedule()
            logger.info("[VOD-SWEEP] auto-run daily sweep disabled (tick-only)")
            return False

        from core.scheduling import create_or_update_periodic_task
        hour = cfg["sweep_hour"]
        queue = cfg["schedule_queue"]
        task = create_or_update_periodic_task(
            task_name=SWEEP_PERIODIC_NAME,
            celery_task_path=SWEEP_TASK_PATH,
            cron_expression=f"0 {hour} * * *",
            enabled=True,
        )
        # Route to the queue whose worker actually loads plugins. Without this the
        # task lands on the default (prefork) queue and is rejected as unregistered.
        try:
            if task is not None and getattr(task, "queue", None) != queue:
                task.queue = queue
                task.save(update_fields=["queue"])
        except Exception as exc:
            logger.warning("[VOD-SWEEP] could not route schedule to queue '%s': %s", queue, exc)
        logger.info(
            "[VOD-SWEEP] scheduled daily sweep at %02d:00 (system TZ) on queue '%s'",
            hour, queue,
        )
        return True
    except Exception as exc:
        logger.warning("[VOD-SWEEP] could not create beat schedule: %s", exc)
        return False


def remove_schedule() -> bool:
    try:
        from core.scheduling import delete_periodic_task
        delete_periodic_task(SWEEP_PERIODIC_NAME)
        return True
    except Exception as exc:
        logger.debug("[VOD-SWEEP] schedule removal skipped: %s", exc)
        return False


# --------------------------------------------------------------------------- #
# Install / uninstall
# --------------------------------------------------------------------------- #

def install(manage_schedule=None) -> bool:
    """Install the observation monkeypatch (and register the plugin task, which
    happens simply by importing this module). Idempotent and reload-safe.

    manage_schedule: True -> also create/refresh the beat schedule (e.g. on
    enable); None -> only touch the schedule in the master process at import time
    (so a container restart re-establishes it without every worker racing on it).
    """
    global _orig_xc_get_series_info, _ACTIVE

    try:
        from apps.output import views as output_views
    except Exception as exc:
        logger.error("[VOD-SWEEP] could not import apps.output.views: %s", exc)
        return False

    if not hasattr(output_views, "xc_get_series_info"):
        logger.error("[VOD-SWEEP] views.xc_get_series_info missing -- not patching.")
        return False

    try:
        from apps.vod.tasks import batch_refresh_series_episodes  # noqa: F401
    except Exception as exc:
        logger.error("[VOD-SWEEP] batch_refresh_series_episodes not importable (%s).", exc)
        return False

    try:
        cur = output_views.xc_get_series_info
        if not getattr(cur, _PATCH_TAG, False):
            _orig_xc_get_series_info = cur
        setattr(patched_xc_get_series_info, _PATCH_TAG, True)
        output_views.xc_get_series_info = patched_xc_get_series_info
        _ACTIVE = True
        logger.info("[VOD-SWEEP] installed observation patch in worker pid=%s", os.getpid())
    except Exception as exc:
        logger.exception("[VOD-SWEEP] install failed: %s", exc)
        uninstall(remove_sched=False)
        return False

    # Create/refresh (or remove, per config) the beat schedule. On enable we do
    # it authoritatively; at import we do it only in the master process so a
    # restart re-establishes it without every worker racing on the same row.
    try:
        want = manage_schedule
        if want is None:
            try:
                from dispatcharr.app_initialization import should_skip_initialization
                want = not should_skip_initialization()
            except Exception:
                want = False
        if want:
            ensure_schedule()
    except Exception:
        logger.debug("[VOD-SWEEP] schedule setup skipped", exc_info=True)

    return True


def _core_manages_schedules():
    """True if core suspends/restores plugin schedules itself (0.33.0+).

    Detected by PluginConfig.suspended_schedules, the field that feature
    stores its state in. None if it can't be told.
    """
    try:
        from apps.plugins.models import PluginConfig
    except Exception:
        return None
    return _model_has_field(PluginConfig, "suspended_schedules")


def stop_for_reason(reason=None) -> bool:
    """Plugin.stop(): revert the patch, and decide whether the schedule row goes.

    Core passes the reason in the stop context ("disable", "delete", "reload").
    The row is deleted only where nothing else would bring it back or remove it:

      * delete  -> always remove (on 0.32.0 nothing else would).
      * reload  -> keep. Reload stops every plugin and re-imports it, and the
                   import only recreates the row in ONE web worker -- so
                   deleting here could leave no daily schedule until a restart.
      * disable -> keep where core suspends and restores plugin schedules
                   (0.33.0+): deleting would leave it nothing to restore.
                   Older releases: remove, as before.
      * unknown -> remove, the pre-1.1.1 behavior.

    A kept row firing while the plugin is disabled is harmless: the sweep
    checks the enabled flag first and no-ops.
    """
    if reason == "reload":
        keep = True
    elif reason == "disable":
        keep = bool(_core_manages_schedules())
    else:
        keep = False
    return uninstall(remove_sched=not keep)


def uninstall(remove_sched: bool = True) -> bool:
    global _ACTIVE
    _ACTIVE = False
    try:
        from apps.output import views as output_views
        if _orig_xc_get_series_info is not None and getattr(
            output_views.xc_get_series_info, _PATCH_TAG, False
        ):
            output_views.xc_get_series_info = _orig_xc_get_series_info
    except Exception as exc:
        logger.debug("[VOD-SWEEP] uninstall patch error: %s", exc)
    if remove_sched:
        remove_schedule()
    logger.info("[VOD-SWEEP] uninstalled patch in worker pid=%s", os.getpid())
    return True
