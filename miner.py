#!/usr/bin/env python3
"""miner.py - autonomous, restart-proof alpha miner for WorldQuant BRAIN (see README.md).

    python miner.py            # mine (forever locally; MINER_MINUTES in the cloud)
    python miner.py ready      # re-check the ready list: OK / NOW FAILS <check>  (shows formulas: local use)
    python miner.py status     # offline summary of progress
    python miner.py issue      # markdown for the GitHub issue (new winners; IDs + stats only)

Everything the miner learns is written to miner/ as it happens, so a run can stop at
any moment and the next one continues where it left off. Only this process's main
thread writes state; worker threads only talk to BRAIN.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import sys
import queue
import threading
import time
import traceback
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import brain as B
import notify

# =============================================================== configuration
ROOT = Path(__file__).resolve().parent
STATE_DIR = ROOT / "miner"
NY = ZoneInfo("America/New_York")
CLOUD = os.environ.get("GITHUB_ACTIONS") == "true"

# Gates (section 4 of the README)
MIN_FITNESS = 1.0          # gate 1 (Delay 1)
MIN_FITNESS_D0 = 1.3       # gate 1 (Delay 0 has stricter cutoffs)
MIN_STABILITY = 0.34       # gate 2: share of family variants with Sharpe >= SCREEN_SHARPE
MAX_BAD_YEARS = 1          # gate 3: losing calendar years allowed
MIN_RECENT_SHARPE = 0.5    # gate 3: Sharpe over the last 2 years
MAX_CORRELATION = 0.7      # gate 4: daily-PnL correlation with submitted alphas
SHARPE_EDGE = 1.1          # BRAIN still accepts a correlated alpha whose Sharpe is 10% higher (as quant-miner)
SAME_IDEA_CORR = 0.6       # "same idea" / "near-copy" threshold for the Telegram headers
REPEAT_CORR = 0.75         # a promising screen this close to a submitted/ready alpha is not tuned (2026-12-02)
RECHECK_HOURS = 2          # re-check the whole ready list this often (and right after you submit)
# patterns (2026-12-08): the structure of every submitted alpha (it passed BRAIN) applied to fields from
# data no submitted alpha uses: same proven shape, new signal, so not a copy.
PATTERN_FIELDS = 6         # new fields tried per pattern per run
PATTERN_MIN_COVERAGE = 0.5
PATTERN_BASE = {"close", "open", "high", "low", "vwap", "volume", "returns", "cap", "adv20", "sharesout"}
SPARES_MAX = 60            # earlier winners re-checked at the start of each run (150 -> 60 on 2026-12-29)
# held-back alphas (2026-12-07): 753 alphas passed every BRAIN performance test but were stopped by the
# bot's own stricter gates (stability, losing years, its correlation estimate). One of them, YPlO3m1A, was
# submitted fine. BRAIN's check now decides: HELD_BATCH of them per re-check, best first, one per family.
HELD_BATCH = 40
DAILY_PICKS = int(os.environ.get("MINER_DAILY_PICKS", "").strip() or 2)  # verified picks per day (user: 2)

SCREEN_SHARPE = 1.0        # |Sharpe| needed to open a tuning family
# boost (2026-12-03): 538 families had the Sharpe but never reached Fitness 1.0; try smoother versions
BOOST_MIN_SHARPE = 1.25
BOOST_MIN_FITNESS = 0.6
BOOST_RESCUE_MAX = 30      # earlier gate-1 families boosted per run (6 simulations each)
# size repair (2026-12-07): since 12-03, 31 alphas with Sharpe/Fitness good enough failed ONLY on
# LOW_SUB_UNIVERSE_SHARPE (works in small caps, not in the largest 1000). Tilt them toward large caps.
SIZE_RESCUE_MAX = 25       # earlier families size-repaired per run (4 simulations each)
# combos (rank(A) + rank(B) of near misses from different datasets) produced most winners so far
COMBO_MIN_SHARPE = 0.9
COMBO_PER_DATASET = 8
COMBO_PAIRS = 400
# fresh combos (2026-12-07): the sweep finds signals in new fields that are real but too weak alone
# (Fitness 0.4-0.9). Combining 2-3 of them from different fields/datasets lifts Fitness, and because none
# of the fields is used by a submitted alpha, the result shouldn't be a copy. Queued every hour.
FRESH_SINCE = os.environ.get("MINER_FRESH_SINCE", "").strip() or "2026-11-01"
FRESH_MIN_SHARPE = 0.9
FRESH_MIN_FITNESS = 0.35
FRESH_PER_HOUR = 45
GATE_TOP_N = 4             # best variants of a finished family that go through the gates
CONCURRENCY = 3            # BRAIN's simulation concurrency limit
MIN_COVERAGE = 0.30
SPARSE_COVERAGE = 0.75     # below this a field gets ts_backfill
FIELDS_MAX_AGE_DAYS = 7
IDLE_RECHECK_HOURS = 6
STOP_MARGIN_MIN = 6        # stop starting simulations this long before the time limit
LOG_KEEP_LINES = 5000
SUB_UNIVERSES = ["TOP2000", "TOP1000", "TOP500", "TOPSP500", "TOP200"]  # 2026-12-25: all five again, as quant-miner
# (its TOP2000/TOP1000 versions become winners); 2026-12-02 had cut this to TOP1000 only
SIGNAL_CHECKS = {"LOW_SHARPE", "LOW_FITNESS", "LOW_SUB_UNIVERSE_SHARPE", "LOW_2Y_SHARPE", "IS_LADDER_SHARPE"}
PICK_REMINDER_HOUR_NY = 18
PICK_PAIR_CORR = 0.5       # 2026-12-05: both daily picks are sent together, so they must differ from each other


def _env(name: str, default: str) -> str:
    v = os.environ.get(name, "").strip()
    return v if v else default


MINER_MINUTES = int(_env("MINER_MINUTES", "335" if CLOUD else "0"))
MAX_SIMS_PER_DAY = int(_env("MINER_MAX_SIMS_PER_DAY", "5000" if CLOUD else "600"))
TELEGRAM_MODE = _env("MINER_TELEGRAM", "all").lower()
# TOP500 is not screened on its own (lowest yield); every TOP3000 winner is still retried there.
SCOPES = _env("MINER_SCOPES", "USA/1/TOP3000,USA/1/TOP1000,USA/0/TOP3000")
PRIMARY_SCOPE = "USA/1/TOP3000"
# 2026-12-07: only 427 of 3,960 fields had ever been tested (15 simulations each). Before the full template
# passes, every untested field gets ONE quick screen in the primary scope; only promising ones are tuned.
# 2026-12-09: short-term reversal (ts_sum(returns, w)) without relationship data: 951 simulations, 0 alphas
# sent, 121 thrown out as copies (mostly of MPgrNRPn). It is no longer used in new searches. Relationship
# data (pv13) stays: 1,484 simulations, 40 sent (the best rate of any source), only 5 copies.
# The correlation limit stays 0.7: on 12-08 BRAIN accepted RR9awzMn and 3q1npV0X at 0.67 and 0.69.
CROWDED = re.compile(r"ts_sum\(\s*returns")
# A good alpha that still repeats a submitted one is retried with that alpha's part removed:
# regression_neut(new, submitted formula) keeps only what the submitted alpha doesn't already have.
ORTHO_BACKLOG = 40
SWEEP_TEMPLATE = os.environ.get("MINER_SWEEP_TEMPLATE", "").strip() or "volgate"

# ------------------------------------------------------------------ templates
# {x} = prepared field expression, {w} = lookback window.
# "windows" are the three lookbacks tried when tuning (the screen uses "w").
# Passes (2026-12-02, explore every dataset): pass 1 runs the five templates with the best hit rates
# (volgate 10%, detrend 7%, avdiff 6%) or untested ideas over EVERY field before pass 2 starts.
TEMPLATES = {
    "revision": {"pass": 2, "w": 66, "windows": [22, 126, 252],
                 "expr": "group_rank(ts_delta({x}, {w})/(abs(ts_delay({x}, {w})) + 0.0001), industry)",
                 "unitfree": "group_rank(ts_delta({x}, {w})/abs(ts_delay({x}, {w})), industry)"},
    "volnorm": {"pass": 2, "w": 66, "windows": [22, 126, 252],
                "expr": "group_rank(ts_delta({x}, {w})/(ts_std_dev({x}, {w}) + 0.0001), subindustry)",
                "unitfree": "group_rank(ts_delta({x}, {w})/ts_std_dev({x}, {w}), subindustry)"},
    "avdiff": {"pass": 1, "w": 66, "windows": [22, 126, 252],
               "expr": "group_neutralize(ts_av_diff({x}, {w}), subindustry)"},
    "detrend": {"pass": 1, "w": 126, "windows": [66, 252, 504],
                "expr": "group_rank(ts_regression({x}, ts_step(1), {w}), industry)",
                "unitfree": "group_rank(ts_regression(ts_zscore({x}, 252), ts_step(1), {w}), industry)"},
    "recency": {"pass": 2, "w": 66, "windows": [22, 126, 252],
                "expr": "group_rank(-ts_arg_max({x}, {w}), industry)"},
    "volgate": {"pass": 1, "w": 66, "windows": [22, 126, 252],
                "expr": "trade_when(volume > ts_mean(volume, 20), group_rank(ts_zscore({x}, {w}), industry), -1)"},
    # 2026-12-02: idea types the first six don't cover (the first six had ~12k simulations and were drying up)
    "pricecorr": {"pass": 1, "w": 66, "windows": [22, 126, 252],     # field moving against price
                  "expr": "group_rank(-ts_corr({x}, close, {w}), industry)"},
    "volcorr": {"pass": 2, "w": 66, "windows": [22, 126, 252],       # field moving with trading activity
                "expr": "group_rank(ts_corr({x}, volume, {w}), industry)"},
    "rankchg": {"pass": 2, "w": 66, "windows": [22, 126, 252],       # change in standing within the industry
                "expr": "ts_delta(group_rank({x}, industry), {w})"},
    "riskadj": {"pass": 2, "w": 66, "windows": [22, 126, 252],       # level per unit of recent volatility
                "expr": "group_rank(group_rank({x}, subindustry)/(ts_std_dev(returns, {w}) + 0.001), subindustry)"},
    "revcond": {"pass": 1, "w": 5, "windows": [3, 10, 22],           # short-term reversal, stronger where field is high
                "expr": "group_rank({x}, industry) * group_rank(-ts_sum(returns, {w}), industry)"},
    "zscore": {"pass": 3, "w": 126, "windows": [66, 252, 504],
               "expr": "ts_zscore({x}, {w})"},
    "level": {"pass": 3, "w": None, "windows": [None],
              "expr": "group_rank({x}, subindustry)"},
    "to_cap": {"pass": 3, "w": None, "windows": [None],
               "expr": "group_rank({x}/cap, subindustry)"},
    "tsrank": {"pass": 4, "w": 252, "windows": [66, 126, 504],
               "expr": "group_rank(ts_rank({x}, {w}), industry)"},
}

# 2026-12-25: search method taken from quant-miner (the other account's bot, same original code, >= 2 submissions
# a day). Only its templates and their order, never its alphas: BRAIN allows one account per person and no
# sharing of alpha code between accounts.
TEMPLATES.update({
    # the data improved but the price hasn't followed yet
    "pricegap": {"pass": 2, "w": 126, "windows": [66, 252, 504],
                 "expr": "group_rank(ts_rank({x}, {w}) - ts_rank(close, {w}), industry)"},
    # trade only in calm markets, hold otherwise
    "calm": {"pass": 2, "w": 126, "windows": [66, 252, 504],
             "expr": "trade_when(ts_std_dev(returns, 20) < ts_std_dev(returns, 120), "
                     "group_rank(ts_zscore({x}, {w}), industry), -1)"},
    # short-term average against long-term average, in units of its own volatility
    "shortlong": {"pass": 2, "w": 66, "windows": [44, 126, 252],
                  "expr": "group_rank((ts_mean({x}, 5) - ts_mean({x}, {w}))/ts_std_dev({x}, {w}), subindustry)"},
    # smoothed peer rank: low turnover, for fast data such as news and sentiment
    "smooth": {"pass": 2, "w": 10, "windows": [5, 22, 44],
               "expr": "ts_decay_linear(group_rank({x}, industry), {w})"},
})
# 2026-12-26: revz and sizebucket removed and the old pass order restored. In their first day they took 664 of
# 998 simulations, ~60% came out over-concentrated (sparse fields ranked in small groups) and none passed;
# meanwhile pricecorr/detrend, moved back, had been the source of new combo signals (2-4 a day, 12-21..12-25),
# which is where most sent alphas come from. The four other templates stay in pass 2.

# category -> ([screen neutralization, alternative], screening decay)
CATEGORY_SETTINGS = {
    "fundamental": (["SUBINDUSTRY", "INDUSTRY"], 2),
    "analyst": (["INDUSTRY", "SUBINDUSTRY"], 2),
    "model": (["INDUSTRY", "SUBINDUSTRY"], 2),
    "option": (["SECTOR", "MARKET"], 4),
    "news": (["INDUSTRY", "SUBINDUSTRY"], 6),
    "socialmedia": (["INDUSTRY", "SUBINDUSTRY"], 6),
    "pv": (["INDUSTRY", "MARKET"], 10),
    "other": (["INDUSTRY", "SUBINDUSTRY"], 4),
}

# corporate-action bookkeeping and static relationship counts: ~1% turnover caps Fitness
TRAP_FIELDS = ("adjfactor", "split", "dividend", "rel_num", "num_rel", "relationship_count",
               "_num_cust", "_num_supp", "_num_comp", "_num_part")


def tune_decays(turnover: float) -> list[int]:
    t = abs(turnover or 0)
    if t > 0.50:
        return [12, 20]
    if t > 0.30:
        return [6, 12]
    if t > 0.125:
        return [2, 6]
    return [0, 3]  # below 12.5% turnover decay cannot raise Fitness; keep returns


def normalize_category(cat_id: str) -> str:
    c = (cat_id or "").lower()
    for key, name in (("fundamental", "fundamental"), ("analyst", "analyst"), ("earnings", "analyst"),
                      ("model", "model"), ("risk", "model"), ("option", "option"), ("news", "news"),
                      ("sentiment", "news"), ("social", "socialmedia"), ("pv", "pv"), ("price", "pv"),
                      ("volume", "pv"), ("universe", "pv")):
        if key in c:
            return name
    return "other"


def category_settings(cat: str) -> tuple[list[str], int]:
    return CATEGORY_SETTINGS.get(cat, CATEGORY_SETTINGS["other"])


def field_expr(f: dict) -> str | None:
    """Turn a catalogue field into an expression usable inside the templates (or None to skip it)."""
    name = f["id"]
    low = name.lower()
    if f.get("type") not in ("MATRIX", "VECTOR"):
        return None
    if any(t in low for t in TRAP_FIELDS):
        return None
    if f.get("type") == "VECTOR":
        summed = any(k in low for k in ("count", "buzz", "num", "cnt", "volume", "number", "total"))
        x = f"vec_sum({name})" if summed else f"vec_avg({name})"
    else:
        x = name
    cat = f.get("category")
    if cat == "option" and any(k in low for k in ("price", "strike", "premium", "_px")):
        x = f"{x}/close"
    if (f.get("coverage") or 1) < SPARSE_COVERAGE:
        days = 504 if cat == "news" else 252 if cat == "fundamental" else 66
        x = f"ts_backfill({x}, {days})"
    return x


def build_expr(template: str, x: str, w, sign: int, unitfree: bool) -> str:
    t = TEMPLATES[template]
    body = (t["unitfree"] if unitfree else t["expr"]).format(x=x, w=w)
    return body if sign > 0 else f"-({body})"


# ===================================================================== utils
_LOG_LOCK = threading.Lock()


def log(msg: str, private: bool = False) -> None:
    """Full line to miner/miner.log. Console too, except private lines (formulas) in the public cloud log."""
    line = f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S}Z {msg}"
    with _LOG_LOCK:
        STATE_DIR.mkdir(exist_ok=True)
        with open(STATE_DIR / "miner.log", "a", encoding="utf-8") as fh:
            fh.write(line + "\n")
        if not (CLOUD and private):
            print(line, flush=True)


def trim_log() -> None:
    p = STATE_DIR / "miner.log"
    if p.exists():
        lines = p.read_text(encoding="utf-8", errors="replace").splitlines(keepends=True)
        if len(lines) > LOG_KEEP_LINES:
            p.write_text("".join(lines[-LOG_KEEP_LINES:]), encoding="utf-8")


def load_json(path: Path, default):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return default
    except (json.JSONDecodeError, UnicodeDecodeError):
        log(f"warning: {path.name} is unreadable, starting it fresh")
        return default


def save_json(path: Path, obj) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=1, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def now_ny() -> datetime:
    return datetime.now(NY)


def ny_today() -> str:
    return now_ny().strftime("%Y-%m-%d")


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_scope(s: str) -> dict:
    region, delay, universe = s.strip().split("/")
    return {"region": region.upper(), "delay": int(delay), "universe": universe.upper()}


def scope_id(sc: dict) -> str:
    return f"{sc['region']}/{sc['delay']}/{sc['universe']}"


def fields_path(sid: str) -> Path:
    if sid == PRIMARY_SCOPE:
        return STATE_DIR / "fields.json"
    return STATE_DIR / ("fields_" + sid.replace("/", "_") + ".json")


def spec_key(expr: str, settings: dict) -> str:
    raw = json.dumps({"e": expr, "s": settings}, sort_keys=True)
    return hashlib.sha1(raw.encode()).hexdigest()[:16]


def too_long(expr: str) -> bool:
    """BRAIN refuses more than 64 operators. Brackets + arithmetic signs, checked on 2026-12-14 against every
    simulation on record: catches 34 of the 57 refused, never one that BRAIN accepted."""
    n = expr.count("(") + len(re.findall(r"(?<=[\w)\s])\s*[-+*/]\s*(?=[\w(-])", expr))
    return expr.count("(") > 60 or n > 64


def make_spec(kind: str, expr: str, sid: str, decay: int, neut: str, trunc: float = 0.08, **meta) -> dict:
    sc = parse_scope(sid)
    settings = {"region": sc["region"], "universe": sc["universe"], "delay": sc["delay"],
                "decay": int(decay), "neutralization": neut, "truncation": trunc}
    spec = {"kind": kind, "expr": expr, "scope": sid, "settings": settings}
    spec.update({k: v for k, v in meta.items() if v is not None})
    spec["key"] = spec_key(expr, settings)
    return spec


def pearson(a: dict, b: dict, last: int = 4 * 252) -> float:
    common = sorted(set(a) & set(b))[-last:]
    n = len(common)
    if n < 60:
        return 0.0
    xs = [a[d] for d in common]
    ys = [b[d] for d in common]
    mx, my = sum(xs) / n, sum(ys) / n
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    if sxx <= 0 or syy <= 0:
        return 0.0
    return sxy / math.sqrt(sxx * syy)


def sharpe_of(daily: list[float]) -> float:
    n = len(daily)
    if n < 20:
        return 0.0
    m = sum(daily) / n
    sd = math.sqrt(sum((v - m) ** 2 for v in daily) / (n - 1))
    return 0.0 if sd == 0 else math.sqrt(252) * m / sd


def pct(v) -> str:
    return "n/a" if v is None else f"{100 * v:.1f}%"


def num(v, nd=2) -> str:
    return "n/a" if v is None else f"{v:.{nd}f}"


def field_stem(fid: str) -> str:
    """A field's family: the same measure over another window/horizon or for calls instead of puts
    (implied_volatility_call_60 ~ implied_volatility_put_120). Such siblings behave alike."""
    x = re.sub(r"\d+", "#", fid.lower())
    return re.sub(r"(^|_)(call|put)(_|$)", lambda m: m.group(1) + "cp" + m.group(3), x)


def alpha_link(aid: str) -> str:
    """Page on the BRAIN website where this alpha can be reviewed and submitted."""
    return f"https://platform.worldquantbrain.com/alpha/{aid}"


def settings_line(s: dict) -> str:
    return (f"{s['region']} · D{s['delay']} · {s['universe']} · decay {s['decay']} · "
            f"{s['neutralization']} · trunc {s['truncation']}")


# ===================================================================== miner
class Miner:
    def __init__(self, connect: bool = True):
        STATE_DIR.mkdir(exist_ok=True)
        self.scopes = [scope_id(parse_scope(s)) for s in SCOPES.split(",") if s.strip()]
        self.tried: dict[str, dict] = {}
        self._load_tried()
        fam = load_json(STATE_DIR / "families.json", {})
        self.fam_active: dict[str, dict] = fam.get("active", {})
        self.fam_closed: dict[str, str] = fam.get("closed", {})
        self.ready: list[dict] = load_json(STATE_DIR / "ready.json", [])
        self.sent: dict[str, dict] = load_json(STATE_DIR / "sent.json", {})
        self.state: dict = load_json(STATE_DIR / "state.json", {})
        self.pick: dict = load_json(STATE_DIR / "pick.json", {})
        self.seeds: list[dict] = load_json(STATE_DIR / "seeds.json", [])
        try:
            import vault
            self.library: list[dict] = vault.load_library()
        except Exception:  # never let the library stop the miner
            self.library = []
        self.pnl: dict[str, dict] = {k: dict(v) for k, v in load_json(STATE_DIR / "pnl_cache.json", {}).items()}
        self.submitted: dict[str, dict] = {}
        self.submitted_fields: set[str] = set()
        self.submitted_stems: set[str] = set()
        self.catalogs: dict[str, dict[str, dict]] = {}
        self.order: list[str] = []
        self.inflight: set[str] = set()
        self.priority: deque = deque()
        self.fail_counts: dict[str, int] = {}
        self.gen = None
        self.last_hourly = 0.0
        self.last_idle_refresh = 0.0
        self._cat_queue: list[str] = []
        self._cat_done: dict[str, dict] = {}
        self._cat_thread: threading.Thread | None = None
        self._spare_seen: set = set()
        self._bad_ops: set = set()  # alphas already re-checked this run
        self._recheck_thread: threading.Thread | None = None
        self._recheck_done: dict[str, list[str]] | None = None
        self._recheck_q: queue.Queue = queue.Queue()  # 2026-12-29: (alpha, not-passing list) as each check ends
        self.last_recheck = 0.0
        self._spares_checked = False
        self._spares: dict[str, dict] = {}
        self.brain: B.Brain | None = None
        if connect:
            self.brain = B.Brain(*B.credentials())

    # ---------------------------------------------------------- persistence
    def _load_tried(self) -> None:
        p = STATE_DIR / "tried.jsonl"
        if not p.exists():
            return
        with open(p, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    r = json.loads(line)
                except json.JSONDecodeError:
                    continue  # a line cut off by a hard stop
                self.tried[r["key"]] = r

    def record(self, rec: dict) -> None:
        self.tried[rec["key"]] = rec
        with open(STATE_DIR / "tried.jsonl", "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

    def save_families(self) -> None:
        save_json(STATE_DIR / "families.json", {"active": self.fam_active, "closed": self.fam_closed})

    def save_ready(self) -> None:
        self.ready.sort(key=lambda w: -(w.get("fitness") or 0))
        save_json(STATE_DIR / "ready.json", self.ready)

    def save_misc(self) -> None:
        save_json(STATE_DIR / "state.json", self.state)
        save_json(STATE_DIR / "pick.json", self.pick)
        save_json(STATE_DIR / "sent.json", self.sent)

    def save_pnl(self) -> None:
        keep = set(self.submitted) | set(self.sent) | {w["id"] for w in self.ready}
        self.pnl = {k: v for k, v in self.pnl.items() if k in keep}
        save_json(STATE_DIR / "pnl_cache.json", {k: sorted(v.items()) for k, v in self.pnl.items()})

    # ---------------------------------------------------------- daily count
    def _roll_day(self) -> None:
        today = ny_today()
        if self.state.get("date") != today:
            hist = self.state.setdefault("history", {})
            if self.state.get("date"):
                hist[self.state["date"]] = {"sims": self.state.get("sims", 0),
                                            "families": self.state.get("families", 0)}
                for d in sorted(hist)[:-30]:
                    hist.pop(d)
            self.state.update({"date": today, "sims": 0, "families": 0})

    def sims_today(self) -> int:
        self._roll_day()
        return self.state.get("sims", 0)

    def count_sim(self) -> None:
        self._roll_day()
        self.state["sims"] = self.state.get("sims", 0) + 1
        save_json(STATE_DIR / "state.json", self.state)

    # ---------------------------------------------------------------- login
    def login(self) -> None:
        try:
            self.brain.login()
        except B.IdentityCheckRequired as e:
            self.identity_check(e)

    def identity_check(self, e: B.IdentityCheckRequired) -> None:
        if not CLOUD and sys.stdin.isatty():
            print(f"BRAIN asks for an identity check. Open this link, complete it, then press Enter:\n{e.url}")
            input()
            self.brain.complete_identity_check(e.url)
            return
        sent = notify.send("🪪 BRAIN asks for an identity check (new login location).\n"
                           f"Open this link, complete the check, then re-run the workflow:\n{e.url}")
        log("BRAIN asks for an identity check. " +
            ("The link was sent to Telegram." if sent else "Set up Telegram to receive the link, "
             "or log in to BRAIN from a browser and re-run."))
        if not CLOUD:
            log(f"identity check link: {e.url}", private=True)
        sys.exit(2)

    # ------------------------------------------------------------ catalogue
    def load_catalog(self, sid: str, force: bool = False) -> dict[str, dict]:
        path = fields_path(sid)
        data = load_json(path, None)
        fresh = data and time.time() - data.get("fetched_ts", 0) < FIELDS_MAX_AGE_DAYS * 86400
        if data and fresh and not force:
            return {f["id"]: f for f in data["fields"]}
        sc = parse_scope(sid)
        log(f"[{sid}] refreshing dataset and field catalogue")
        try:
            datasets = self.brain.datasets(sc["region"], sc["delay"], sc["universe"])
            per_ds: list[list[dict]] = []
            ds_info = []
            for ds in sorted(datasets, key=lambda d: d.get("alphaCount") or 0):
                cat = normalize_category((ds.get("category") or {}).get("id", ""))
                fs = self.brain.data_fields(ds["id"], sc["region"], sc["delay"], sc["universe"])
                rows = []
                for f in fs:
                    if (f.get("coverage") or 0) < MIN_COVERAGE or f.get("type") not in ("MATRIX", "VECTOR"):
                        continue
                    row = {"id": f["id"], "dataset": ds["id"], "category": cat, "type": f.get("type"),
                           "coverage": f.get("coverage"), "alphaCount": f.get("alphaCount") or 0}
                    if field_expr(row) is not None:  # drops trap fields
                        rows.append(row)
                rows.sort(key=lambda f: f["alphaCount"])
                per_ds.append(rows)
                ds_info.append({"id": ds["id"], "name": ds.get("name"), "category": cat, "fields": len(rows)})
            ordered = []  # interleave datasets, least-crowded field first in each
            for i in range(max((len(r) for r in per_ds), default=0)):
                for rows in per_ds:
                    if i < len(rows):
                        ordered.append(rows[i])
        except B.BrainError as e:
            if data:
                log(f"[{sid}] catalogue refresh failed ({e}); using the cached one")
                return {f["id"]: f for f in data["fields"]}
            raise
        save_json(path, {"fetched_ts": time.time(), "fetched": utc_now(), "datasets": ds_info, "fields": ordered})
        log(f"[{sid}] {len(ds_info)} datasets, {len(ordered)} usable fields")
        return {f["id"]: f for f in ordered}

    def load_catalogs(self, force: bool = False) -> None:
        """Use cached catalogues; fetch missing/stale ones in a background thread so mining starts at once.
        (BRAIN's field listing is slow: ~9 minutes per scope.) Only when there's nothing at all to mine
        with is one catalogue fetched before starting."""
        todo = []
        for sid in self.scopes:
            data = load_json(fields_path(sid), None)
            fresh = data and time.time() - data.get("fetched_ts", 0) < FIELDS_MAX_AGE_DAYS * 86400
            if data:
                self.catalogs[sid] = {f["id"]: f for f in data["fields"]}  # stale is fine meanwhile
            if not data or not fresh or force:
                todo.append(sid)
        if todo and not any(self.catalogs.values()):
            sid = todo.pop(0)
            try:
                self.catalogs[sid] = self.load_catalog(sid, force=True)
            except B.BrainError as e:
                log(f"[{sid}] cannot load catalogue: {e}")
        for sid in self.scopes:
            self.catalogs.setdefault(sid, {})
        todo = [s for s in todo if s not in self._cat_queue]
        if todo:
            self._cat_queue.extend(todo)
            if not (self._cat_thread and self._cat_thread.is_alive()):
                self._cat_thread = threading.Thread(target=self._fetch_catalogs, daemon=True)
                self._cat_thread.start()

    def _fetch_catalogs(self) -> None:
        """Background thread: fetch queued catalogues one at a time; results are picked up by poll_catalogs."""
        while self._cat_queue:
            sid = self._cat_queue[0]
            try:
                self._cat_done[sid] = self.load_catalog(sid, force=True)
            except Exception as e:  # keep the cached (or empty) one
                log(f"[{sid}] cannot load catalogue: {e}")
            self._cat_queue.pop(0)

    def poll_catalogs(self) -> None:
        """Main thread: merge catalogues the background thread finished, and widen the search."""
        if not self._cat_done:
            return
        for sid in list(self._cat_done):
            self.catalogs[sid] = self._cat_done.pop(sid)
        self.build_order()
        self.gen = self.candidates()  # restarts the search order; finished work is skipped

    # ----------------------------------------------- ready-list re-checking
    def spare_alphas(self) -> list[dict]:
        """Earlier winners that are neither ready nor submitted: archived "same idea" copies and alphas
        dropped after failing SELF_CORRELATION. Which alphas you've submitted changes over time, so some
        of them pass again. Best Fitness first."""
        have = {w["id"] for w in self.ready} | set(self.submitted)
        by_alpha = {r["alpha"]: r for r in self.tried.values() if r.get("alpha")}
        spares: dict[str, dict] = {}
        for w in load_json(STATE_DIR / "same_idea.json", []):
            if w.get("id") and w["id"] not in have:
                spares[w["id"]] = w
        for aid, info in self.sent.items():
            r = by_alpha.get(aid)
            if aid in have or aid in spares or not r:
                continue
            spares[aid] = {"id": aid, "key": r["key"], "family": r.get("family"), "idea": r.get("idea"),
                           "kind": r.get("kind"), "scope": r["scope"], "settings": r["settings"],
                           "expr": r["expr"], "sharpe": r.get("sharpe"), "fitness": r.get("fitness"),
                           "turnover": r.get("turnover"), "returns": r.get("returns"),
                           "drawdown": r.get("drawdown"), "margin": r.get("margin"), "stability": 1.0,
                           "years": {}, "recent_sharpe": 0.0, "max_corr_submitted": 0.0, "max_corr_sent": 0.0,
                           "relation": info.get("relation") or "", "related": None,
                           "found": info.get("found") or utc_now(), "issued": True}
        seen = self._spare_seen
        spares = {a: w for a, w in spares.items() if a not in seen}
        out = self.held_back(have | set(spares) | seen)
        out += sorted(spares.values(), key=lambda w: -(w.get("fitness") or 0))[:SPARES_MAX - len(out)]
        return out

    def held_back(self, skip: set) -> list[dict]:
        """Alphas that passed all of BRAIN's performance tests but were never sent (held back by the bot's own
        gates), best Fitness first, one per family, not already failed BRAIN's check."""
        failed = set(self.state.get("held_failed", []))
        best: dict[str, dict] = {}
        for r in self.tried.values():
            a = r.get("alpha")
            if not a or a in skip or a in failed or a in self.sent or r.get("error"):
                continue
            ch = r.get("checks") or {}
            if not ch or any(v == "FAIL" for v in ch.values()):
                continue
            if (r.get("fitness") or 0) < self.min_fitness(r) or not (1.25 <= (r.get("sharpe") or 0) < 8):
                continue
            fam = r.get("family") or a
            if fam not in best or (r.get("fitness") or 0) > (best[fam].get("fitness") or 0):
                best[fam] = r
        # 2026-12-29: newest first. Fresh alphas (e.g. kept after an unfinished check) are the likeliest to pass;
        # old ones were re-offered every run and kept the batch full.
        picks = sorted(best.values(), key=lambda r: str(r.get("ts", "")), reverse=True)[:HELD_BATCH]
        return [{"id": r["alpha"], "key": r["key"], "family": r.get("family"), "idea": r.get("idea"),
                 "kind": r.get("kind"), "scope": r["scope"], "settings": r["settings"], "expr": r["expr"],
                 "sharpe": r.get("sharpe"), "fitness": r.get("fitness"), "turnover": r.get("turnover"),
                 "returns": r.get("returns"), "drawdown": r.get("drawdown"), "margin": r.get("margin"),
                 "stability": 1.0, "years": {}, "recent_sharpe": 0.0, "max_corr_submitted": 0.0,
                 "max_corr_sent": 0.0, "relation": "🗄️ Held back earlier by the bot's stricter rules",
                 "related": None, "found": utc_now(), "issued": False, "held": True,
                 "why": self.why_of(r.get("idea"))} for r in picks]

    def start_recheck(self) -> None:
        """Re-run BRAIN's official check on every ready alpha in a background thread.
        Submitting one alpha makes its near-copies fail SELF_CORRELATION, so the list goes stale.
        The first re-check of each run also tries the spare alphas (earlier winners set aside)."""
        if self._recheck_thread and self._recheck_thread.is_alive():
            return
        spares = [] if (self._spares_checked and self.ready) else self.spare_alphas()
        self._spares_checked = True
        self._spare_seen |= {w["id"] for w in spares}
        if not self.ready and not spares:
            return
        self.last_recheck = time.time()
        self._spares = {w["id"]: w for w in spares}
        if spares:
            log(f"re-checking {len(spares)} earlier winners that were set aside; some may pass again")
        ids = [w["id"] for w in self.ready] + list(self._spares)

        # 2026-12-29: each result is handed over as soon as it is in. The whole batch used to be handed over at
        # the end; ~126 checks of minutes each never finished inside a run, so from 11-30 to 12-28 no re-check
        # result was ever used (no alpha came back, no stale ready alpha was dropped).
        q = self._recheck_q

        def job() -> None:
            n_ok = n_bad = 0
            for aid in ids:
                try:
                    checks = self.brain.check(aid, max_wait=300)
                except Exception as e:  # unknown for now; keep it
                    log(f"re-check of {aid} unavailable: {e}")
                    continue
                if not checks:
                    continue
                f = B.not_passing(checks)
                n_ok, n_bad = n_ok + (not f), n_bad + bool(f)
                q.put((aid, f))
            log(f"re-check finished: {n_ok} pass, {n_bad} don't, of {len(ids)}")

        self._recheck_thread = threading.Thread(target=job, daemon=True)
        self._recheck_thread.start()

    def poll_recheck(self) -> None:
        """Main thread: drop ready alphas that now fail, then send the list that can be submitted."""
        out: dict[str, list[str]] = {}
        while True:
            try:
                a, f = self._recheck_q.get_nowait()
            except queue.Empty:
                break
            out[a] = f
        if not out:
            return
        back = [w for a, w in self._spares.items() if out.get(a) == [] and a not in self.submitted]
        # 2026-12-26: only a real FAIL retires a held-back alpha for good. ERROR/PENDING means BRAIN couldn't
        # finish the check; such an alpha gets three tries (6X08GMaE passed after an ERROR on 12-25).
        tries = self.state.setdefault("held_incomplete", {})
        held_bad = []
        for a, w in self._spares.items():
            f = out.get(a)
            if not (w.get("held") and f):
                continue
            if any(" FAIL" in x for x in f):
                held_bad.append(a)
            else:
                tries[a] = tries.get(a, 0) + 1
                if tries[a] >= 3:
                    held_bad.append(a)
        if held_bad:
            self.state["held_failed"] = (self.state.get("held_failed", []) + held_bad)[-5000:]
        for a in out:  # results not in yet keep their spare entry
            self._spares.pop(a, None)
        if back:
            for w in back:
                w["relation"] = f"♻️ Passes again ({w.get('relation') or 'earlier winner'})"
            self.ready.extend(back)
            self.save_ready()
            log(f"{len(back)} earlier winners pass BRAIN's check again and are back on the ready list")
            if len(self.pick.get("alphas") or []) < DAILY_PICKS:
                self.pick["last_try"] = 0  # choose today's picks on the next pass instead of within the hour
                self.last_hourly = 0.0
        out = {a: f for a, f in out.items() if a in {w["id"] for w in self.ready}}
        if not out:  # only spares in this batch of results
            return
        drop = {a for a, f in out.items() if f}
        for a in sorted(drop):
            log(f"{a} now fails: {'; '.join(out[a])}; dropped from the ready list")
        if drop:
            self.ready = [w for w in self.ready if w["id"] not in drop]
            self.save_ready()
            left = [a for a in (self.pick.get("alphas") or []) if a not in drop]
            if left != (self.pick.get("alphas") or []):  # a pick went stale: choose a replacement
                self.pick["alphas"] = left
                self.pick["alpha"] = left[0] if left else None
                self.pick["last_try"] = 0
        passing =sorted((w for w in self.ready if out.get(w["id"]) == []),
                         key=lambda w: -(w.get("fitness") or 0))
        # keep only alphas that differ from each other, so submitting one shouldn't knock out the rest
        chosen: list[dict] = []
        for w in passing:
            if w["id"] not in self.pnl:
                try:
                    self.pnl_of(w["id"])
                except B.BrainError:
                    pass
            d = self.pnl.get(w["id"]) or {}
            if all(pearson(d, self.pnl.get(c["id"]) or {}) < SAME_IDEA_CORR for c in chosen):
                chosen.append(w)
        ids = [w["id"] for w in chosen]
        log(f"re-check: {len(passing)} ready alphas pass now, {len(chosen)} distinct; {len(drop)} dropped")
        # 2026-12-03: no "submittable" list any more (a list of 11 had 10 refused on Submit). Picks are sent
        # one at a time by daily_pick, each re-checked with BRAIN just before it is sent.
        self.state["distinct_ready"] = ids

    def build_order(self) -> None:
        """Global field order: primary scope's interleaving, then fields only other scopes have.
        Fields near what you've already submitted go last."""
        seen, order = set(), []
        for sid in [PRIMARY_SCOPE] + self.scopes:
            for fid in self.catalogs.get(sid, {}):
                if fid not in seen:
                    seen.add(fid)
                    order.append(fid)
        ds_of = {}
        for cat in self.catalogs.values():
            for fid, f in cat.items():
                ds_of.setdefault(fid, f["dataset"])
        ds_count: dict[str, int] = {}
        for a in self.submitted.values():
            for ds in {ds_of[f] for f in a["fields"] if f in ds_of}:
                ds_count[ds] = ds_count.get(ds, 0) + 1

        def bucket(fid):  # 2026-12-02: no longer parks whole "crowded" datasets at the end (it starved the
            return 1 if self.near_submitted(fid) else 0  # big fundamental/analyst sets); exact fields only

        order = self.steer_by_yield(order, ds_of)
        self.order = sorted(order, key=bucket)  # sort is stable: keeps the interleaving

    def steer_by_yield(self, order: list[str], ds_of: dict[str, str]) -> list[str]:
        """Re-interleave fields so every dataset gets a turn each round (explore all of them); datasets whose
        screens open families more often get one extra field per round. Rates are smoothed."""
        screens: dict[str, int] = {}
        hits: dict[str, int] = {}
        for r in self.tried.values():
            if r.get("kind") == "screen" and not r.get("error") and r.get("dataset"):
                ds = r["dataset"]
                screens[ds] = screens.get(ds, 0) + 1
                hits[ds] = hits.get(ds, 0) + (abs(r.get("sharpe") or 0) >= SCREEN_SHARPE)
        prior = (sum(hits.values()) + 1) / (sum(screens.values()) + 20)
        queues: dict[str, deque] = {}
        cov = {}
        for cat in self.catalogs.values():
            for fid, f in cat.items():
                cov[fid] = max(cov.get(fid, 0), f.get("coverage") or 0)
        for fid in sorted(order, key=lambda f: -cov.get(f, 0)):  # best-covered fields first in each dataset
            queues.setdefault(ds_of.get(fid, "?"), deque()).append(fid)
        rate = {ds: (hits.get(ds, 0) + 10 * prior) / (screens.get(ds, 0) + 10) for ds in queues}
        top = max(rate.values(), default=1) or 1
        share = {ds: 1 + (r >= 0.6 * top) for ds, r in rate.items()}
        out = []
        while queues:
            for ds in list(queues):
                q = queues[ds]
                for _ in range(share[ds]):
                    if q:
                        out.append(q.popleft())
                if not q:
                    del queues[ds]
        return out

    # ------------------------------------------------------------ submitted
    def refresh_submitted(self) -> bool:
        try:
            alphas = self.brain.submitted_alphas()
        except B.BrainError as e:
            log(f"could not read submitted alphas: {e}")
            return False
        known = set().union(*self.catalogs.values()) if self.catalogs else set()
        subs = {}
        for a in alphas:
            code = ((a.get("regular") or {}).get("code")) or ""
            tokens = set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", code))
            subs[a["id"]] = {"date": a.get("dateSubmitted"), "fields": sorted(tokens & known) if known else [],
                             "tokens": sorted(tokens), "code": code, "settings": a.get("settings") or {},
                             "fitness": (a.get("is") or {}).get("fitness"),
                             "sharpe": (a.get("is") or {}).get("sharpe")}
        new = [i for i in subs if i not in self.submitted]
        self.submitted = subs
        self.submitted_fields = set().union(*(set(s["fields"]) for s in subs.values())) if subs else set()
        self.submitted_stems = {field_stem(f) for f in self.submitted_fields}
        for aid in subs:
            if aid not in self.pnl:
                try:
                    self.pnl[aid] = dict(self.brain.daily_pnl(aid))
                except B.BrainError as e:
                    log(f"PnL of submitted alpha {aid} unavailable: {e}")
        before = len(self.ready)
        self.ready = [w for w in self.ready if w["id"] not in subs]
        if len(self.ready) != before:
            log(f"{before - len(self.ready)} ready alpha(s) were submitted and leave the ready list")
            self.save_ready()
        if new:
            log(f"{len(subs)} submitted alphas ({len(new)} new)")
        self.save_pnl()
        return bool(new)

    def submitted_today_count(self) -> int:
        today = ny_today()
        n = 0
        for s in self.submitted.values():
            try:
                d = datetime.fromisoformat((s.get("date") or "").replace("Z", "+00:00"))
            except ValueError:
                continue
            n += d.astimezone(NY).strftime("%Y-%m-%d") == today
        return n

    def submitted_today(self) -> bool:
        today = ny_today()
        for s in self.submitted.values():
            d = s.get("date")
            if not d:
                continue
            try:
                if datetime.fromisoformat(d.replace("Z", "+00:00")).astimezone(NY).strftime("%Y-%m-%d") == today:
                    return True
            except ValueError:
                continue
        return False

    # ----------------------------------------------------------------- work
    def template_spec(self, tname: str, f: dict, sid: str, unitfree: bool = False) -> dict | None:
        t = TEMPLATES[tname]
        if unitfree and not t.get("unitfree"):
            return None
        x = field_expr(f)
        if x is None:
            return None
        neuts, decay = category_settings(f["category"])
        expr = build_expr(tname, x, t["w"], 1, unitfree)
        return make_spec("screen", expr, sid, decay, neuts[0], template=tname, field=f["id"],
                         dataset=f["dataset"], category=f["category"], x=x, w=t["w"], sign=1,
                         unitfree=unitfree, idea=f["id"])

    def bad_operators(self) -> set[str]:
        """Operators BRAIN said this account can't use ("inaccessible or unknown operator"; Nike's Gold account,
        2026-12-01: ts_max, ts_skewness). Seeds using them are skipped instead of failing in every scope."""
        bad = set()
        for r in self.tried.values():
            m = re.search(r'inaccessible or unknown operator "([A-Za-z_0-9]+)"', r.get("error") or "")
            if m:
                bad.add(m.group(1))
        return bad

    def seed_specs(self):
        bad = self.bad_operators()
        for seed in self.seeds:
            if any(re.search(rf"{op}\s*\(", seed["expr"]) for op in bad):
                continue
            cat = seed.get("category", "other")
            neuts, decay = category_settings(cat)
            for sid in self.scopes:
                yield make_spec("seed", seed["expr"], sid, seed.get("decay", decay),
                                seed.get("neutralization", neuts[0]), seed.get("truncation", 0.08),
                                category=cat, idea=seed.get("name") or seed["expr"][:40],
                                fields_used=seed.get("fields"))

    # ---------------------------------------------------------- idea library
    def why_of(self, idea: str | None) -> str:
        for i in self.library:
            if i.get("name") == idea:
                return i.get("why", "")
        return ""

    def library_order(self) -> list[dict]:
        """Ideas sorted by how often their screens have been promising so far (smoothed, so untested ideas
        get a fair first try). This is how the bot learns which hypotheses work."""
        screens: dict[str, int] = {}
        hits: dict[str, int] = {}
        for r in self.tried.values():
            if r.get("kind") == "library" and not r.get("error"):
                k = r.get("idea")
                screens[k] = screens.get(k, 0) + 1
                hits[k] = hits.get(k, 0) + (abs(r.get("sharpe") or 0) >= SCREEN_SHARPE)
        prior = 0.15
        rate = {i["name"]: (hits.get(i["name"], 0) + 3 * prior) / (screens.get(i["name"], 0) + 3)
                for i in self.library}
        return sorted(self.library, key=lambda i: -rate[i["name"]])

    def library_specs(self):
        """Screens for every idea in the library, in every search area whose region the idea suits."""
        for idea in self.library_order():
            regions = set(idea.get("regions") or [])
            for sid in self.scopes:
                region = parse_scope(sid)["region"]
                if regions and region not in regions:
                    continue
                pick = lambda v, d: (v.get(region, d) if isinstance(v, dict) else (v if v is not None else d))
                decay = pick(idea.get("decay"), 4)
                neut = pick(idea.get("neutralization"), "INDUSTRY")
                trunc = idea.get("truncation", 0.08)
                meta = {"idea": idea["name"], "category": normalize_category(idea.get("group", ""))}
                if not idea.get("fields"):
                    yield make_spec("library", idea["expr"], sid, decay, neut, trunc, **meta)
                    continue
                cat = self.catalogs.get(sid, {})
                rx = re.compile(idea["fields"], re.I)
                found = []
                for fid, f in cat.items():
                    if not rx.search(fid) or self.near_submitted(fid):  # never reuse a submitted alpha's data
                        continue
                    x = field_expr(f)
                    if x is None:
                        continue
                    y = None
                    if idea.get("pair"):
                        a, b = idea["pair"]
                        partner = cat.get(fid.replace(a, b, 1))
                        y = field_expr(partner) if partner else None
                        if y is None:
                            continue
                    found.append((-(f.get("coverage") or 0), f.get("alphaCount") or 0, fid, f, x, y))
                found.sort(key=lambda t: (t[0], t[1]))
                for _, _, fid, f, x, y in found[:idea.get("max_fields", 6)]:
                    expr = idea["expr"].replace("{x}", x).replace("{y}", y or "")
                    yield make_spec("library", expr, sid, decay, neut, trunc, field=fid, dataset=f["dataset"],
                                    **meta)

    def combo_specs(self) -> list[dict]:
        """Pairs of near misses from different datasets, rank(A) + rank(B)."""
        if PRIMARY_SCOPE not in self.scopes:
            return []
        best: dict[str, dict] = {}
        for r in self.tried.values():
            if r.get("scope") != PRIMARY_SCOPE or r.get("kind") not in ("screen", "variant", "seed"):
                continue
            if r.get("error") or r.get("sharpe") is None or r.get("fitness") is None:
                continue
            sh, fit = abs(r["sharpe"]), abs(r["fitness"])
            if sh < COMBO_MIN_SHARPE or not (0.4 <= fit < 1.0):
                continue
            fails = set(B.failed_checks(r.get("checks", {})))
            if not fails or not fails <= SIGNAL_CHECKS:
                continue
            if r.get("field") and self.near_submitted(r["field"]):
                continue
            idea = r.get("idea") or r.get("field") or r["key"]
            if idea not in best or fit > abs(best[idea]["fitness"]):
                best[idea] = r
        by_ds: dict[str, list[dict]] = {}
        for r in best.values():
            by_ds.setdefault(r.get("dataset") or "seed", []).append(r)
        pool = []
        for rs in by_ds.values():
            pool.extend(sorted(rs, key=lambda r: -abs(r["fitness"]))[:COMBO_PER_DATASET])
        pairs = []
        for i, a in enumerate(pool):
            for b in pool[i + 1:]:
                if (a.get("dataset") or "seed") != (b.get("dataset") or "seed"):
                    pairs.append((abs(a["fitness"]) + abs(b["fitness"]), a, b))
        pairs.sort(key=lambda p: -p[0])
        specs = []
        for _, a, b in pairs:
            if len(specs) >= COMBO_PAIRS:
                break
            ea = a["expr"] if a["sharpe"] > 0 else f"-({a['expr']})"
            eb = b["expr"] if b["sharpe"] > 0 else f"-({b['expr']})"
            if (ea + eb).count("(") > 58:  # BRAIN refuses expressions with more than 64 operators
                continue
            s = a["settings"]
            specs.append(make_spec("combo", f"rank({ea}) + rank({eb})", PRIMARY_SCOPE,
                                   max(s["decay"], b["settings"]["decay"]), s["neutralization"],
                                   category=a.get("category"), dataset=a.get("dataset"),
                                   idea=f"combo:{a['key'][:6]}+{b['key'][:6]}",
                                   fields_used=[x for x in (a.get("field"), b.get("field")) if x]))
        return specs

    def fresh_pool(self) -> list[dict]:
        """Best result per new field (found since FRESH_SINCE, not used by any submitted alpha)."""
        best: dict[str, dict] = {}
        for r in self.tried.values():
            if r.get("scope") != PRIMARY_SCOPE or r.get("kind") not in ("screen", "variant", "library", "boost"):
                continue
            if r.get("error") or r.get("sharpe") is None or r.get("fitness") is None:
                continue
            if str(r.get("ts", "")) < FRESH_SINCE or not r.get("field") or self.near_submitted(r["field"]):
                continue
            if abs(r["sharpe"]) < FRESH_MIN_SHARPE or abs(r["fitness"]) < FRESH_MIN_FITNESS or abs(r["sharpe"]) > 8:
                continue
            if abs(r.get("turnover") or 0) > 0.6 or abs(r["sharpe"]) > 4:  # >4 is a data artefact
                continue
            if (r.get("checks") or {}).get("CONCENTRATED_WEIGHT") == "FAIL" or CROWDED.search(r["expr"]):
                continue
            cov = max((c.get(r["field"], {}).get("coverage") or 0) for c in self.catalogs.values()) \
                if self.catalogs else 1.0
            if cov < 0.6:
                continue
            f = r["field"]
            if f not in best or abs(r["fitness"]) > abs(best[f]["fitness"]):
                best[f] = r
        return sorted(best.values(), key=lambda r: -abs(r["fitness"]))[:60]

    def fresh_combo_specs(self) -> list[dict]:
        """Pairs (and a few triples) of fresh signals, different fields, different datasets preferred."""
        pool = self.fresh_pool()
        if len(pool) < 2:
            return []

        def signed(r):
            return r["expr"] if r["sharpe"] > 0 else f"-({r['expr']})"

        def spec(parts):
            # add(..., filter=true) treats a missing value as 0, so a stock missing one signal still gets
            # the others; a plain "+" left it blank and piled the weight on a few stocks (12-07 night).
            e = f"rank({signed(parts[0])})"
            for r in parts[1:]:
                e = f"add({e}, rank({signed(r)}), filter=true)"
            if too_long(e):
                return None
            a = parts[0]
            return make_spec("combo", e, PRIMARY_SCOPE, max(r["settings"]["decay"] for r in parts),
                             a["settings"]["neutralization"], category=a.get("category"), dataset=a.get("dataset"),
                             idea="fresh:" + "+".join(r["key"][:6] for r in parts),
                             fields_used=[r["field"] for r in parts])

        groups = []
        for i, a in enumerate(pool):
            for b in pool[i + 1:]:
                if a["field"] == b["field"]:
                    continue
                bonus = 0.3 if a.get("dataset") != b.get("dataset") else 0.0
                groups.append((abs(a["fitness"]) + abs(b["fitness"]) + bonus, [a, b]))
        top_ds = []  # triples: the best signal of each of the top datasets
        for r in pool:
            if r.get("dataset") not in {x.get("dataset") for x in top_ds}:
                top_ds.append(r)
        for i in range(len(top_ds)):
            for j in range(i + 1, len(top_ds)):
                for k in range(j + 1, min(len(top_ds), 6)):
                    parts = [top_ds[i], top_ds[j], top_ds[k]]
                    groups.append((sum(abs(r["fitness"]) for r in parts) + 0.3, parts))
        groups.sort(key=lambda g: -g[0])
        out, used = [], {}
        for _, parts in groups:
            if any(used.get(r["field"], 0) >= 5 for r in parts):  # spread across signals
                continue
            sp = spec(parts)
            if sp and sp["key"] not in self.tried and sp["key"] not in self.inflight:
                out.append(sp)
                for r in parts:
                    used[r["field"]] = used.get(r["field"], 0) + 1
            if len(out) >= FRESH_PER_HOUR:
                break
        return out

    def queue_fresh_combos(self) -> None:
        queued = {sp["key"] for sp in self.priority}
        new = [sp for sp in self.fresh_combo_specs() if sp["key"] not in queued]
        if new:
            self.priority.extend(new)
            log(f"fresh combos: {len(new)} combinations of new-field signals queued "
                f"({len(self.fresh_pool())} signals in the pool)")

    def candidates(self):
        """Every screen, in search order: seeds, template pass 1 over every field, combinations, later passes.
        2026-12-02: combos moved after pass 1. They are built from old near misses, and on 12-02 all 11
        combo winners were copies (corr 0.77-0.95) of alphas already submitted; new fields come first."""
        yield from self.seed_specs()
        # 2026-12-09: the idea library is off (324 simulations since 12-02, none reached Fitness 1)
        yield from self.pattern_specs()  # 2026-12-08: proven structures of submitted alphas, on new data
        yield from self.sweep_specs()    # 2026-12-07: one quick screen for every field never tested
        passes = sorted({t["pass"] for t in TEMPLATES.values()})
        for p in passes:
            if p == 2:
                yield from self.combo_specs()
            names = [n for n, t in TEMPLATES.items() if t["pass"] == p]
            for fid in self.order:
                for tname in names:
                    for sid in self.scopes:
                        f = self.catalogs.get(sid, {}).get(fid)
                        if f:
                            spec = self.template_spec(tname, f, sid)
                            if spec:
                                yield spec

    @staticmethod
    def crowded(spec: dict) -> bool:
        e = spec.get("expr") or ""
        if str(spec.get("idea") or "").startswith("ortho:") or "pv13_" in e:
            return False
        return bool(CROWDED.search(e))

    def queue_ortho(self, rec: dict, other: str) -> bool:
        """Retry a good alpha that repeats submitted alpha `other`, with `other`'s part regressed out."""
        if rec.get("kind") == "ortho" or other not in self.submitted:
            return False
        code = (self.submitted[other].get("code") or "").strip()
        if not code or ";" in code or "\n" in code or re.search(r"^\s*[A-Za-z_]\w*\s*=(?!=)", code):
            return False  # multi-line formulas can't be nested
        e = rec["expr"] if (rec.get("sharpe") or 0) > 0 else f"-({rec['expr']})"
        if "regression_neut" not in self._bad_ops:
            expr = f"regression_neut({e}, {code})"
        else:  # unproven on this account; if BRAIN refuses it, lean against the copied alpha instead
            expr = f"rank({e}) - 0.5 * rank({code})"
        if too_long(expr):
            return False
        s = rec["settings"]
        spec = make_spec("ortho", expr, rec["scope"], s["decay"], s["neutralization"], s.get("truncation", 0.08),
                         category=rec.get("category"), dataset=rec.get("dataset"), field=rec.get("field"),
                         idea=f"ortho:{other}:{rec.get('idea') or rec['key'][:6]}",
                         fields_used=rec.get("fields_used"))
        if spec["key"] in self.tried or spec["key"] in self.inflight:
            return False
        self.priority.appendleft(spec)
        return True

    def queue_ortho_backlog(self) -> None:
        """The best recent alphas that passed BRAIN's tests but were dropped as repeats get one retry each."""
        recs = [r for r in self.tried.values()
                if str(r.get("ts", "")) >= "2026-12-01" and r.get("alpha") and not r.get("error")
                and r.get("kind") != "ortho" and r.get("alpha") not in self.sent
                and (r.get("fitness") or 0) >= 1 and (r.get("sharpe") or 0) >= 1.25
                and r.get("checks") and not any(v == "FAIL" for v in r["checks"].values())]
        recs.sort(key=lambda r: -(r.get("fitness") or 0))
        n, ideas = 0, set()
        for r in recs[:150]:
            if n >= ORTHO_BACKLOG:
                break
            if (r.get("idea"), r.get("dataset")) in ideas:
                continue
            rep = self.repeat_of(r)
            if rep and self.queue_ortho(r, rep[0]):
                ideas.add((r.get("idea"), r.get("dataset")))
                n += 1
        log(f"ortho: {n} earlier good alphas queued again with the submitted alpha they copied removed")

    def near_submitted(self, fid: str | None) -> bool:
        """True if a submitted alpha uses this field or a sibling of it (2026-12-08: most copies this week
        came from siblings of fields already submitted, e.g. other implied-volatility windows)."""
        return bool(fid) and (fid in self.submitted_fields or field_stem(fid) in self.submitted_stems)

    def submitted_patterns(self) -> list[dict]:
        """One-field submitted alphas turned into templates: the field (and its vec_ wrapper) becomes {x}."""
        out, seen = [], set()
        subs = sorted(self.submitted.items(), key=lambda kv: -(kv[1].get("fitness") or 0))
        for aid, sub in subs:
            code = sub.get("code") or ""
            fields = [f for f in sub.get("fields") or [] if f not in PATTERN_BASE]  # price/volume = structure
            if len(fields) != 1 or not code:
                continue
            f = fields[0]
            t = re.sub(rf"vec_(avg|sum)\(\s*{re.escape(f)}\s*\)", "{x}", code)
            t = re.sub(rf"\b{re.escape(f)}\b", "{x}", t)
            if "{x}" not in t or t in seen:
                continue
            seen.add(t)
            out.append({"id": aid, "template": t, "settings": sub.get("settings") or {}})
        return out

    def pattern_specs(self):
        """Every submitted alpha's structure applied to new data (fields no submitted alpha or sibling uses),
        signals the sweep already saw first, then the best-covered untested fields, datasets taking turns."""
        pats = self.submitted_patterns()
        if not pats:
            return
        seen_sharpe: dict[str, float] = {}
        for r in self.tried.values():
            if r.get("field") and not r.get("error") and r.get("sharpe") is not None:
                seen_sharpe[r["field"]] = max(seen_sharpe.get(r["field"], 0), abs(r["sharpe"]))
        log(f"patterns: {len(pats)} structures from your submitted alphas, applied to new data")
        for pat in pats:
            st = pat["settings"]
            sid = f"{st.get('region', 'USA')}/{st.get('delay', 1)}/{st.get('universe', 'TOP3000')}"
            if sid not in self.scopes:
                sid = PRIMARY_SCOPE if PRIMARY_SCOPE in self.scopes else self.scopes[0]
            cat = self.catalogs.get(sid, {})
            by_ds: dict[str, list] = {}
            for fid, f in cat.items():
                if self.near_submitted(fid) or (f.get("coverage") or 0) < PATTERN_MIN_COVERAGE:
                    continue
                by_ds.setdefault(f["dataset"], []).append(
                    (-seen_sharpe.get(fid, 0), -(f.get("coverage") or 0), fid, f))
            queues = {ds: deque(sorted(v)) for ds, v in by_ds.items()}
            picked = 0
            while queues and picked < PATTERN_FIELDS:
                for ds in sorted(queues, key=lambda d: queues[d][0][:2] if queues[d] else (0, 0)):
                    if picked >= PATTERN_FIELDS:
                        break
                    q = queues[ds]
                    _, _, fid, f = q.popleft()
                    if not q:
                        del queues[ds]
                    x = field_expr(f)
                    if x is None:
                        continue
                    expr = pat["template"].replace("{x}", x)
                    if too_long(expr):
                        continue
                    picked += 1
                    yield make_spec("pattern", expr, sid, st.get("decay", 4),
                                    st.get("neutralization", "INDUSTRY"), st.get("truncation", 0.08),
                                    field=fid, dataset=f["dataset"], category=f.get("category"),
                                    idea=f"pattern:{pat['id']}")

    def sweep_specs(self):
        """One screen per never-tested field, every dataset taking turns (self.order), primary scope only."""
        tested = {r.get("field") for r in self.tried.values() if r.get("field")}
        sid = PRIMARY_SCOPE if PRIMARY_SCOPE in self.scopes else (self.scopes[0] if self.scopes else None)
        if sid is None or SWEEP_TEMPLATE not in TEMPLATES:
            return
        left = [fid for fid in self.order if fid not in tested and fid in self.catalogs.get(sid, {})
                and not self.near_submitted(fid)]
        if left:
            log(f"sweep: {len(left)} fields never tested; one quick screen each ({SWEEP_TEMPLATE}, {sid})")
        for fid in left:
            spec = self.template_spec(SWEEP_TEMPLATE, self.catalogs[sid][fid], sid)
            if spec:
                yield spec

    def resolve(self, spec: dict | None) -> dict | None:
        """The spec to run for this candidate, or None if it's done (or running)."""
        if spec is None:
            return None
        k = spec["key"]
        if k in self.inflight or self.crowded(spec):
            return None
        if "regression_neut(" in spec.get("expr", "") and "regression_neut" in self._bad_ops:
            return None
        rec = self.tried.get(k)
        if rec is None:
            return spec
        if rec.get("unit_issue") and spec.get("template") and not spec.get("unitfree"):
            f = self.catalogs.get(spec["scope"], {}).get(spec.get("field"))
            if f:
                return self.resolve(self.template_spec(spec["template"], f, spec["scope"], unitfree=True))
        return None

    def next_spec(self) -> dict | None:
        # 2026-12-08: overnight, families and combos took every slot and the 10 new library ideas never ran.
        self._turn = getattr(self, "_turn", 0) + 1
        if self._turn % 3 == 0 and self.gen is not None:
            s = self._next_from_gen()
            if s:
                return s
        for fam in self.fam_active.values():  # finish promising ideas first
            for s in fam["specs"]:
                if s["key"] not in self.tried and s["key"] not in self.inflight and not self.crowded(s):
                    return s
        while self.priority:
            s = self.resolve(self.priority.popleft())
            if s:
                return s
        return self._next_from_gen()

    def _next_from_gen(self) -> dict | None:
        if self.gen is None:
            return None
        while True:
            try:
                s = self.resolve(next(self.gen))
            except StopIteration:
                self.gen = None
                return None
            if s:
                return s

    def run_spec(self, spec: dict) -> dict | None:
        """Worker thread: simulate one spec. Returns the record, or None to put it back in the queue."""
        try:
            sim = self.brain.simulate(spec["expr"], spec["settings"])
        except B.NetworkError as e:
            log(f"connection problem, idea goes back in the queue: {e}")
            return None
        rec = dict(spec)
        rec["ts"] = utc_now()
        rec["alpha"] = sim.get("alpha")
        rec["status"] = sim.get("status")
        if not sim.get("alpha"):
            msg = sim.get("message") or sim.get("status") or "error"
            if sim.get("status") == "TIMEOUT":
                return None
            rec["error"] = msg[:300]
            rec["unit_issue"] = "unit" in msg.lower()
            return rec
        try:
            rec.update(B.is_stats(self.brain.alpha(sim["alpha"])))
        except B.NetworkError:
            return None
        if rec.get("checks", {}).get("UNITS") == "FAIL":
            rec["unit_issue"] = True
        return rec

    # -------------------------------------------------------------- results
    def handle(self, spec: dict, rec: dict | None) -> None:
        if rec is None:
            n = self.fail_counts.get(spec["key"], 0) + 1
            self.fail_counts[spec["key"]] = n
            if n >= 3:  # don't loop forever on one idea
                rec = dict(spec, ts=utc_now(), error="gave up after 3 failed attempts")
            else:
                self.priority.append(spec)  # back in the queue
                return
        sid = rec["scope"]
        if rec.get("error"):
            log(f"[{sid}] {rec['kind']} error: {rec['error'][:120]}")
            log(f"    expr: {rec['expr']}", private=True)
        else:
            log(f"[{sid}] {rec['kind']} {rec['alpha']}  Sharpe {num(rec.get('sharpe'))}  "
                f"Fitness {num(rec.get('fitness'))}  TO {pct(rec.get('turnover'))}")
            log(f"    {rec.get('template') or rec.get('idea', '')}: {rec['expr']}  "
                f"(decay {rec['settings']['decay']}, {rec['settings']['neutralization']})", private=True)
        # open a tuning family before recording, so a hard stop cannot lose it
        if rec.get("kind") == "ortho" and "regression_neut" in (rec.get("error") or "") \
                and "operator" in (rec.get("error") or ""):
            self._bad_ops.add("regression_neut")
            log("ortho: BRAIN does not allow regression_neut on this account; retries switch to a partial hedge")
        promising = (rec["kind"] in ("screen", "seed", "combo", "library", "pattern", "ortho")
                     and not rec.get("error")
                     and abs(rec.get("sharpe") or 0) >= SCREEN_SHARPE)
        if promising:
            rep_of = self.repeat_of(rec)
            if rep_of:
                other, c = rep_of
                if self.queue_ortho(rec, other):
                    log(f"[{sid}] {rec['alpha']}: repeats {other} (corr {c:.2f}); retrying with {other}'s part removed")
                else:
                    log(f"[{sid}] {rec['alpha']}: repeats {other} (corr {c:.2f}); not tuned, moving on")
                self.fam_closed[rec["key"]] = "repeat"
            else:
                self.open_family(rec)
        self.record(rec)
        if rec.get("unit_issue") and rec["kind"] == "screen" and not rec.get("unitfree"):
            self.priority.append(spec)  # resolve() turns it into the unit-free form
        self.check_families()

    def repeat_of(self, rec: dict) -> tuple[str, float] | None:
        """Is this promising screen the same trade as an alpha you've submitted (or one already found)?
        Tuning barely changes that, so a repeat would cost ~13 simulations and then fail gate 4 /
        SELF_CORRELATION. Returns (alpha, correlation) or None."""
        try:
            daily = self.pnl_of(rec["alpha"])
        except B.BrainError:
            return None
        sign = 1 if (rec.get("sharpe") or 0) > 0 else -1
        others = list(self.submitted) + [w["id"] for w in self.ready]
        best, best_c = None, 0.0
        for o in others:
            if o in self.pnl and o != rec["alpha"]:
                c = sign * pearson(daily, self.pnl[o])
                if c > best_c:
                    best, best_c = o, c
        return (best, best_c) if best and best_c >= REPEAT_CORR else None

    def tuning_variants(self, rec: dict) -> list[dict]:
        sign = 1 if (rec.get("sharpe") or 0) > 0 else -1
        sid = rec["scope"]
        neuts, _ = category_settings(rec.get("category", "other"))
        decays = tune_decays(rec.get("turnover"))
        s0 = rec["settings"]
        meta = {k: rec.get(k) for k in ("template", "field", "dataset", "category", "x", "unitfree", "idea",
                                        "fields_used")}
        specs = []
        if rec.get("template"):
            t = TEMPLATES[rec["template"]]
            uf = bool(rec.get("unitfree"))
            specs.append(make_spec("variant", build_expr(rec["template"], rec["x"], rec.get("w"), sign, uf), sid,
                                   s0["decay"], s0["neutralization"], s0["truncation"], w=rec.get("w"), sign=sign,
                                   **meta))
            for w in t["windows"]:
                expr = build_expr(rec["template"], rec["x"], w, sign, uf)
                for d in decays:
                    for n in neuts:
                        specs.append(make_spec("variant", expr, sid, d, n, w=w, sign=sign, **meta))
        else:
            base = rec["expr"] if sign > 0 else f"-({rec['expr']})"
            specs.append(make_spec("variant", base, sid, s0["decay"], s0["neutralization"], s0["truncation"],
                                   sign=sign, **meta))
            for d in decays:
                for n in neuts:
                    for tr in (0.08, 0.05):
                        specs.append(make_spec("variant", base, sid, d, n, tr, sign=sign, **meta))
        seen, out = set(), []
        for s in specs:
            if s["key"] not in seen:
                seen.add(s["key"])
                out.append(s)
        return out

    def open_family(self, rec: dict, kind: str = "tune", specs: list[dict] | None = None,
                    stability: float | None = None, parent: str | None = None, fid: str | None = None) -> None:
        fid = fid or (rec["key"] if kind == "tune" else f"{kind}-{rec['key']}")
        if fid in self.fam_active or fid in self.fam_closed:
            return
        specs = specs if specs is not None else self.tuning_variants(rec)
        specs = [s for s in specs if not self.crowded(s)]
        for s in specs:
            s["family"] = fid
        self.fam_active[fid] = {
            "id": fid, "kind": kind, "scope": specs[0]["scope"] if specs else rec["scope"],
            "idea": rec.get("idea") or fid[:8], "origin": rec["key"], "opened": utc_now(),
            "stability": stability, "parent": parent, "specs": specs,
        }
        self._roll_day()
        self.state["families"] = self.state.get("families", 0) + 1
        self.save_families()
        log(f"[{rec['scope']}] promising ({kind}): family {fid[:12]} with {len(specs)} variants")

    def check_families(self) -> None:
        done = [f for f in self.fam_active.values()
                if all(s["key"] in self.tried for s in f["specs"])]
        for fam in done:
            try:
                outcome = self.gate_family(fam)
            except B.IdentityCheckRequired:
                raise
            except B.BrainError as e:
                log(f"family {fam['id'][:12]}: gating interrupted ({e}); will retry")
                continue
            self.fam_active.pop(fam["id"], None)
            self.fam_closed[fam["id"]] = outcome
            self.save_families()

    # ---------------------------------------------------------------- gates
    @staticmethod
    def min_fitness(rec: dict) -> float:
        return MIN_FITNESS_D0 if rec["settings"]["delay"] == 0 else MIN_FITNESS

    def gate1(self, r: dict) -> bool:
        return (not r.get("error") and (r.get("sharpe") or 0) > 0
                and (r.get("fitness") or 0) >= self.min_fitness(r)
                and not B.failed_checks(r.get("checks", {})))

    def gate_family(self, fam: dict) -> str:
        recs = [self.tried[s["key"]] for s in fam["specs"]]
        ok = [r for r in recs if not r.get("error")]
        if fam.get("stability") is not None:
            stab = fam["stability"]
        else:
            stab = sum(1 for r in ok if (r.get("sharpe") or 0) >= SCREEN_SHARPE) / max(len(recs), 1)
        tag = f"family {fam['id'][:12]}"

        if fam["kind"] == "subuni":  # each smaller-universe version stands on its own
            cands = [r for r in ok if self.gate1(r)]
            if not cands:
                return "subuni: gate 1"
            won = self.evaluate(cands[0], fam, stab)
            return "winner" if won else "subuni: rejected"

        cands = sorted((r for r in ok if self.gate1(r)), key=lambda r: -(r.get("fitness") or 0))[:GATE_TOP_N]
        if not cands:
            if fam["kind"] == "tune" and stab >= MIN_STABILITY and self.repair_weight(ok, stab):
                log(f"{tag}: strong but over-concentrated; repairing")
                return "repairing"
            # 2026-12-09: size repair is off (80 simulations, none passed).
            if fam["kind"] == "tune" and self.boost_fitness(ok, stab, fam["id"]):
                log(f"{tag}: Sharpe is there but Fitness is short; trying smoother versions")
                return "boosting"
            log(f"{tag}: no variant passes gate 1 (stability {stab:.0%})")
            return "gate 1"
        if stab < MIN_STABILITY:
            log(f"{tag}: rejected by gate 2, stability {stab:.0%} < {MIN_STABILITY:.0%}")
            return "gate 2"
        for c in cands:
            if self.evaluate(c, fam, stab):
                return "winner"
        return "gates 3-5"

    def weight_only(self, r: dict) -> bool:
        """Strong variant whose only failed check is weight concentration."""
        return (not r.get("error") and (r.get("sharpe") or 0) > 0
                and (r.get("fitness") or 0) >= self.min_fitness(r)
                and B.failed_checks(r.get("checks", {})) == ["CONCENTRATED_WEIGHT"])

    def repair_weight(self, recs: list[dict], stab: float) -> bool:
        """Open repair families for the (up to 2) best over-concentrated variants. True if any opened."""
        best = sorted((r for r in recs if self.weight_only(r)), key=lambda r: -(r.get("fitness") or 0))[:2]
        opened = False
        for r in best:
            fid = f"repair2-{r['key']}"
            if fid in self.fam_active or fid in self.fam_closed:
                continue
            self.open_repair(r, stab, fid)
            opened = True
        return opened

    def open_repair(self, best: dict, stab: float, fid: str) -> None:
        """Concentration comes from days when few stocks have data: fill gaps longer, spread weight by rank,
        and cap each stock tighter."""
        e, s = best["expr"], best["settings"]
        meta = {k: best.get(k) for k in ("category", "dataset", "field", "idea", "template")}
        d, n, t = s["decay"], s["neutralization"], s["truncation"]
        forms = [(f"ts_backfill({e}, 22)", t), (f"ts_backfill({e}, 66)", t), (f"ts_backfill({e}, 66)", 0.05),
                 (f"rank(ts_backfill({e}, 66))", t), (f"group_rank(ts_backfill({e}, 66), subindustry)", t),
                 (e, 0.03)]
        specs = [make_spec("repair", x, best["scope"], d, n, tr, **meta) for x, tr in forms]
        self.open_family(best, kind="repair", specs=specs, stability=stab, fid=fid)

    @staticmethod
    def boostable(r: dict) -> bool:
        """Good Sharpe, Fitness short, and turnover high enough that smoothing can lift Fitness
        (Fitness ~ Sharpe * sqrt(returns / max(turnover, 12.5%)), so below ~15% turnover it can't)."""
        if r.get("error") or (r.get("sharpe") or 0) < BOOST_MIN_SHARPE:
            return False
        fit, to = r.get("fitness") or 0, abs(r.get("turnover") or 0)
        need = MIN_FITNESS_D0 if r["settings"]["delay"] == 0 else MIN_FITNESS
        return BOOST_MIN_FITNESS <= fit < need and to >= 0.15

    def boost_fitness(self, recs: list[dict], stab: float, parent_fid: str) -> bool:
        """Open a boost family for the best boostable variant: lower turnover without changing the idea."""
        best = sorted((r for r in recs if self.boostable(r)), key=lambda r: -(r.get("fitness") or 0))[:1]
        for r in best:
            fid = f"boost-{r['key']}"
            if fid in self.fam_active or fid in self.fam_closed:
                return False
            e, st = r["expr"], r["settings"]
            meta = {k: r.get(k) for k in ("category", "dataset", "field", "idea", "template")}
            d, n, t = st["decay"], st["neutralization"], st["truncation"]
            forms = [(f"ts_decay_linear({e}, 10)", d), (f"ts_mean({e}, 5)", d), (e, max(2 * d, 12)),
                     (f"trade_when(volume > ts_mean(volume, 20), {e}, -1)", d),
                     (f"rank(ts_decay_linear({e}, 20))", d), (f"ts_decay_linear({e}, 5)", max(d, 6))]
            specs = [make_spec("boost", x, r["scope"], dd, n, t, **meta) for x, dd in forms
                     if x.count("(") <= 58]
            self.open_family(r, kind="boost", specs=specs, stability=stab, fid=fid)
            return True
        return False

    def size_only(self, r: dict) -> bool:
        """Good enough on Sharpe/Fitness; the only failed check is the large-cap (sub-universe) Sharpe."""
        return (not r.get("error") and 0 < (r.get("sharpe") or 0) < 8
                and (r.get("fitness") or 0) >= self.min_fitness(r)
                and B.failed_checks(r.get("checks", {})) == ["LOW_SUB_UNIVERSE_SHARPE"])

    def repair_size(self, recs: list[dict], stab: float) -> bool:
        """Open a size-repair family for the best variant that only fails LOW_SUB_UNIVERSE_SHARPE:
        weight by market cap, or keep only the larger stocks, so the large-cap part carries the signal."""
        best = sorted((r for r in recs if self.size_only(r)), key=lambda r: -(r.get("fitness") or 0))[:1]
        for r in best:
            fid = f"size-{r['key']}"
            if fid in self.fam_active or fid in self.fam_closed:
                return False
            e, st = r["expr"], r["settings"]
            meta = {k: r.get(k) for k in ("category", "dataset", "field", "idea", "template")}
            d, n, t = st["decay"], st["neutralization"], st["truncation"]
            forms = [f"rank({e}) * rank(cap)", f"({e}) * sqrt(rank(cap))",
                     f"trade_when(rank(cap) > 0.4, {e}, -1)",
                     f"group_neutralize(rank({e}) * rank(cap), bucket(rank(cap), range=\"0.1,1,0.1\"))"]
            specs = [make_spec("sizefix", x, r["scope"], d, n, t, **meta) for x in forms if x.count("(") <= 60]
            self.open_family(r, kind="sizefix", specs=specs, stability=stab, fid=fid)
            return True
        return False

    def rescue_size_failures(self) -> None:
        """Size-repair finished families whose best variant failed only on LOW_SUB_UNIVERSE_SHARPE
        (strongest first, copies of submitted alphas skipped, at most SIZE_RESCUE_MAX per run)."""
        by_fam: dict[str, list[dict]] = {}
        for r in self.tried.values():
            f = r.get("family")
            if f and self.size_only(r) and not f.startswith("size-") and f"size-{r['key']}" not in self.fam_closed:
                by_fam.setdefault(f, []).append(r)
        ranked = sorted(by_fam.items(), key=lambda kv: -max(r.get("fitness") or 0 for r in kv[1]))
        if not self.submitted and self.brain is not None:
            self.refresh_submitted()
        n = skipped = 0
        for fid, recs in ranked:
            if n >= SIZE_RESCUE_MAX:
                break
            if self.fam_closed.get(fid) in ("winner", "size repair") or fid in self.fam_active:
                continue
            best = max(recs, key=lambda r: r.get("fitness") or 0)
            if self.brain is not None and self.repeat_of(best):
                skipped += 1
                continue
            fam_recs = [r for r in self.tried.values() if r.get("family") == fid and not r.get("error")]
            stab = sum(1 for r in fam_recs if (r.get("sharpe") or 0) >= SCREEN_SHARPE) / max(len(fam_recs), 1)
            if self.repair_size(recs, stab):
                self.fam_closed[fid] = "size repair"
                n += 1
        if n or skipped:
            log(f"size-repairing {n} earlier alphas that failed only on large-cap Sharpe "
                f"({skipped} skipped as copies of submitted alphas)")

    def rescue_fitness_failures(self) -> None:
        """Boost finished families that failed gate 1 with a good Sharpe but Fitness short (once each,
        strongest first, at most BOOST_RESCUE_MAX per run)."""
        by_fam: dict[str, list[dict]] = {}
        for r in self.tried.values():
            f = r.get("family")
            if f and r.get("kind") == "variant" and self.fam_closed.get(f) == "gate 1":
                by_fam.setdefault(f, []).append(r)
        ranked = []
        for fid, recs in by_fam.items():
            b = [r for r in recs if self.boostable(r)]
            if b and f"boost-{max(b, key=lambda r: r.get('fitness') or 0)['key']}" not in self.fam_closed:
                stab = sum(1 for r in recs if (r.get("sharpe") or 0) >= SCREEN_SHARPE) / max(len(recs), 1)
                ranked.append((max(r.get("fitness") or 0 for r in b), fid, recs, stab))
        ranked.sort(key=lambda t: -t[0])
        if not self.submitted and self.brain is not None:
            self.refresh_submitted()  # needed for the repeat check below
        n = skipped = 0
        for _, fid, recs, stab in ranked[:BOOST_RESCUE_MAX * 2]:
            if n >= BOOST_RESCUE_MAX:
                break
            best = max((r for r in recs if self.boostable(r)), key=lambda r: r.get("fitness") or 0)
            if self.brain is not None and self.repeat_of(best):
                self.fam_closed[fid] = "repeat"
                skipped += 1
                continue
            if self.boost_fitness(recs, stab, fid):
                self.fam_closed[fid] = "boosting"
                n += 1
        if n or skipped:
            log(f"boosting {n} earlier ideas that had the Sharpe but fell short on Fitness "
                f"({skipped} skipped as copies of submitted alphas)")

    def rescue_weight_failures(self) -> None:
        """Re-repair finished families whose best variants failed only on weight concentration."""
        by_fam: dict[str, list[dict]] = {}
        for r in self.tried.values():
            f = r.get("family")
            if f and r.get("kind") == "variant" and self.fam_closed.get(f) in ("gate 1", "repairing"):
                by_fam.setdefault(f, []).append(r)
        n = 0
        for fid, recs in by_fam.items():
            stab = sum(1 for r in recs if (r.get("sharpe") or 0) >= SCREEN_SHARPE) / max(len(recs), 1)
            if stab >= MIN_STABILITY and self.repair_weight(recs, stab):
                n += 1
        if n:
            log(f"re-repairing {n} earlier families that failed only on weight concentration")

    def pnl_of(self, alpha_id: str) -> dict:
        if alpha_id not in self.pnl:
            self.pnl[alpha_id] = dict(self.brain.daily_pnl(alpha_id))
        return self.pnl[alpha_id]

    def evaluate(self, r: dict, fam: dict, stab: float) -> bool:
        """Gates 3-5 for one candidate; on success it becomes a winner. Returns True if it did."""
        aid = r["alpha"]
        if aid in self.sent or aid in self.submitted:  # same simulation reached through another family
            return False
        evaluated = self.state.setdefault("evaluated", [])
        if aid in evaluated:  # already judged (and rejected) through another family
            return False
        evaluated.append(aid)
        del evaluated[:-5000]
        # gate 3: year consistency
        years = {}
        for row in self.brain.yearly_stats(aid):
            y, sh = row.get("year"), row.get("sharpe")
            if y is not None and sh is not None:
                years[str(y)] = round(float(sh), 2)
        bad = sum(1 for v in years.values() if v < 0)
        daily = self.pnl_of(aid)
        recent = sharpe_of([daily[d] for d in sorted(daily)[-504:]])
        if bad > MAX_BAD_YEARS:
            log(f"{aid}: rejected by gate 3, {bad} losing years")
            return False
        if recent < MIN_RECENT_SHARPE:
            log(f"{aid}: rejected by gate 3, last-2-years Sharpe {recent:.2f}")
            return False
        # gate 4: correlation with submitted alphas
        # 2026-12-25: a correlated alpha passes if its Sharpe is 10% above that submitted alpha's (BRAIN's rule,
        # used by quant-miner); BRAIN's official check (gate 5) still has the final word.
        corr_sub, near_sub, blocker = 0.0, None, None
        for sid in self.submitted:
            if sid in self.pnl:
                c = pearson(daily, self.pnl[sid])
                if c > corr_sub:
                    corr_sub, near_sub = c, sid
                sub_sh = self.submitted[sid].get("sharpe")
                if c >= MAX_CORRELATION and not (sub_sh and (r.get("sharpe") or 0) >= SHARPE_EDGE * sub_sh):
                    blocker = blocker or (c, sid)
        if blocker:
            log(f"{aid}: rejected by gate 4, correlation {blocker[0]:.2f} with submitted {blocker[1]}")
            return False
        # gate 5: BRAIN's official pre-submission check
        fails = B.not_passing(self.brain.check(aid))
        for _ in range(2):  # 2026-12-26: ERROR/PENDING is BRAIN not finishing the check, not a failure: ask again
            if not fails or any(" FAIL" in f for f in fails):
                break
            log(f"{aid}: official check incomplete ({'; '.join(fails)}); asking again")
            time.sleep(60)
            fails = B.not_passing(self.brain.check(aid))
        if fails:
            if any(" FAIL" in f for f in fails):
                log(f"{aid}: rejected by gate 5 (official check): {'; '.join(fails)}")
            else:  # still unfinished: not thrown away; the start-of-run re-check of held-back alphas retries it
                log(f"{aid}: official check still incomplete ({'; '.join(fails)}); kept for the next re-check")
            return False

        # passed everything: how does it relate to what was already sent?
        corr_sent, near_sent = 0.0, None
        for sid in self.sent:
            if sid in self.pnl and sid != aid and sid != fam.get("parent"):
                c = pearson(daily, self.pnl[sid])
                if c > corr_sent:
                    corr_sent, near_sent = c, sid
        add = True
        related = None
        if fam["kind"] == "subuni":
            header = f"📉 Smaller-universe version ({r['settings']['universe']}) of {fam.get('parent')}"
            related = fam.get("parent")
        elif corr_sent >= SAME_IDEA_CORR:
            other = self.sent[near_sent]
            related = near_sent
            if (r.get("fitness") or 0) > (other.get("fitness") or 0):
                header = f"🔁 Better version of {near_sent}"
                self.ready = [w for w in self.ready if w["id"] != near_sent]
            else:
                header = f"🔂 Same idea as {near_sent}"
                add = False
        elif corr_sub >= SAME_IDEA_CORR:
            header = f"⚠️ Near-copy of your submitted {near_sub}"
            related = near_sub
        else:
            header = "🆕 New idea"

        w = {"id": aid, "key": r["key"], "family": fam["id"], "idea": fam.get("idea"), "kind": fam["kind"],
             "scope": r["scope"], "settings": r["settings"], "expr": r["expr"],
             "sharpe": r.get("sharpe"), "fitness": r.get("fitness"), "turnover": r.get("turnover"),
             "returns": r.get("returns"), "drawdown": r.get("drawdown"), "margin": r.get("margin"),
             "stability": round(stab, 3), "years": years, "recent_sharpe": round(recent, 2),
             "max_corr_submitted": round(corr_sub, 3), "max_corr_sent": round(corr_sent, 3),
             "relation": header, "related": related, "found": utc_now(), "issued": False,
             "why": self.why_of(r.get("idea") or fam.get("idea"))}
        self.sent[aid] = {"fitness": r.get("fitness"), "found": w["found"], "relation": header}
        if add:
            self.ready.append(w)
            self.save_ready()
        else:
            self.archive_same_idea(w)
        self.save_misc()
        self.save_pnl()
        self.label(aid, fam)
        log(f"WINNER {aid} ({header})  Sharpe {num(w['sharpe'])}  Fitness {num(w['fitness'])}  "
            f"TO {pct(w['turnover'])}  stability {stab:.0%}  corr {corr_sub:.2f}")
        distinct = header.startswith(("🆕", "🔁"))
        if TELEGRAM_MODE == "all" or distinct:
            notify.send(self.winner_message(w))
        # every TOP3000 winner is re-tried on smaller universes
        if fam["kind"] != "subuni" and r["settings"]["universe"] == "TOP3000":
            s = r["settings"]
            for u in SUB_UNIVERSES:
                sid = f"{s['region']}/{s['delay']}/{u}"
                spec = make_spec("subuni", r["expr"], sid, s["decay"], s["neutralization"], s["truncation"],
                                 category=r.get("category"), idea=fam.get("idea"))
                self.open_family(r, kind="subuni", specs=[spec], stability=stab, parent=aid,
                                 fid=f"sub{u}-{r['key']}")
        return True

    def archive_same_idea(self, w: dict) -> None:
        p = STATE_DIR / "same_idea.json"
        items = load_json(p, [])
        items.append(w)
        save_json(p, items[-200:])

    def label(self, aid: str, fam: dict) -> None:
        try:
            self.brain.patch_alpha(aid, name=aid, tags=["passing", f"idea-{fam['id'].split('-')[-1][:5]}"],
                                   color="GREEN")
        except B.BrainError as e:
            log(f"could not label {aid} in BRAIN: {e}")

    @staticmethod
    def winner_message(w: dict) -> str:
        years = " · ".join(f"{y} {v:.1f}" for y, v in sorted(w.get("years", {}).items()))
        why = f"💡 {w['why']}\n" if w.get("why") else ""
        return (f"{w['relation']}\n"
                f"🟢 New alpha ready: {w['id']}\n{why}"
                f"{settings_line(w['settings'])}\n"
                f"Sharpe {num(w['sharpe'])} · Fitness {num(w['fitness'])} · Turnover {pct(w['turnover'])}\n"
                f"Returns {pct(w['returns'])} · Drawdown {pct(w['drawdown'])} · Stability {w['stability']:.0%}\n"
                f"Sharpe by year: {years}\n"
                f"Last 2 years Sharpe {w['recent_sharpe']:.2f} · max corr with your alphas "
                f"{w['max_corr_submitted']:.2f}\n"
                f"Open in BRAIN: {alpha_link(w['id'])}")

    # ------------------------------------------------------- hourly / daily
    def hourly(self, force: bool = False) -> None:
        if not force and time.time() - self.last_hourly < 3600:
            return
        self.last_hourly = time.time()
        if self.refresh_submitted() or time.time() - self.last_recheck >= RECHECK_HOURS * 3600 - 60:
            self.start_recheck()
        try:
            self.daily_pick()
        except B.IdentityCheckRequired:
            raise
        except B.BrainError as e:
            log(f"daily pick postponed: {e}")
        self.daily_report()
        try:
            self.queue_fresh_combos()
        except Exception as e:  # never let this stop the miner
            log(f"fresh combos skipped: {e}")
        self.check_families()
        self.save_misc()

    def daily_pick(self) -> None:
        """Up to DAILY_PICKS verified picks a New York day, sent together (2026-12-05: waiting for pick 1 to
        be submitted cost the second pick on late-start days). Picks are chosen to differ from each other
        (PnL corr < PICK_PAIR_CORR) so submitting one doesn't push the other over self-correlation, and each
        is re-checked with BRAIN right before it is sent."""
        today = ny_today()
        if self.pick.get("date") != today:
            self.pick = {"date": today}
        done = self.submitted_today_count()
        picks = self.pick.get("alphas")
        if picks is None:
            picks = [self.pick["alpha"]] if self.pick.get("alpha") else []
        open_picks = [a for a in picks if a not in self.submitted]
        if len(open_picks) < len(picks):  # you submitted one: refill straight away if a pick is still due
            self.pick["last_try"] = 0
        self.pick["alphas"] = open_picks
        self.pick["alpha"] = open_picks[0] if open_picks else None
        if done >= DAILY_PICKS:
            self.pick["submitted"] = True
            save_json(STATE_DIR / "pick.json", self.pick)
            return
        want = DAILY_PICKS - done - len(open_picks)
        if want > 0 and self.ready and time.time() - self.pick.get("last_try", 0) >= 3600 - 60:
            self.pick["last_try"] = time.time()

            def pnl(aid):
                try:
                    return self.pnl.get(aid) or self.pnl_of(aid)
                except B.BrainError:
                    return {}

            scored = []
            for w in self.ready:
                if w["id"] in open_picks:
                    continue
                d = pnl(w["id"])
                c = max((pearson(d, self.pnl[s]) for s in self.submitted if s in self.pnl), default=0.0)
                scored.append((c, -(w.get("fitness") or 0), w, d))
            scored.sort(key=lambda t: (t[0], t[1]))
            dropped = []
            for c, _, w, d in scored:
                if want <= 0:
                    break
                # must differ from today's other picks: once one is submitted it counts for self-correlation
                pair = max((pearson(d, pnl(o)) for o in open_picks), default=0.0)
                if pair >= PICK_PAIR_CORR:
                    continue
                fails = B.not_passing(self.brain.check(w["id"]))
                if fails:
                    if any(" FAIL" in f for f in fails):  # a real failure, e.g. self-correlation too high
                        dropped.append(w["id"])
                        log(f"{w['id']} now fails: {'; '.join(fails)}; dropped from the ready list")
                    else:  # BRAIN couldn't finish the check (ERROR/PENDING): try again later, keep it
                        log(f"{w['id']} check incomplete ({'; '.join(fails)}); will retry")
                    continue
                open_picks.append(w["id"])
                want -= 1
                n = done + len(open_picks)
                other = (f"It differs from today's other pick (corr {pair:.2f}), so you can submit both.\n"
                         if len(open_picks) > 1 else "")
                why = f"💡 {w['why']}\n" if w.get("why") else ""
                notify.send(f"📅 Pick {n} of {DAILY_PICKS} for today ({today}): {w['id']}\n{why}"
                            f"{settings_line(w['settings'])}\n"
                            f"Sharpe {num(w['sharpe'])} · Fitness {num(w['fitness'])} · "
                            f"Turnover {pct(w['turnover'])}\n"
                            f"BRAIN's check passed just now (self-correlation included); max corr with your "
                            f"submitted alphas {c:.2f}.\n{other}"
                            f"Tap to open it, then press Submit:\n{alpha_link(w['id'])}")
                log(f"today's pick {n}: {w['id']}")
            self.pick["alphas"] = open_picks
            self.pick["alpha"] = open_picks[0] if open_picks else None
            if dropped:
                self.ready = [w for w in self.ready if w["id"] not in dropped]
                self.save_ready()
            if want > 0:
                log(f"{want} pick(s) still due: no other ready alpha passes BRAIN's check and differs enough "
                    f"from today's picks; trying again in an hour")
        if (open_picks and done == 0 and not self.pick.get("reminded")
                and now_ny().hour >= PICK_REMINDER_HOUR_NY):
            self.pick["reminded"] = True
            notify.send(f"⏰ Reminder: you haven't submitted today. Today's picks: {', '.join(open_picks)}. "
                        f"The BRAIN day ends at midnight New York time (5 AM in Nigeria).\n"
                        + "\n".join(alpha_link(a) for a in open_picks))
        save_json(STATE_DIR / "pick.json", self.pick)

    def daily_report(self) -> None:
        today = ny_today()
        if self.state.get("report_date") == today:
            return
        self._roll_day()
        hist = self.state.get("history", {})
        yday = hist.get(max(hist)) if hist else None
        screened = sum(1 for r in self.tried.values() if r.get("kind") == "screen")
        msg = (f"⚪ Daily report ({today})\n"
               f"Simulations: {yday['sims'] if yday else 0} yesterday, {self.state.get('sims', 0)} today so far "
               f"({len(self.tried)} in total, {screened} template screens)\n"
               f"Promising ideas yesterday: {yday['families'] if yday else 0}\n"
               f"Alphas waiting to be submitted: {len(self.ready)}\n"
               f"Ideas being tuned: {len(self.fam_active)}\n"
               f"Submitted alphas on your account: {len(self.submitted)}")
        if notify.send(msg) or not notify.configured():
            self.state["report_date"] = today
        save_json(STATE_DIR / "state.json", self.state)

    # ------------------------------------------------------------------ run
    def start_search(self, force_catalog: bool = False) -> None:
        self.load_catalogs(force_catalog)
        self.refresh_submitted()  # needs the catalogue to map fields
        self.build_order()
        self.gen = self.candidates()
        self._bad_ops = self.bad_operators()
        for fam in self.fam_active.values():  # 2026-12-09: drop pending work on the crowded ingredients
            fam["specs"] = [s for s in fam["specs"] if s["key"] in self.tried or not self.crowded(s)]
        self.rescue_weight_failures()
        self.rescue_fitness_failures()
        try:
            self.queue_ortho_backlog()
        except B.IdentityCheckRequired:
            raise
        except Exception as e:  # never let this stop the miner
            log(f"ortho backlog skipped: {e}")

    def run(self) -> None:
        start = time.time()
        deadline = start + MINER_MINUTES * 60 if MINER_MINUTES > 0 else None
        trim_log()
        log(f"miner starting: scopes {', '.join(self.scopes)}; cap {MAX_SIMS_PER_DAY}/day; "
            f"{'%d min' % MINER_MINUTES if deadline else 'no time limit'}; {len(self.tried)} simulations on record, "
            f"{len(self.fam_active)} families open, {len(self.ready)} ready")
        self.login()
        try:  # 2026-12-29: which BRAIN features this account has (is MULTI_SIMULATION among them?)
            perms = self.brain.get_json("/authentication").get("permissions")
            log(f"account permissions: {perms}")
        except Exception as e:
            log(f"account permissions unavailable: {e}")
        self.start_search()
        self.hourly(force=True)
        pool = ThreadPoolExecutor(CONCURRENCY)
        futures: dict = {}
        idle_logged = cap_logged = False
        try:
            while True:
                now = time.time()
                stopping = deadline is not None and now >= deadline - STOP_MARGIN_MIN * 60
                if deadline is not None and now >= deadline:
                    if futures:
                        log(f"time limit: {len(futures)} simulation(s) in flight go back in the queue")
                    break
                if not stopping:
                    self.poll_catalogs()
                    self.poll_recheck()
                    self.hourly()
                capped = self.sims_today() >= MAX_SIMS_PER_DAY
                if capped and not cap_logged:
                    log(f"daily cap of {MAX_SIMS_PER_DAY} simulations reached; waiting for the next New York day")
                    cap_logged = True
                if not capped:
                    cap_logged = False
                while not stopping and not capped and len(futures) < CONCURRENCY:
                    spec = self.next_spec()
                    if spec is None:
                        break
                    idle_logged = False
                    self.inflight.add(spec["key"])
                    self.count_sim()
                    futures[pool.submit(self.run_spec, spec)] = spec
                    capped = self.sims_today() >= MAX_SIMS_PER_DAY
                if not futures:
                    if stopping:
                        break
                    if self.gen is None and not capped and not self.fam_active:
                        if not idle_logged:
                            log(f"search space exhausted; idling, re-checking for new datasets every "
                                f"{IDLE_RECHECK_HOURS} hours")
                            idle_logged = True
                        if time.time() - self.last_idle_refresh > IDLE_RECHECK_HOURS * 3600:
                            self.last_idle_refresh = time.time()
                            self.start_search(force_catalog=self.last_idle_refresh - start > 60)
                            continue
                    time.sleep(60)
                    continue
                done, _ = wait(list(futures), timeout=30, return_when=FIRST_COMPLETED)
                for fut in done:
                    spec = futures.pop(fut)
                    self.inflight.discard(spec["key"])
                    try:
                        rec = fut.result()
                    except B.IdentityCheckRequired as e:
                        self.identity_check(e)
                        rec = None
                    except B.AuthError:
                        raise
                    except Exception as e:  # never let one odd response kill the run
                        log(f"unexpected error on one simulation: {e!r}")
                        log(traceback.format_exc(), private=True)
                        rec = None
                    self.handle(spec, rec)
        except KeyboardInterrupt:
            log("stopped by user; progress is saved")
        finally:
            self.save_misc()
            self.save_families()
            log(f"run finished: {self.state.get('sims', 0)} simulations today, {len(self.ready)} ready, "
                f"{len(self.fam_active)} families open")
            pool.shutdown(wait=False, cancel_futures=True)
        # in-flight simulations are abandoned (they'll be re-run next time); don't wait for them
        sys.stdout.flush()
        os._exit(0)


# ================================================================ commands
def cmd_ready() -> None:
    m = Miner()
    m.login()
    if not m.ready:
        print("ready list is empty")
        return
    for w in m.ready:
        try:
            fails = B.not_passing(m.brain.check(w["id"]))
        except B.BrainError as e:
            fails = [f"(check unavailable: {e})"]
        status = "OK" if not fails else "NOW FAILS " + ", ".join(fails)
        print(f"{w['id']}  {status}\n  {w['relation']}\n  {settings_line(w['settings'])}\n"
              f"  Sharpe {num(w['sharpe'])}  Fitness {num(w['fitness'])}  TO {pct(w['turnover'])}  "
              f"stability {w['stability']:.0%}  corr {w['max_corr_submitted']:.2f}\n  {w['expr']}\n")


def cmd_status() -> None:
    m = Miner(connect=False)
    kinds: dict[str, int] = {}
    for r in m.tried.values():
        kinds[r.get("kind", "?")] = kinds.get(r.get("kind", "?"), 0) + 1
    outcomes: dict[str, int] = {}
    for o in m.fam_closed.values():
        outcomes[o] = outcomes.get(o, 0) + 1
    print(f"simulations on record: {len(m.tried)}  {kinds}")
    lib: dict[tuple, list[int]] = {}
    for r in m.tried.values():
        if r.get("kind") == "library" and not r.get("error"):
            k = (r.get("idea"), r["settings"]["region"])
            v = lib.setdefault(k, [0, 0])
            v[0] += 1
            v[1] += abs(r.get("sharpe") or 0) >= SCREEN_SHARPE
    won: dict[tuple, int] = {}
    for w in load_json(STATE_DIR / "ready.json", []) + load_json(STATE_DIR / "same_idea.json", []):
        if w.get("why"):
            k = (w.get("idea"), w["settings"]["region"])
            won[k] = won.get(k, 0) + 1
    if lib:
        print("idea library (idea / region: screens, promising, winners):")
        for (idea, reg), (n, h) in sorted(lib.items(), key=lambda t: -t[1][1] / t[1][0]):
            print(f"  {idea} / {reg}: {n} screens, {h} promising, {won.get((idea, reg), 0)} winners")
    print(f"today ({m.state.get('date')}): {m.state.get('sims', 0)} simulations")
    print(f"families: {len(m.fam_active)} open, {len(m.fam_closed)} closed {outcomes}")
    print(f"ready: {len(m.ready)}   sent so far: {len(m.sent)}   seeds: {len(m.seeds)}")
    for w in m.ready:
        print(f"  {w['id']}  Fitness {num(w['fitness'])}  Sharpe {num(w['sharpe'])}  {w['scope']}  {w['relation']}")


def cmd_issue() -> None:
    m = Miner(connect=False)
    new = [w for w in m.ready if not w.get("issued")]
    if not new:
        return
    rows = ["| Alpha ID | Scope | Sharpe | Fitness | Turnover | Stability | Max corr | Note |",
            "|---|---|---|---|---|---|---|---|"]
    for w in sorted(new, key=lambda w: -(w.get("fitness") or 0)):
        rows.append(f"| `{w['id']}` | {w['scope']} | {num(w['sharpe'])} | {num(w['fitness'])} | "
                    f"{pct(w['turnover'])} | {w['stability']:.0%} | {w['max_corr_submitted']:.2f} | {w['relation']} |")
        w["issued"] = True
    print(f"{len(new)} new alpha(s) passed every gate. {len(m.ready)} in the ready list in total.\n")
    print("\n".join(rows))
    print("\nOpen BRAIN → Alphas → Unsubmitted, find the ID, check it and submit. "
          "Submit one per BRAIN day (midnight to midnight New York time).")
    m.save_ready()


def main() -> None:
    cmd = sys.argv[1] if len(sys.argv) > 1 else "run"
    if cmd == "run":
        try:
            Miner().run()
        except B.AuthError as e:
            log(f"login failed: {e}")
            sys.exit(1)
    elif cmd == "ready":
        cmd_ready()
    elif cmd == "status":
        cmd_status()
    elif cmd == "issue":
        cmd_issue()
    else:
        print(__doc__)
        sys.exit(1)


if __name__ == "__main__":
    main()
