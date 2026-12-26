# Quant — an automated alpha miner for WorldQuant BRAIN

This repository contains an **autonomous research agent** that finds alphas for
[WorldQuant BRAIN](https://platform.worldquantbrain.com) ready for submission. It runs on GitHub's servers on a
schedule, so neither your PC nor an AI assistant needs to be running. It searches every dataset your
account can use. It keeps only alphas that pass every BRAIN submission test, including the correlation tests,
and also a set of stricter accuracy filters of its own. It then tells you which ones to submit.

> **This repository is public, but the results are not.** The code is open. Everything the miner
> finds (formulas, simulation history, logs) is stored only in `miner_state.enc`, which is encrypted with a key
> held in GitHub Secrets and on the owner's PC. Public logs and notifications show alpha IDs and statistics,
> never formulas. See [Privacy model](#privacy-model).

---

## Contents

1. [Background: what BRAIN is and what an alpha is](#1-background-what-brain-is-and-what-an-alpha-is)
2. [What's in this folder](#2-whats-in-this-folder)
3. [How the miner works](#3-how-the-miner-works)
4. [The accuracy filters, and why each exists](#4-the-accuracy-filters-and-why-each-exists)
5. [Expected results](#5-expected-results)
6. [Setup: running it in the cloud (GitHub Actions)](#6-setup-running-it-in-the-cloud-github-actions)
7. [Daily routine: submitting alphas](#7-daily-routine-submitting-alphas)
8. [Running it locally instead](#8-running-it-locally-instead)
9. [Configuration](#9-configuration)
10. [Limits, risks and rules](#10-limits-risks-and-rules)
- [Privacy model](#privacy-model)
11. [Track record](#track-record)

---

## 1. Background: what BRAIN is and what an alpha is

**WorldQuant BRAIN** is WorldQuant's online platform for testing trading ideas against history ("backtesting").
Users submit good ideas to the **WorldQuant Challenge**. Reaching 10,000 Challenge points makes a user
eligible for the paid **Research Consultant** programme, and Nigeria is an eligible country.

**An alpha** is a formula written in BRAIN's *Fast Expression* language, for example:

```
ts_rank(operating_income, 252)        # "buy companies whose operating income is high vs. its past year"
```

Every trading day across a 5-year in-sample (IS) period, BRAIN:

1. evaluates the formula for every stock in the universe (e.g. the 3,000 most liquid US stocks);
2. **neutralizes** it by subtracting the average (within the market, industry or sub-industry), so that the
   money in long positions equals the money in short positions. The result profits from *relative* moves,
   whichever way the market goes;
3. scales the values to a fixed $20M book and applies decay and truncation (max weight per stock);
4. holds the positions for one day and records the profit or loss (PnL).

The result is a PnL curve and a set of statistics:

| Metric | Meaning | Needed to submit (Delay 1) |
|---|---|---|
| **Sharpe** | `sqrt(252) × mean(daily PnL) / std(daily PnL)`: how consistent the returns are | > 1.25 |
| **Fitness** | `Sharpe × sqrt(|Returns| / max(Turnover, 0.125))`: rewards returns and low trading | > 1.0 |
| **Turnover** | share of the book traded each day | 1% – 70% |
| **Weight** | no stock above 10% of the book; enough stocks get weight | pass |
| **Sub-universe** | the alpha must still work on the next-smaller, more liquid universe | `≥ 0.75·sqrt(sub/full)·Sharpe` |
| **Self-correlation** | PnL correlation with your own submitted alphas | < 0.7 (or 10% higher Sharpe) |

BRAIN rates Fitness as Average (> 1), Good (> 1.5), Excellent (> 2) or Spectacular (> 2.5).
**Challenge score:** each day's score (max 2,000) grows with the *number* and *quality* of alphas submitted.
Quality means high fitness, low self-correlation, Delay 1 and a smaller universe. One or two good, uncorrelated alphas a
day is the sweet spot.

The full platform documentation, downloaded via the API, is summarized in `docs/ALL_DOCS.md`. That folder is
kept out of git; see below.

## 2. What's in this folder

| Path | What it is |
|---|---|
| `miner.py` | **The agent.** Continuous, restart-proof alpha search (explained below). |
| `brain.py` | Small BRAIN API client: login, simulate, official pre-submission check, daily PnL, dataset and field catalogue. Also a CLI for running hand-written ideas: `python brain.py ideas/batch1.json`. |
| `notify.py` | Telegram alerts: winners the moment they're found, failed runs, a daily heartbeat. IDs and statistics only, never formulas. |
| `vault.py` | Encrypts `miner/` into `miner_state.enc` and decrypts it back (`pack` / `unpack` / `newkey`). |
| `miner_state.enc` | **The miner's memory, encrypted.** The only part of the results that is committed. |
| `.github/workflows/miner.yml` | Runs the miner on GitHub's servers 08:00-20:00 Lagos: each run mines up to ~5.7 h, saves, then starts the next one until 20:00. It restores and saves the encrypted state. See [Daily schedule](#daily-schedule) for how the morning start works. |
| `kick_miner.ps1`, `install_morning_start.ps1` | Windows helpers: a scheduled task on the owner's PC that starts the cloud miner at 08:05 and 14:05 Lagos (and at logon) if no run is going. It never mines locally. |
| `requirements.txt` | Python dependencies (`requests`, `cryptography`). |

Working files, decrypted into `miner/` and never committed in plain form:

| Path | What it is |
|---|---|
| `miner/ready.json` | **The output:** alphas that passed everything, best Fitness first. |
| `miner/tried.jsonl` | Every simulation the miner has run (one JSON per line). Used to resume and to never repeat work. |
| `miner/families.json` | Promising ideas whose tuning variants are still being simulated. |
| `miner/fields.json` | Cached catalogue of usable data fields (refreshed weekly). |
| `miner/state.json` | Today's simulation count (enforces the daily cap). |
| `miner/miner.log` | Full activity log, including formulas (the last 5,000 lines are kept). |

Local-only folders (git-ignored): `ideas/` and `results/` (the first hand-run research batches) and `docs/`.
| `start_miner.vbs` | Windows helper: starts the miner hidden in the background (local mode only). |
| `brain_fetch_docs.ps1` | Windows helper: downloads BRAIN's documentation and operator list into `docs/` (git-ignored, because it contains WorldQuant's content and personal account details). |

## 3. How the miner works

```mermaid
flowchart TD
    A[Discover every dataset + field<br/>USA · Delay 1 · TOP3000] --> B[Stage 1: screen each field<br/>with idea templates]
    B -->|abs Sharpe < 1| X[discard]
    B -->|abs Sharpe ≥ 1| C[Stage 2: tuning family<br/>windows × decay × neutralization]
    C --> D{Family finished}
    D --> E[Gate 1: every BRAIN IS check + Fitness ≥ 1]
    E --> F[Gate 2: parameter stability]
    F --> G[Gate 3: year-by-year consistency]
    G --> H[Gate 4: PnL correlation < 0.7<br/>vs submitted alphas and other winners]
    H --> I[Gate 5: BRAIN's official<br/>pre-submission check]
    I --> J[(miner/ready.json)]
    J --> K[GitHub issue → email to you]
```

**1. Discovery.** It asks the API for every dataset the account can use for USA / Delay 1 / TOP3000. Currently
that's 14 datasets: analyst estimates, two fundamentals sets, fundamental scores, risk metrics, two news sets,
two options sets, two price-volume sets, two social-media sets and the universe set. It then lists every field
with coverage of at least 30%, about **4,000 fields**. The fields are interleaved across datasets, least-crowded
first (fewest existing alphas on BRAIN), so the search spreads over all the data early and favours fields that
other users rarely touch. Those fields are less likely to be correlated with existing alphas.

**Search areas (scopes).** Every idea is screened in several region/delay/universe combinations, interleaved so
all of them progress. Since 2026-12-25 the repository variable `MINER_SCOPES` is `USA/1/TOP3000,USA/1/TOP1000`.
TOP500 is no longer screened on its own: in the first 1,500 simulations it had the lowest yield. Delay 0
(`USA/0/TOP3000`, stricter cutoffs: Sharpe > 2, Fitness > 1.3) was dropped on 2026-12-25: 2,200 simulations,
none ever passed. Smaller universes score more in the Challenge. Every alpha that passes on TOP3000 is also
re-tried on TOP1000 (`SUB_UNIVERSES`; TOP500/TOPSP500/TOP200 retries only produced copies of the parent), and
Telegram flags those versions with 📉. Each scope has its own field catalogue (`miner/fields*.json`), and
tuning variants stay in their idea's scope. The account is USA-only.

**2. Stage 1: screening.** First come the **seed ideas**: about 50 signals taken from research, including the academic
anomaly literature, WorldQuant's own *101 Formulaic Alphas* paper, BRAIN's documentation, and alphas the
BRAIN community has published along with their stats. Seeds are kept in `miner/seeds.json`, inside the
encrypted state, because a seed that passes *is* an alpha formula. Then every field `x` is plugged into the
generic templates, pass by pass. Change and timing shapes come first; `tsrank` comes last, because after about 2,600
simulations of that one shape its new finds kept failing SELF_CORRELATION against the alphas already submitted:

| Template | Pass | Expression | Idea |
|---|---|---|---|
| `revision` | 2 | `group_rank(ts_delta(x, w)/(abs(ts_delay(x, w)) + 0.0001), industry)` | Percentage revision. Analysts and fundamentals drift after revisions |
| `volnorm` | 2 | `group_rank(ts_delta(x, w)/(ts_std_dev(x, w) + 0.0001), subindustry)` | Change measured in units of its own volatility |
| `avdiff` | 1 | `group_neutralize(ts_av_diff(x, w), subindustry)` | Distance from its own recent average |
| `detrend` | 1 | `group_rank(ts_regression(x, ts_step(1), w), industry)` | Distance from its own linear trend |
| `recency` | 2 | `group_rank(-ts_arg_max(x, w), industry)` | How recently `x` peaked. Fresh highs in estimates, news or sentiment lead price |
| `volgate` | 1 | `trade_when(volume > ts_mean(volume, 20), group_rank(ts_zscore(x, w), industry), -1)` | Re-trade only when volume confirms the market is reacting; hold otherwise |
| `pricecorr` | 1 | `group_rank(-ts_corr(x, close, w), industry)` | Field moving against the stock's price (added 2026-12-02) |
| `volcorr` | 2 | `group_rank(ts_corr(x, volume, w), industry)` | Field moving with trading activity (added 2026-12-02) |
| `rankchg` | 2 | `ts_delta(group_rank(x, industry), w)` | Change in the company's standing within its industry (added 2026-12-02) |
| `riskadj` | 2 | `group_rank(group_rank(x, subindustry)/(ts_std_dev(returns, w) + 0.001), subindustry)` | Field level per unit of recent volatility (added 2026-12-02) |
| `revcond` | 1 | `group_rank(x, industry) * group_rank(-ts_sum(returns, w), industry)` | Short-term reversal, stronger where the field is high (added 2026-12-02). **Off since 2026-12-09** (`CROWDED`): it only made copies of MPgrNRPn |
| `zscore` | 3 | `ts_zscore(x, w)` | How unusual is today's `x` for this stock? |
| `level` | 3 | `group_rank(x, subindustry)` | Is `x` high compared with direct competitors? |
| `to_cap` | 3 | `group_rank(x/cap, subindustry)` | Fundamental/analyst value per dollar of market cap (a "yield") |
| `tsrank` | 4 | `group_rank(ts_rank(x, w), industry)` | Is `x` high versus its own history, compared with industry peers? |

**Combinations of near misses.** At the start of every run the miner takes signals that came close (TOP3000, Delay 1, Sharpe ≥ 1, Fitness 0.5–1.0, failing only on signal strength, not using a field from a submitted alpha). It keeps the best per idea and the top 5 per dataset, then queues up to 90 pairs from different datasets as `rank(A) + rank(B)`. Their noise partly cancels, so a pair often clears Fitness 1.0 where neither signal does alone. Promising pairs are tuned like any other idea.

**Daily pick (country Challenge).** The Nigeria Challenge ranks IS Score, Uniqueness and Days of Submission equally, so one distinct alpha per day beats a burst. Once per New York day, if you haven't submitted yet, the miner re-checks the alphas it already sent you and messages "📅 Today's submission": the one least correlated with your submitted alphas that still passes the official check. Alphas that fail are dropped. If nothing passes, it tries again every hour. After 6 PM New York time (11 PM Nigeria), if you still haven't submitted, it sends one reminder. State is kept in `miner/pick.json`.

**Steering toward what works.** Datasets whose screens open tuning families more often get up to 4 fields per round of
the interleaving (the weakest get 1), using smoothed hit rates from `tried.jsonl`, so the search leans on productive data
without abandoning the rest.

**Steering away from what you already have.** At the start of every run the miner reads your submitted alphas.
Fields from datasets behind 4 or more of them are searched after all other fields, and fields a submitted alpha
already uses come last. New finds there almost always fail SELF_CORRELATION.

**Units.** BRAIN rejects `x + 0.0001` and `ts_regression(x, ts_step(1), w)` when `x` has a unit (a price or a
share count). When that happens, `revision`, `volnorm` and `detrend` are retried once in a unit-free form
(no `+ 0.0001`; `ts_zscore(x, 252)` instead of `x` in the regression), and that form is also used for tuning.

**Preparing a field** (`field_expr`):
- *Trap fields are skipped:* corporate-action bookkeeping (`adjfactor`, `split`, `dividend`) and static relationship
  counts, whose ~1% turnover caps Fitness however good the Sharpe.
- *Option price levels* are divided by `close`.
- *Vectors* are summed (counts, buzz) or averaged (scores).
- *Sparse news vectors* get a 504-day backfill, sparse fundamentals 252 days and other sparse fields 66 days.

**Settings per data type.** What works differs by dataset, so each category has its own screening setup:

| Data | Neutralization (screen → alternative) | Screening decay |
|---|---|---|
| Fundamental | sub-industry → industry | 2 |
| Analyst, model | industry → sub-industry | 2 |
| Options | sector → market | 4 |
| News, social media | industry → sub-industry | 6 |
| Price-volume | industry → market | 10 |

A negative Sharpe is just as informative as a positive one: the idea is simply flipped (`-(expr)`).

**3. Stage 2: tuning.** Any screen with |Sharpe| ≥ 1.0 opens a **family** of up to 13 variants:
3 lookback windows × 2 decays × the category's 2 neutralizations, plus the original. The decays are chosen from the
screen's turnover, following WorldQuant's own rule of thumb:

| Screen turnover | Decays tried |
|---|---|
| > 50% | 12, 20 |
| > 30% | 6, 12 |
| > 12.5% | 2, 6 |
| ≤ 12.5% | 0, 3. Below 12.5% turnover, decay cannot raise Fitness, so it's kept low to preserve returns |

Families run before any new screening, so promising ideas are finished quickly.

**Repair.** If a family's best variant is strong (Fitness ≥ 1, stable) but fails *only* the weight-concentration
test, the miner repairs the (up to two) best such variants six ways: filling data gaps for 22 or 66 days (`ts_backfill`),
the 66-day fill with a 5% per-stock cap, spreading weight by `rank` or by sub-industry `group_rank`, and a 3% cap.
At the start of every run, finished families that failed only on concentration are re-repaired this way. Concentration usually comes from days when data is missing for most stocks, so the book
piles into the few that have values. This exact repair turned a near-miss into the account's second submitted alpha.

**4. Gates.** When every variant in a family is done, the best few are put through the filters in
section 4. The first to pass all of them goes on the ready list. If it is correlated with an existing winner,
only the one with higher Fitness is kept.

**5. Persistence.** Everything is written to `miner/` as it happens. A run can be stopped at any moment (time limit,
outage, PC off) and the next run continues where it left off; nothing is simulated twice. In the cloud,
each run commits `miner/` back to the repository.

**Operational behaviour**

- Simulates 3 ideas at a time (BRAIN's concurrency limit) and stops for the day at `MINER_MAX_SIMS_PER_DAY`
  (default 600), because BRAIN allows API use only "with low intensity".
- Retries dropped connections automatically. During an internet outage, the idea in progress is put back in
  the queue.
- Re-reads your submitted alphas every hour. Anything you submit leaves the ready list, and every new
  candidate is checked for correlation against it.

## 4. The accuracy filters, and why each exists

Passing BRAIN's tests on 5 years of history is not the same as working in the future. The real goal is
**out-of-sample (OS)** performance after submission: alphas that fade there are eventually decommissioned. The
miner therefore applies stricter checks than BRAIN does.

| Gate | Rule | Why |
|---|---|---|
| **1. BRAIN IS checks** | No failed check (Sharpe, Fitness, turnover, weight, sub-universe); Fitness ≥ 1 | The minimum BRAIN needs before a submission is accepted. |
| **2. Parameter stability** | At least 34% of the family's variants reach Sharpe ≥ 1 | Trying many variants and keeping the best is a form of overfitting. If only one lucky window/decay combination works, the "signal" is probably noise. A real effect survives small parameter changes. |
| **3. Year consistency** | At most 1 losing year in the IS period (Sharpe per calendar year), **and** a Sharpe of at least 0.5 over the last 2 years | Rejects alphas whose Sharpe comes from a single great year, or that have stopped working recently. Both tend to fail out-of-sample. |
| **4. Correlation** | Daily-PnL correlation < 0.7 with every alpha you've submitted and with every other winner | Mirrors BRAIN's self-correlation test before spending the official check. It also keeps the ready list *diverse*, which is what the Challenge rewards. |
| **5. Official check** | BRAIN's own pre-submission check (the "Check Submission" button) passes in full | The final word, including BRAIN's official self-correlation calculation. |

Every winner in `ready.json` records its Sharpe, Fitness, turnover, returns, drawdown, stability, Sharpe per year,
and maximum correlation, so you can see *why* it was accepted.

## 5. Expected results

These are honest estimates; the real numbers build up in `miner/tried.jsonl` over the first days.

- **Throughput:** each simulation takes about 1–2 minutes on BRAIN's side, with 3 running in parallel (BRAIN's
  limit for this account). That's roughly 80 simulations per hour of mining; with 12 hours a day, about
  900–1,000 a day (measured 2026-12-15 to 12-24).
- **Measured results (2026-12-15 to 12-24):** of ~950 simulations a day, ~10% reach Fitness 1, ~3% pass all of
  BRAIN's tests and ~1.8 a day are distinct alphas sent to you. Most good alphas are lost to
  LOW_SUB_UNIVERSE_SHARPE (6 in 10 of those with Fitness >= 1) and to copies of submitted alphas.
  Submitted: 75 on 12-11, 99 on 12-24.
- **Hit rate:** most raw screens fail. Typically only a few percent of fields reach |Sharpe| ≥ 1, and only a
  fraction of those survive all five gates. A realistic expectation is **somewhere between one winner every few
  days and a few per day**. It falls over time, because every alpha you submit makes it harder for new ones to
  pass the correlation gates.
- **Quality of winners:** Sharpe ≥ 1.25, Fitness ≥ 1.0, often in the "Good" band (Fitness > 1.5).
  They are stable across parameters, profitable in almost every year, and uncorrelated with your portfolio.
- **What it will *not* do:** guarantee out-of-sample performance (no one can), produce Spectacular alphas on
  demand, or submit for you. Submitting is permanent, so a human decides.
- **The search space is finite:** with the current templates, a full pass over all ~4,000 fields is roughly
  25,000 screens plus tuning, about 2–3 weeks at the original 24/7 pace (longer at 12 hours a day; the 2026-12-07 sweep gives every untested field one quick screen first). When everything has been tried, the miner idles and
  re-checks for new datasets every 6 hours. At that point the best upgrade is new templates in `TEMPLATES`.

## 6. Setup: running it in the cloud (GitHub Actions)

1. **Repository secrets** (*Settings → Secrets and variables → Actions → New repository secret*):
   - `BRAIN_EMAIL`: BRAIN login email
   - `BRAIN_PASSWORD`: BRAIN password
   - `MINER_STATE_KEY`: the encryption key (`python vault.py newkey` creates one). **Keep a copy.** Without it
     the saved progress cannot be decrypted, and the miner would start its search from scratch.
2. **Start it:** under *Actions → alpha-miner → Run workflow*. After that it starts every morning by itself
   (see [Daily schedule](#daily-schedule)) and mines until 20:00 Lagos.
3. **Get notified on Telegram (recommended):** create a bot with **@BotFather** (`/newbot`), send your bot any
   message, then add two more secrets: `TELEGRAM_BOT_TOKEN` (from BotFather) and `TELEGRAM_CHAT_ID`
   (`python notify.py chats` prints it). You then get:
   - 🟢 **New alpha ready**, the moment a winner passes every gate: Alpha ID, Sharpe, Fitness, turnover, settings.
   - 🔴 **Run failed**: an error stopped a run (with a link to it). ⏹️ **Run stopped** means it was stopped from
     outside (a manual restart or GitHub's 6-hour limit). Progress is saved and the chain restarts by itself. If BRAIN asks for an identity check, the link comes here
     privately instead of appearing in the public log.
   - ⚪ **Daily report**, once a day: simulations, promising ideas, alphas waiting, ideas being tuned.

   Winners are also posted as a GitHub issue at the end of each run, which GitHub emails to you.

### Daily schedule
Mining runs **08:00-20:00 Lagos only, never 24/7**: GitHub disabled the original 24/7 setup on 2026-11-24.
GitHub limits a job to 6 hours, so each run mines up to ~5.7 hours, saves its progress, and then **starts the next
run itself** while it is before 20:00 Lagos. A run that starts outside 08:00-20:00 does nothing.

**Morning start.** GitHub's own schedule is best-effort and fired hours late on this repository (4 PM, 10 PM,
1 AM...), so three starters exist; they can all run, because a start while a run is going only queues one
follow-on run:
1. **cron-job.org** (the owner's account, since 2026-12-15): calls GitHub's `workflow_dispatch` API at 08:00
   Lagos with a fine-grained token (Actions: read and write, this repository only). Works with the PC off and
   without Claude. Started every day since.
2. **PC task** "Quant miner morning start" (`kick_miner.ps1`, installed by `install_morning_start.ps1`):
   08:05 and 14:05 Lagos and at logon, if no run is going; log in `%LOCALAPPDATA%\quant_kick.log`.
   Needs the PC on or asleep.
3. **GitHub's schedule**: slots at :17 and :47 of every hour 07:00-19:00 Lagos, as a last resort.

To pause mining, set the repository variable `MINER_CHAIN` to `off` or disable the workflow under *Actions*.
Public repositories get unlimited free Actions minutes. GitHub pauses scheduled workflows in a repository with
no activity for 60 days; the miner's own commits count as activity.

**Identity check.** BRAIN sometimes asks for a one-off identity check when a login comes from a new location,
such as GitHub's servers. If it does, the run fails with a message containing a link. Open it, complete the check,
and re-run the workflow.

## Privacy model

| What | Where it's visible |
|---|---|
| Code (`*.py`, workflow, README) | Public |
| Formulas, simulation history, ready list, full log | Only inside `miner_state.enc` (encrypted with `MINER_STATE_KEY`) |
| Actions run logs | Public, but in the cloud the miner prints only counts, Sharpe/Fitness numbers and alpha IDs |
| Notification issues | Public: alpha IDs and statistics only. An alpha ID can be opened only from the owner's BRAIN account |
| Telegram messages | Private chat with your bot: alpha IDs, statistics, run links, identity-check links. Never formulas |
| BRAIN password | GitHub Secrets only (encrypted and masked in logs) |

## 7. Daily routine: submitting alphas

**What reaches Telegram.** Every alpha that passes BRAIN's official pre-submission check (`MINER_TELEGRAM=all`,
the default). Each message starts with how it relates to what you already have:

| Header | Meaning | What to do |
|---|---|---|
| 🆕 New idea | Correlation below 0.6 with every alpha you've submitted or been sent | Good candidate |
| 🔁 Better version of X | Same idea as X (sent earlier) but stronger | Submit only one of the two: this one |
| 🔂 Same idea as X | Same idea as X (sent earlier), not stronger | Submit only one of the two |
| ⚠️ Near-copy of your submitted X | Correlation ≥ 0.6 with an alpha you already submitted | Usually skip: adds little |

Setting `MINER_TELEGRAM=distinct` sends only 🆕 and 🔁 messages instead. Each sent alpha is labelled in BRAIN:
named after its ID, tagged `passing` and `idea-XXXXX`, and coloured green. Nothing is ever submitted
automatically. You decide.

**Scoring (since 2026-10-21, "Challenge – Nigeria").** At Gold you move to a country leaderboard. Your total is an
equal-weighted rank on three parts: **IS Score** (quality), **Uniqueness**, and **Days of Submission**. Top rankers
may get consultant invites each week. A burst of submissions on one day counts as one day and uses up ideas, so
submit **one distinct alpha per BRAIN day** (midnight to midnight New York time, 5 AM to 5 AM in Nigeria). The
miner's daily "📅 Today's submission" message picks it for you (see section 3).

**Doing it by hand:**

1. Open the newest GitHub issue. The best alpha is listed first.
2. On BRAIN, go to **Alphas → Unsubmitted**, find the Alpha ID, open it, check it and click **Submit**.
   Nothing needs re-typing, because the miner's simulations already live in your account.
3. Submit **one per day** and keep the rest for the coming days. The miner drops submitted alphas from the list on its next run, and correlation-checks
   every future candidate against them.
4. To see the full ready list with formulas, or to re-check alphas that have waited a few days, do this on your PC:
   ```powershell
   git pull
   python vault.py unpack     # needs MINER_STATE_KEY set on this PC
   python miner.py ready      # prints OK / NOW FAILS <check> for each alpha
   ```

## 8. Running it locally instead

```powershell
pip install -r requirements.txt
$env:BRAIN_EMAIL = "you@example.com"; $env:BRAIN_PASSWORD = "..."; $env:MINER_STATE_KEY = "..."
python vault.py unpack       # continue from the cloud's progress
python miner.py              # runs until stopped (Ctrl+C)
python vault.py pack         # then commit miner_state.enc to hand progress back to the cloud
```

On Windows, `start_miner.vbs` starts the miner hidden. **Never run local and cloud mining at the same time:** they would
work from different copies of the progress and overwrite each other. Disable the workflow first.

## 9. Configuration

| Setting | Where | Default | Effect |
|---|---|---|---|
| `MINER_MINUTES` | env / repository variable | `0` locally (forever), `335` in Actions | Mine this long, then save and exit (and start the next run) |
| `MINER_CHAIN` | repository variable | `on` | `off` stops the day's chain of runs |
| `MINER_DAILY_PICKS` | env / repository variable | `2` | Verified "📅 Today's submission" picks per day |
| `MINER_TELEGRAM` | env / repository variable | `all` | `all` = every passing alpha; `distinct` = only new ideas and better versions |
| `MINER_MAX_SIMS_PER_DAY` | env / repository variable | `600` locally, `5000` in Actions | Daily simulation cap (in the cloud it's effectively time-limited) |
| `MIN_FITNESS`, `MIN_STABILITY`, `MAX_BAD_YEARS`, `MIN_RECENT_SHARPE`, `MAX_CORRELATION` | top of `miner.py` | 1.0, 0.34, 1, 0.5, 0.7 | Strictness of the gates |
| `TEMPLATES`, `CATEGORY_SETTINGS`, `tune_decays`, `TRAP_FIELDS` | `miner.py` | see file | The idea space being searched |
| Seed ideas | `miner/seeds.json` (encrypted) | ~50 researched signals | Tried before the generic templates |
| `MINER_SCOPES` | env / repository variable | repository variable `USA/1/TOP3000,USA/1/TOP1000` (since 2026-12-25; Delay 0 dropped) | Search areas (region/delay/universe), interleaved |

## 10. Limits, risks and rules

- **BRAIN API rules:** WorldQuant permits programmatic access "when API communication is conducted with low
  intensity". The miner never runs more than 3 simulations at once; 12 hours a day is roughly 1,000 simulations,
  about 1.6× the original 600/day setting. If BRAIN ever complains or throttles, set `MINER_MAX_SIMS_PER_DAY` (e.g. `600`).
- **GitHub Actions rules:** GitHub expects Actions to be used for the repository's own software. Here the workflow
  runs this repository's program. If GitHub ever objects, the same code runs unchanged on any small Linux server
  (e.g. Oracle Cloud *Always Free*): `pip install -r requirements.txt`, set the three environment variables, run
  `python miner.py` under `systemd` or `tmux`.
- **Never share formulas publicly.** Alphas are your intellectual property, and posting them can break BRAIN's
  terms. That's why everything sensitive is encrypted.
- **Overfitting:** the gates reduce it but cannot remove it. In-sample results are a guide, not a promise.
- **Selection decay:** as your portfolio grows, fewer candidates pass correlation. New templates and new
  datasets (e.g. after becoming a consultant: other regions, 85,000+ fields) keep the pipeline productive.

## Track record

| Date | Alpha ID | Data | Sharpe | Fitness | Turnover | Status |
|---|---|---|---|---|---|---|
| 2026-10-14 | `KPmdPPpk` | Analyst estimates | 1.99 | 1.75 | 11.9% | ACTIVE |
| 2026-10-14 | `YPxKkrQq` | Options (implied vs realized volatility) | 1.47 | 1.27 | 12.2% | ACTIVE |
| 2026-10-14 | `O0JP5abJ` | Options (same idea, sector-ranked, 5% cap; 0.94 corr with `YPxKkrQq`) | 1.64 | 1.48 | 10.6% | ACTIVE |

### Avoiding repeats (2026-12-02)
- A promising screen is compared with your submitted alphas and the ready list before tuning; if its daily PnL
  correlation is 0.65 or more (`REPEAT_CORR`) it is logged as "repeats ..." and skipped instead of tuned.
- An alpha already judged through one family is not judged again through another.
- Winners are retried on TOP1000 only (TOP500/TOPSP500/TOP200 versions were copies of the parent).
- Each run first re-checks up to 150 earlier winners that were set aside (copies, or dropped after
  SELF_CORRELATION); those BRAIN now passes return to the ready list as "♻️ Passes again".
- New fields get their first look (pass 1) before any more combos of old near misses are tried.

### Getting past Fitness and self-correlation (2026-12-03)
- **Boost:** a tuned idea with Sharpe >= 1.25 whose Fitness stays between 0.6 and the minimum (turnover >= 15%)
  gets six smoother versions (decay-weighted, averaged, volume-gated, slower decay). Each run also boosts up
  to 30 earlier ideas that failed this way (327 on record), skipping copies of submitted alphas.
- **Other regions (superseded: the account is USA-only, see below):** `MINER_SCOPES` also listed EUR/1/TOP2500 and ASI/1/MINVOL1M. BRAIN compares an alpha with
  submitted alphas from its own region, and all submitted alphas so far are USA. Regions the account can't
  use simply fail to load and are skipped.
- **Picks:** up to 2 a day (`MINER_DAILY_PICKS`), each re-checked with BRAIN (self-correlation
  must be reported as PASS) right before it is sent. Since 2026-12-05 both are sent together rather than
  waiting for the first to be submitted; the two must differ from each other (PnL corr < 0.5) so submitting
  one doesn't push the other over the self-correlation limit. A check BRAIN couldn't finish (ERROR/PENDING)
  is retried later instead of dropping the alpha.
- **Sweep of every dataset (2026-12-07):** only 427 of 3,960 fields had ever been tested, because each new
  field cost ~15 simulations (5 templates x 3 scopes). Now every never-tested field first gets one quick
  screen (`volgate`, primary scope; `MINER_SWEEP_TEMPLATE` overrides), datasets taking turns and the
  best-covered fields first; only promising ones are tuned. About 3,500 fields, roughly a week of runs.
- **Size repair (2026-12-07):** alphas whose only failed check is LOW_SUB_UNIVERSE_SHARPE (they work in
  small caps but not in the largest 1000) get 4 large-cap-tilted versions (`rank(e) * rank(cap)`, cap
  filter, size-bucket neutralization). 31 alphas since 12-03 were blocked only by this; up to 25 earlier
  ones are retried per run, copies of submitted alphas skipped.
- **Fresh combos (2026-12-07):** every hour, the best new-field signals found by the sweep (Sharpe >= 0.9,
  Fitness >= 0.35, fields no submitted alpha uses) are combined in pairs and triples, different datasets
  preferred, up to 30 per hour, ahead of the sweep. The size repair tried the same day did not work
  (tilting to large caps destroyed the signal in all 25 cases).
- **Held-back alphas (2026-12-07):** 753 alphas passed every BRAIN performance test but were stopped by the
  bot's own stricter gates; one (YPlO3m1A) was submitted fine. Every re-check while nothing is ready, the
  best 40 (one per family) go to BRAIN's official check; those that pass become picks, those that fail are
  remembered and not asked again.
- **Patterns from submitted alphas (2026-12-08):** each submitted alpha built on one signal field becomes a
  template (the field becomes `{x}`; price/volume fields are part of the structure). The template is applied
  to 6 fields per run from data no submitted alpha (or a sibling field) uses, datasets taking turns,
  fields the sweep already saw a signal in first. Same proven shape, new signal.
- **Sibling fields (2026-12-08):** fields that are the same measure as a submitted alpha's field over
  another window, or call vs put, are skipped everywhere; they produced most of the week's copies.
- **Regions:** Nike's account is USA-only (BRAIN: "Region EUR/ASI is not available", 2026-12-04).

### Idea library (2026-12-03; off since 2026-12-09: 324 simulations, none reached Fitness 1)
Hypothesis-led ideas instead of only blind search. `library_src/ideas.json` (local, git-ignored) holds each
idea's plain-English reason ("why"), formula, matching data fields (a pattern on field names), regions and
per-region settings; `python vault.py seal` encrypts it to `ideas_library.enc`, which is committed. The miner
screens every library idea in every search area whose region it suits, before the template search, and orders
ideas by how often they have been promising so far (it learns which hypotheses work where). Winners and picks
carry the idea's reason as a 💡 line. `python miner.py status` shows the scoreboard per idea and region.
To add an idea: edit `library_src/ideas.json`, run `python vault.py seal`, commit `ideas_library.enc`.

### 2026-12-09: fewer copies (checked against the full history)
- Short-term reversal without relationship data (`CROWDED`): 951 simulations, 0 sent, 121 copies, mostly of
  MPgrNRPn. No longer searched. Relationship data (pv13) stays: 1,484 simulations, 40 sent, the best rate.
- A good alpha that repeats a submitted one is retried once with that alpha's part removed (kind `ortho`):
  `regression_neut(new, submitted formula)`, or `rank(new) - 0.5 * rank(submitted)` if BRAIN refuses
  regression_neut (unproven on this account). At each start, up to 40 earlier dropped repeats get this retry.
- The correlation limit stays 0.7: on 12-08 BRAIN accepted RR9awzMn and 3q1npV0X at 0.67 and 0.69.
- Off, as none of their simulations ever passed: the idea library (324), size repair (80).
  Concentration repair stays (7 sent from 458 all-time).
- The encrypted state is stored as raw bytes; GitHub's push protection refused a save on 12-08 (a false
  match in the base64 text). Old files still load. If a save fails anyway, the run keeps the file as a download.

### 2026-12-09 to 2026-12-25
- **Copy retries in practice:** BRAIN refused `regression_neut` on this account ("inaccessible or unknown
  operator"), so retries use `rank(new) - 0.5 * rank(submitted)`. 2026-12-13 to 12-24: 870 simulations, 3 sent.
- **64-operator limit:** formulas BRAIN would refuse for length are skipped before simulating (`too_long`:
  brackets + arithmetic signs > 64; on the full history it catches 34 of 57 refused, never one BRAIN accepted).
- **Delay 0 dropped** from `MINER_SCOPES` (2026-12-25): 2,200 simulations, none ever passed.
- **Morning start** moved to cron-job.org plus the PC task (see [Daily schedule](#daily-schedule)); the Claude
  cloud task that pushed to branch `kick` failed whenever the Claude account hit its weekly usage limit.
- Rescuing LOW_SUB_UNIVERSE_SHARPE failures by re-testing them on TOP1000 was checked against the history
  and not built: 0 of 8 such alphas passed there.

### 2026-12-25: aligned with quant-miner
The other account's bot (repo `quant-miner`, same original code, at least 2 submissions a day, same 12 hours)
differs in four settings; this bot now uses its values:
- **10% Sharpe rule** (`SHARPE_EDGE = 1.1`): an alpha correlated >= 0.7 with a submitted one still passes gate 4
  if its Sharpe is 10% above that alpha's; BRAIN's official check decides. Before, every such alpha was dropped.
- **Repeat cutoff** `REPEAT_CORR` 0.65 -> 0.75: promising screens are tuned unless they are very close copies
  (0.65 dropped 189 in three days).
- **Smaller-universe retries** of every TOP3000 winner: TOP2000, TOP1000, TOP500, TOPSP500, TOP200 (was TOP1000 only).
- **Candidates per finished family** `GATE_TOP_N` 3 -> 4.
- **Templates:** six of quant-miner's shapes added (`revz`, `sizebucket`, `pricegap`, `calm`, `shortlong`,
  `smooth`) and its order adopted (`recency`, `volgate`, `volnorm`, `revz`, `sizebucket` first; `avdiff`,
  `detrend` to pass 2 and `pricecorr` to pass 3, which gave 0 sent alphas in ~4,300 screens here).
  `sizebucket` ranks within size deciles, aimed at LOW_SUB_UNIVERSE_SHARPE.
- **Undone 2026-12-26:** `revz` and `sizebucket` removed and the old pass order restored. In their first day they
  took 664 of 998 simulations; about 60% came out CONCENTRATED_WEIGHT (this bot's sparse new fields ranked in
  small groups) and none passed. Moving `pricecorr`/`detrend` back had also cut the supply of new combo signals
  (they gave 2-4 a day, 12-21..12-25), and combos are where most sent alphas come from. 0 sent since the change.
  `pricegap`, `calm`, `shortlong` and `smooth` stay in pass 2.
- Only the method is shared, never alphas: BRAIN allows one account per person and no sharing of alpha code.

## Original design (2026-11-21)
The first version of this README (kept in git history, commit `c17377f`) described these settings, all
changed since:

| Then | Now |
|---|---|
| Workflow `.github/workflows/alpha-miner.yml`, mining **24/7** (4 runs of ~5.5 h a day, a 6-hourly schedule as safety net) | `miner.yml`, 08:00-20:00 Lagos only (GitHub disabled the 24/7 setup on 2026-11-24) |
| Search areas `USA/D1/TOP3000`, `USA/D1/TOP1000`, `USA/D0/TOP3000`, `USA/D1/TOP500` | TOP500 dropped (lowest yield), Delay 0 dropped (never passed) |
| Every TOP3000 winner retried on TOP1000, TOP500, TOPSP500 and TOP200 | TOP1000 only (the others gave copies) |
| 10 templates in 3 passes: `revision`, `volnorm`, `recency` in pass 1; `zscore`, `level`, `to_cap` in pass 2; `tsrank` in pass 3 | 15 templates in 4 passes (table in section 3) |
| Concentration repair: 3 forms (`ts_backfill(expr, 5)`, a 5% per-stock cap, both) | 6 forms, and failed families re-repaired each run |
| Throughput ~2,000-2,400 simulations a day | ~900-1,000 a day (12 hours) |
