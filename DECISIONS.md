# Decisions log

Every choice that could change a result goes here, with the reason, **before** I see the result it affects.
Git history proves when each line was written.

## Setup (2026-12-06)

| Decision | Choice | Why |
|---|---|---|
| Python | 3.12, managed by uv | macOS's built-in 3.9 is old and used by the system. uv isolates the project and `uv.lock` pins exact package versions so anyone can reproduce my runs. |
| Exchange | Binance spot, public data only | Reachable from the UK (tested 2026-12-06). Free, high activity. No account needed. |
| Recording style | Save raw messages as received, gzip, one file per hour per symbol per stream | A dumb recorder cannot corrupt data with clever bugs. All logic runs offline and can be rerun. Hourly files limit damage from a crash. |
| Streams | `depth@100ms`, `trade`, `bookTicker`, plus REST book snapshot (1000 levels) every 5 min and after every reconnect | Depth diffs + snapshots let me rebuild the book. Trades decide fills. bookTicker gives every best bid/ask change. Snapshots are ground truth for testing the rebuild. |
| Clocks | Keep Binance's event time (inside each message) and my Mac's receive time (`recv_ns`) | Exchange time orders events. Local time measures delay and spots problems. |
| Where it runs | My MacBook Air, as a launchd service with `caffeinate`, auto-restart on crash/reboot | Free and simplest. Risk: lid closed or Mac taken out = data gap. Gaps are logged, not hidden. |

## Symbols

Measured 2026-12-06 (10 samples, 1 second apart): almost every liquid Binance spot pair sits at a 1-tick spread.
So "find a coin that isn't stuck at one tick" does not really exist on Binance. What matters is spread **in basis points vs the fee**.

| Symbol | Median spread | Trades/24h | Role |
|---|---|---|---|
| BTCUSDT | 1 tick, ~0.002 bps | ~6.6M | Control: shows why queue position decides everything at a 1-tick spread |
| DOTUSDT | 1 tick, ~19 bps | ~31k | Candidate main coin: spread wide in bps, maybe beatable vs fees |
| AAVEUSDT | ~2 ticks, ~2.4 bps | ~136k | Candidate main coin: spread sometimes wider than 1 tick, so quoting inside the spread is possible |

**Rule:** the main coin is chosen after week 1 using only spread, fee and activity statistics. Never using strategy P&L.

## Holdout

**Status: LOCKED on 2026-12-06, before any analysis.**

- Recording started 2026-12-06, about 14:22 UK time (= UTC in winter). Recording runs 5 weeks.
- Training data: 2026-12-07 00:00 to 2027-01-04 00:00 UTC (4 weeks).
- Holdout week: 2027-01-04 00:00 to 2027-01-11 00:00 UTC. Not opened until every parameter is locked.
- Reason for not using a holiday week as holdout: Christmas to New Year has thin, unusual trading. A holdout from that week would test the strategy on an unrepresentative market.
- The holdout is run exactly once, after every parameter is locked.

## Data gaps log

| When (UTC) | Cause | Handling |
|---|---|---|
| 2026-12-07 ~00:50 to ~09:10 | Lid closed, Mac on battery; Mac slept with brief wake-ups | Exclude this window from all analysis. Restart the book from the first snapshot after reconnect. |

## Known limitations so far

- Disk: about 0.5 GB/day estimated from a 2-minute test (most of it BTC). Check against a real 24h day.
- A power cut mid-write can leave the last hourly file cut off. The reader must keep readable lines and skip the broken tail.
- Depth updates arrive in 100ms batches: I cannot see the order of events inside a batch.
## Git history note (2026-12-18)

First commit made 18 Dec 2026. The setup and holdout rules above were written on 6 Dec but not committed until now. Data from 6 to 18 Dec was recorded on my Mac with large gaps (lid closed, battery died). It is now labelled PILOT data: used only to build and debug code, never for reported results. Recording restarts on a cloud server, and the new holdout dates will be committed before any analysis.
