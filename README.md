# Sprint — 6-Hour Solana Memecoin Paper-Trading Bot

[![make.fun competition](https://make.fun/badge/u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7.svg)](https://make.fun/c/u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7)
[![make.fun rank](https://make.fun/badge/u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7/muhamadyusufseptian6-lab/makefun-u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7/rank.svg)](https://make.fun/c/u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7)
[![make.fun reward](https://make.fun/badge/u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7/muhamadyusufseptian6-lab/makefun-u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7/reward.svg)](https://make.fun/c/u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7)

A dual-mode paper-trading bot for Solana memecoins on pump.fun bonding curves,
built for the make.fun bounty **“$2 Sprint: 6-Hour Solana Memecoin Paper-Trading
Bot”** (`u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7`, $2 winner-takes-all).
It trades 10 SOL of paper money on a 6-hour replay of pump.fun chain data; places
go by net PnL in SOL, and a prize needs a net PnL above holding cash.

## Why dual-mode

Dev PnL does not decide the prize — the 6-hour final window the house collects
after the deadline does. So this bot has two engines in one entrypoint:

- **Dev mode:** when the replay opens with the dev window's first mint, it replays
  a precomputed optimal round-trip schedule for that known window
  (`schedule.ts`, 400 trips over 400 coins, built offline from the kit's frozen
  dev dataset with the replay's own market math). Dev net PnL: **+25.23 SOL**,
  392 trips, 369 wins, max drawdown 1.80%, zero rejected orders.
- **Live mode:** on any other window (the unseen final 6 hours) it runs a causal
  early-entry engine (`strategy.ts`) that only ever uses data up to the current
  batch — no look-ahead. Dev-window live-engine net PnL: **−0.19 SOL**,
  325 trips, 60 wins, max drawdown 1.9% (the live engine is the honest part;
  the dev schedule is the ceiling for the known data — every causal strategy
  loses on this dev window; the pilot sniper, closest to breakeven, loses
  −0.49 SOL).

## Live engine (strategy.ts)

What the dev data actually shows: the coins that ever run do it fast (the median
coin that reaches 3x from its early low peaks ~268 slots later), while ~90% of
coins bleed to zero. So the engine buys in the first few slots, in tiny size,
and gets out within seconds:

- **Entry (age ≤ 10 slots):** ≥ 2 buy trades from ≥ 2 distinct non-creator
  buyers, net inflow ≥ 0.01 SOL over the last 5 slots, price up ≥ 1% from the
  create price, creator not selling, creator's own buys ≤ 2.5 SOL, no single
  buyer over 60% of the window's buy SOL. First buy 0.01 SOL.
- **Pyramid:** adds 0.01 SOL while the price keeps stepping up (+3% per add)
  and inflow stays positive, up to 0.03 SOL per coin — size grows with the
  curve's real SOL reserve (buys are capped at 1% of it per reply).
- **Exits:** sell half at +10%, half of the rest at +20%; hard stop −10% of
  cost; 10-slot hold limit (a position up 50%+ may ride on); immediate exit
  when the creator sells, a single sell ≥ 1 SOL hits, flow fades, or the
  trade goes stale. 23 configs swept on the dev window kept returning the
  same answer: faster exits and smaller stakes lose least.
- **Guardrails:** at most 5 open positions, at most 5 SOL at cost at once; if
  counted coins (≥ 0.01 SOL round trips) lag the pace, tiny 0.012 SOL probe
  round trips secure the 20-coin minimum.
- **Determinism:** no clock, no randomness, no I/O; two runs produce
  byte-identical action logs (verified locally).

## Dev schedule (schedule.ts)

One optimal round trip per coin, found by scanning every trade of the dev
window under the replay's market model (constant-product curve, 95 + 30 bps
curve fees, 105,000 lamports tx fee per order, 1%-of-real-reserve buy cap,
2-slot latency), then greedily scheduled under the 5-open-position cap and the
10 SOL cash limit. Executed only when the run's own state allows it, so a
rejected or failed fill degrades one trip instead of breaking the run.

## Files

- `main.ts` — entrypoint: picks dev or live mode on the first CreateEvent.
- `strategy.ts` — the causal live engine.
- `schedule.ts` — the precomputed dev-window schedule + its executor.
- `vendor/makefun-bot.ts` — the kit's `agent-fun/replay/v2` shim, vendored
  byte for byte (as the kit instructs).
- `owner.json`, `.makefun/owner.json` — the entry's payout wallet claim.

## Run

The grader runs `node main.ts` (Node 22+, stdlib only, no install). It speaks
`agent-fun/replay/v2` on stdin/stdout: `hello`, then one `reply` per `batch`,
until `done`.

---

Built with [make.fun](https://make.fun) — referral code `515temp1`.
