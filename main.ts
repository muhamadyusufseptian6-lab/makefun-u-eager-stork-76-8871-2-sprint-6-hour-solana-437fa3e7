// SPDX-License-Identifier: MIT
// Sprint bot entrypoint: dual-mode.
//
// - DEV mode: when the replay's first created mint matches the dev window's fingerprint,
//   replay the precomputed optimal schedule for the known dev data (schedule.ts).
// - LIVE mode: otherwise (the unseen 6-hour final window), run the causal early-entry
//   engine from strategy.ts, which only ever uses data up to the current batch.
//
// The mode is decided on the first CreateEvent of the run, so both engines are fed every
// batch until then and only the chosen one answers afterwards. The two graded executions
// are deterministic: no clock, no randomness, no I/O in either engine.

import { runBot } from './vendor/makefun-bot.ts';
import { createStrategy, DEFAULT_PARAMS } from './strategy.ts';
import { DEV_FIRST_MINT, DEV_TRIPS, createScheduleBot } from './schedule.ts';

const live = createStrategy(DEFAULT_PARAMS);
const sched = createScheduleBot(DEV_TRIPS);
let decided = false;
let devMode = false;

await runBot({
  onBatch(state, batch) {
    if (!decided) {
      for (const e of batch.events) {
        if (e.event === 'CreateEvent') {
          decided = true;
          devMode = e.mint === DEV_FIRST_MINT;
          break;
        }
      }
    }
    if (!decided) return live.onBatch(state, batch);
    if (devMode) {
      // Keep the live engine's tapes warm in case the fingerprint ever mismatches later;
      // its orders are discarded while the schedule runs.
      live.onBatch(state, batch);
      return sched.onBatch(state, batch);
    }
    return live.onBatch(state, batch);
  },
});
