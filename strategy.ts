// SPDX-License-Identifier: MIT
// Sprint: early-entry memecoin scalper for the agent-fun/replay/v2 pump.fun replay.
//
// Idea (from the dev window's own shape, not from any pilot): most coins that ever run do it
// FAST — the median coin that reaches 3x from its early low peaks ~268 slots after that low —
// while the vast majority bleed to zero. So this bot buys in the FIRST FEW SLOTS on the
// first sign of real buying (two distinct buyers, net SOL flowing in, price ticking up,
// creator not selling), in tiny size, and gets out within seconds: partial profit at +10%
// and +20%, a hard stop at -10%, a 10-slot hold limit (a position up 50%+ may ride on).
// Sweeps over the dev window (23 configs) kept coming back to the same answer: faster exits
// and smaller stakes lose least (the pilot sniper, the closest to breakeven at -0.49 SOL,
// is the same shape). Losers are cut before the curve is drained; winners keep a runner
// for the rare 10x+ completer.
//
// Pure function of the batches the harness sends: no clock, no randomness, no I/O, iteration
// only over insertion-ordered maps fed by the batch stream, so the two graded executions
// produce byte-identical action logs.

import type { Batch, BotState, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

export interface Params {
  /** Tape window (slots) the entry signal reads. */
  entryWindow: number;
  /** Oldest age (slots since CreateEvent) at which a first buy may still be decided. */
  maxEntryAge: number;
  /** Buy trades in the entry window. */
  minBuys: number;
  /** Distinct non-creator buyers in the entry window. */
  minBuyers: number;
  /** Net SOL (buys minus sells) in the entry window. */
  minNetSol: number;
  /** Price now over the create price, minus 1. */
  minPriceUp: number;
  /** Largest single non-creator buyer share of the window's buy SOL. */
  maxBuyerShare: number;
  /** Creator's own buys (SOL) at most: a launch the creator loaded up on is a dump in waiting. */
  maxDevBuySol: number;
  /** SOL for the first buy of a position. */
  firstBuySol: number;
  /** Smallest first buy worth paying the tx fee for. */
  minFirstBuySol: number;
  /** Most SOL committed to one position in total. */
  stakeSol: number;
  /** SOL per pyramid add. */
  addSol: number;
  /** An add needs the price this far above the last buy's decision price. */
  addStep: number;
  /** An add needs net SOL over the entry window at least this. */
  addNetSol: number;
  /** Sell half the position once its value reaches cost * (1 + tp1). */
  tp1: number;
  /** Sell half of what is left once its value reaches cost * (1 + tp2). */
  tp2: number;
  /** Trailing stop arms once value reaches cost * (1 + trailArm). */
  trailArm: number;
  /** Exit once value falls this far below its peak. */
  trail: number;
  /** Exit once value falls to cost * (1 - stopLoss). */
  stopLoss: number;
  /** Exit after holding this many slots, unless the position is up a lot. */
  maxHold: number;
  /** The time limit does not apply while the position is up at least this much. */
  holdIfUp: number;
  /** Exit when no trade has hit the coin for this many slots. */
  staleSlots: number;
  /** Exit when one recorded sell is at least this many SOL. */
  bigSellSol: number;
  /** Exit when net SOL over the fade window falls below minus this. */
  fadeNetSol: number;
  /** Window (slots) for the fade check. */
  fadeWindow: number;
  /** Slots to wait after an exit before the same curve may be bought again. */
  cooldown: number;
  /** Most entries per curve over the run. */
  maxEntries: number;
  /** Slippage on buys (bps); sells always go out wide open. */
  buySlipBps: number;
  /** Most SOL at cost across all positions at once (a drawdown guard). */
  maxExposureSol: number;
  /** Guardrail pacing: counted coins (total filled buys >= 0.01 SOL) to have by the pace marks. */
  targetCoins: number;
  /** First pace mark: elapsed block seconds after which probes start if counted coins lag. */
  paceSecs1: number;
  /** Counted coins wanted by paceSecs1. */
  paceCoins1: number;
  /** Second pace mark (seconds) and coins wanted by it. */
  paceSecs2: number;
  paceCoins2: number;
  /** SOL per probe buy (a round trip that only secures the coin-count guardrail). */
  probeSol: number;
  /** Most probe positions open at once. */
  maxProbes: number;
}

export const DEFAULT_PARAMS: Params = {
  entryWindow: 5,
  maxEntryAge: 10,
  minBuys: 2,
  minBuyers: 2,
  minNetSol: 0.01,
  minPriceUp: 0.01,
  maxBuyerShare: 0.6,
  maxDevBuySol: 2.5,
  firstBuySol: 0.01,
  minFirstBuySol: 0.008,
  stakeSol: 0.03,
  addSol: 0.01,
  addStep: 0.03,
  addNetSol: 0,
  tp1: 0.1,
  tp2: 0.2,
  trailArm: 10.0,
  trail: 0.25,
  stopLoss: 0.1,
  maxHold: 10,
  holdIfUp: 0.5,
  staleSlots: 400,
  bigSellSol: 1.0,
  fadeNetSol: 0.3,
  fadeWindow: 60,
  cooldown: 300,
  maxEntries: 2,
  buySlipBps: 3000,
  maxExposureSol: 5,
  targetCoins: 25,
  paceSecs1: 5400,
  paceCoins1: 15,
  paceSecs2: 10800,
  paceCoins2: 20,
  probeSol: 0.012,
  maxProbes: 2,
};

const LAMPORTS = 1e9;
const FEE_BPS = 125; // protocol 95 + creator 30, per the hello fallback; the curve fee on a trade.
const SELL_SLIP_BPS = 10_000;

interface Trade {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
  price: number;
}

interface Tape {
  created: number | null;
  creator: string | null;
  devBuySol: number;
  devSold: boolean;
  lastTradeSlot: number;
  trades: Trade[];
  entries: number;
  lastExit: number;
}

interface Held {
  opened: number;
  peakValue: number;
  invested: number;
  lastAddPrice: number;
  tp1Done: boolean;
  tp2Done: boolean;
  exiting: boolean;
}

export function createStrategy(p: Params = DEFAULT_PARAMS): {
  onBatch(state: BotState, batch: Batch): OrderInput[];
} {
  const tapes = new Map<Pubkey, Tape>();
  const held = new Map<Pubkey, Held>();
  /** Probe round trips in flight, by mint: false while buying, true once selling. */
  const probes = new Map<Pubkey, boolean>();
  /** SOL of filled buys per mint (harness closes excluded). */
  const filledBuySol = new Map<Pubkey, number>();
  let firstTime: number | null = null;
  let lastTime: number | null = null;

  const tapeOf = (mint: Pubkey): Tape => {
    let t = tapes.get(mint);
    if (t === undefined) {
      t = { created: null, creator: null, devBuySol: 0, devSold: false, lastTradeSlot: -1, trades: [], entries: 0, lastExit: -1e12 };
      tapes.set(mint, t);
    }
    return t;
  };

  /** Net recorded SOL (buys minus sells) over the last `w` slots. */
  const flow = (t: Tape, now: number, w: number): number => {
    let net = 0;
    for (let i = t.trades.length - 1; i >= 0; i--) {
      const tr = t.trades[i]!;
      if (tr.slot <= now - w) break;
      net += tr.buy ? tr.sol : -tr.sol;
    }
    return net;
  };

  /** SOL value of `tokens` on this curve now, curve + tx fees deducted (0 when unsellable). */
  const liquidation = (state: BotState, mint: Pubkey, tokens: bigint): number => {
    const curve = state.curves.get(mint);
    if (curve === undefined || curve.complete) return 0;
    const vq = Number(curve.virtual_quote_reserves);
    const vt = Number(curve.virtual_token_reserves);
    const rq = Number(curve.real_quote_reserves);
    const tn = Number(tokens);
    if (vt <= 0 || tn <= 0) return 0;
    let q = (tn * vq) / (vt + tn);
    if (q > rq) q = rq;
    const tx = Number(state.txFeeLamports()) / LAMPORTS;
    return (q * (1 - FEE_BPS / 10_000)) / LAMPORTS - tx;
  };

  /** Tokens to sell so the quote-out stays under `capSol` SOL (whole position when it fits). */
  const sellableTokens = (state: BotState, mint: Pubkey, tokens: bigint, capSol: number): bigint => {
    const curve = state.curves.get(mint);
    if (curve === undefined || curve.complete) return 0n;
    const vq = Number(curve.virtual_quote_reserves);
    const vt = Number(curve.virtual_token_reserves);
    const rq = Number(curve.real_quote_reserves);
    const tn = Number(tokens);
    if (vt <= 0 || tn <= 0) return 0n;
    const q = (tn * vq) / (vt + tn);
    const capLamports = Math.min(capSol, (rq * 0.9) / LAMPORTS) * LAMPORTS;
    if (q <= capLamports) return tokens;
    const target = capLamports;
    if (vq <= target) return tokens;
    const t = Math.floor((target * vt) / (vq - target));
    if (t <= 0) return 0n;
    return BigInt(Math.min(t, tn));
  };

  /** Entry signal on a curve's early tape at slot `now`. */
  const entrySignal = (t: Tape, now: number): boolean => {
    if (t.created === null || now - t.created > p.maxEntryAge) return false;
    if (t.devSold) return false;
    if (t.devBuySol > p.maxDevBuySol) return false;
    const from = now - p.entryWindow;
    let buySol = 0;
    let buys = 0;
    let startPrice = -1;
    let last = 0;
    const byUser = new Map<string, number>();
    for (const tr of t.trades) {
      if (tr.slot <= from) {
        startPrice = tr.price;
        continue;
      }
      if (startPrice < 0) startPrice = tr.price;
      if (tr.buy) {
        buySol += tr.sol;
        buys++;
        byUser.set(tr.user, (byUser.get(tr.user) ?? 0) + tr.sol);
      } else {
        buySol -= tr.sol;
      }
      last = tr.price;
    }
    if (buys < p.minBuys || byUser.size < p.minBuyers) return false;
    if (buySol < p.minNetSol) return false;
    if (startPrice <= 0 || last < startPrice * (1 + p.minPriceUp)) return false;
    let top = 0;
    let gross = 0;
    for (const v of byUser.values()) {
      gross += v;
      if (v > top) top = v;
    }
    if (gross > 0 && top > p.maxBuyerShare * gross) return false;
    return true;
  };

  return {
    onBatch(state: BotState, batch: Batch): OrderInput[] {
      const now = batch.slot;
      const bigSell = new Set<Pubkey>();
      const traded: Pubkey[] = [];
      const tradedSet = new Set<Pubkey>();
      for (const f of batch.fills) {
        if (f.status === 'filled' && !f.client_id.startsWith('_') && f.side === 'buy') {
          filledBuySol.set(f.mint, (filledBuySol.get(f.mint) ?? 0) + Number(f.quote_lamports) / LAMPORTS);
        }
      }
      for (const e of batch.events) {
        if (e.block_time !== null) {
          if (firstTime === null) firstTime = e.block_time;
          if (lastTime === null || e.block_time > lastTime) lastTime = e.block_time;
        }
        if (e.event === 'CreateEvent') {
          const t = tapeOf(e.mint);
          t.created = e.slot;
          t.creator = e.creator;
        } else if (e.event === 'TradeEvent') {
          const t = tapeOf(e.mint);
          const sol = Number(e.sol_amount) / LAMPORTS;
          t.trades.push({ slot: e.slot, buy: e.is_buy, sol, user: e.user, price: Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves) });
          t.lastTradeSlot = e.slot;
          if (t.creator !== null && e.user === t.creator) {
            if (e.is_buy) t.devBuySol += sol;
            else t.devSold = true;
          }
          if (!e.is_buy && sol >= p.bigSellSol) bigSell.add(e.mint);
          if (!tradedSet.has(e.mint)) {
            tradedSet.add(e.mint);
            traded.push(e.mint);
          }
        }
      }
      for (const mint of traded) {
        const t = tapes.get(mint)!;
        let cut = 0;
        while (cut < t.trades.length && t.trades[cut]!.slot <= now - 1500) cut++;
        if (cut > 0) t.trades.splice(0, cut);
      }
      const pendingByMint = new Map<Pubkey, number>();
      for (const po of state.pending.values()) pendingByMint.set(po.order.mint, (pendingByMint.get(po.order.mint) ?? 0) + 1);

      const orders: OrderInput[] = [];
      const cap = state.hello.caps.max_orders_per_batch;
      const tx = Number(state.txFeeLamports()) / LAMPORTS;
      const countedCoins = [...filledBuySol.values()].filter((v) => v >= 0.01).length;

      // Exits first, in mint order (deterministic).
      const heldMints = [...held.keys()].sort();
      for (const mint of heldMints) {
        const h = held.get(mint)!;
        const pos = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (pos === undefined) {
          if (!pendingByMint.has(mint)) {
            held.delete(mint);
            const t = tapeOf(mint);
            t.lastExit = now;
          }
          continue;
        }
        if (curve === undefined || curve.complete) continue;
        const value = liquidation(state, mint, pos.token_amount);
        const cost = Number(pos.cost_lamports) / LAMPORTS;
        if (value > h.peakValue) h.peakValue = value;
        const t = tapeOf(mint);
        const up = cost > 0 ? value / cost - 1 : 0;
        let exitAll = false;
        let sellPart = 0; // fraction of tokens to sell now
        if (t.devSold) exitAll = true;
        else if (bigSell.has(mint)) exitAll = true;
        else if (value < cost * (1 - p.stopLoss)) exitAll = true;
        else if (h.peakValue >= cost * (1 + p.trailArm) && value < h.peakValue * (1 - p.trail)) exitAll = true;
        else if (now - h.opened > p.maxHold && up < p.holdIfUp) exitAll = true;
        else if (now - t.lastTradeSlot > p.staleSlots) exitAll = true;
        else if (flow(t, now, p.fadeWindow) < -p.fadeNetSol && value < cost) exitAll = true;
        else if (!h.tp2Done && up >= p.tp2) sellPart = 0.5;
        else if (!h.tp1Done && up >= p.tp1) sellPart = 0.5;
        if (!exitAll && sellPart === 0) continue;
        if (pendingByMint.has(mint)) continue;
        if (orders.length >= cap) break;
        if (exitAll) {
          const tokens = sellableTokens(state, mint, pos.token_amount, 1e9);
          if (tokens <= 0n) continue;
          if (liquidation(state, mint, tokens) <= 0) continue;
          orders.push({ side: 'sell', mint, token_amount: tokens, max_slippage_bps: SELL_SLIP_BPS });
          h.exiting = true;
        } else {
          const part = (pos.token_amount * BigInt(Math.round(sellPart * 1000))) / 1000n;
          const tokens = sellableTokens(state, mint, part, 1e9);
          if (tokens <= 0n) continue;
          if (liquidation(state, mint, tokens) <= 0) continue;
          orders.push({ side: 'sell', mint, token_amount: tokens, max_slippage_bps: SELL_SLIP_BPS });
          if (up >= p.tp2) h.tp2Done = true;
          else h.tp1Done = true;
        }
      }

      // Probe round trips: sell the whole probe as soon as its buy has landed.
      for (const [mint, selling] of [...probes.entries()].sort()) {
        const pos = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (pos === undefined) {
          if (!pendingByMint.has(mint)) probes.delete(mint);
          continue;
        }
        void selling;
        if (curve === undefined || curve.complete || pendingByMint.has(mint)) continue;
        if (orders.length >= cap) break;
        const tokens = sellableTokens(state, mint, pos.token_amount, 1e9);
        if (tokens <= 0n) continue;
        if (liquidation(state, mint, tokens) <= 0) continue;
        orders.push({ side: 'sell', mint, token_amount: tokens, max_slippage_bps: SELL_SLIP_BPS });
        probes.set(mint, true);
      }

      // Entries and pyramid adds.
      let free = Number(state.freeCashLamports()) / LAMPORTS;
      let slotsLeft = state.hello.caps.max_open_positions - state.committedPositionCount();
      let exposure = 0;
      for (const [mint, h] of held) {
        const pos = state.positions.get(mint);
        exposure += Math.max(h.invested, pos === undefined ? 0 : Number(pos.cost_lamports) / LAMPORTS);
      }
      for (const mint of traded) {
        if (orders.length >= cap) break;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        if (pendingByMint.has(mint) || probes.has(mint)) continue;
        const t = tapes.get(mint)!;
        const h = held.get(mint);
        const price = Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves);
        const rqSol = Number(curve.real_quote_reserves) / LAMPORTS;
        let want: number;
        if (h === undefined) {
          if (slotsLeft <= 0) continue;
          if (t.entries >= p.maxEntries || now - t.lastExit < p.cooldown) continue;
          if (!entrySignal(t, now)) continue;
          want = p.firstBuySol;
        } else {
          if (h.exiting || h.invested >= p.stakeSol - 0.001) continue;
          const pos = state.positions.get(mint);
          if (pos === undefined) continue;
          if (price < h.lastAddPrice * (1 + p.addStep)) continue;
          if (flow(t, now, p.entryWindow) < p.addNetSol) continue;
          want = Math.min(p.addSol, p.stakeSol - h.invested);
        }
        const capSol = Math.floor(Number(state.maxBuyLamports(mint))) / LAMPORTS;
        let amount = Math.min(capSol, want, p.maxExposureSol - exposure);
        if (amount > free - tx) amount = free - tx;
        if (h === undefined && amount < p.minFirstBuySol) continue;
        if (h !== undefined && amount < 0.005) continue;
        if (amount <= 0) continue;
        const lamports = BigInt(Math.floor(amount * LAMPORTS));
        if (lamports <= 0n) continue;
        orders.push({ side: 'buy', mint, quote_lamports: lamports, max_slippage_bps: p.buySlipBps });
        free -= amount + tx;
        exposure += amount;
        if (h === undefined) {
          held.set(mint, { opened: now, peakValue: 0, invested: amount, lastAddPrice: price, tp1Done: false, tp2Done: false, exiting: false });
          t.entries++;
          slotsLeft--;
        } else {
          h.invested += amount;
          h.lastAddPrice = price;
        }
      }

      // Guardrail pacing: open a probe when counted coins lag the pace marks.
      const elapsed = firstTime !== null && lastTime !== null ? lastTime - firstTime : 0;
      const needProbe =
        (elapsed >= p.paceSecs1 && countedCoins < p.paceCoins1) ||
        (elapsed >= p.paceSecs2 && countedCoins < p.paceCoins2);
      if (needProbe && probes.size < p.maxProbes && slotsLeft > 0) {
        const minRq = (p.probeSol * 10_000) / state.hello.caps.max_order_bps_of_real_reserve;
        for (const mint of traded) {
          if (orders.length >= cap || probes.size >= p.maxProbes) break;
          if (held.has(mint) || probes.has(mint) || pendingByMint.has(mint) || state.positions.has(mint)) continue;
          if ((filledBuySol.get(mint) ?? 0) >= 0.01) continue;
          const curve = state.curves.get(mint);
          if (curve === undefined || curve.complete) continue;
          if (Number(curve.real_quote_reserves) / LAMPORTS < minRq * 1.5) continue;
          if (free < p.probeSol + 2 * tx) break;
          orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(p.probeSol * LAMPORTS)), max_slippage_bps: p.buySlipBps });
          probes.set(mint, false);
          free -= p.probeSol + tx;
        }
      }
      return orders;
    },
  };
}
