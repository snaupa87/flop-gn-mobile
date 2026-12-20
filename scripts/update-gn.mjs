import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { ApiPromise, WsProvider } from "@polkadot/api";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const DATA_FILE = path.resolve(__dirname, "../docs/data.json");

const RPC_URL = process.env.FLOP_PUBLIC_RPC || "wss://testnet.flop.network";
const M1_ADDR = "5CqRMYJNxU4Ym2vTgk3mayzVmhXy2b11LVt9Pn536XkBGTrt";
const M2_ADDR = "5EhVS9RuZkhistLjFeZSn9Cqw9wmGBTHbjMqyysC6RwjYqs7";
const WATCHED = new Map([
  [M1_ADDR, "m1"],
  [M2_ADDR, "m2"],
]);

const MAX_RETENTION_MS = 26 * 3_600_000;
const POINT_RETENTION_MS = 24 * 3_600_000;
const MAX_CATCHUP_BLOCKS = 1800; // ~45 min max per run to keep Actions fast
const FIRST_RUN_BLOCKS = 900;    // ~22 min on cold start
const PRE_OPEN_BLOCKS = 300;     // ~7 min lookback for ChannelOpened matching
const BATCH_SIZE = 8;
const BATCH_PAUSE_MS = 80;
const RPC_TIMEOUT_MS = 20_000;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const DEFAULT_DECLARED = {
  m1: { capGflopsPerSec: 97597, tflops: 97.60, verifiedJobs: 64 },
  m2: { capGflopsPerSec: 33414, tflops: 33.41, verifiedJobs: 64 },
  totalGflopsPerSec: 131011,
  totalTflops: 131.01,
};

function loadState() {
  try {
    if (fs.existsSync(DATA_FILE)) {
      const raw = JSON.parse(fs.readFileSync(DATA_FILE, "utf8"));
      return {
        lastBlock: Number.isInteger(raw?.lastBlock) ? raw.lastBlock : 0,
        updatedAt: raw?.updatedAt || null,
        declared: raw?.declared && typeof raw.declared === "object" ? raw.declared : { ...DEFAULT_DECLARED },
        channelOwners: raw?.channelOwners && typeof raw.channelOwners === "object" ? raw.channelOwners : {},
        settled: {
          m1: raw?.settled?.m1 && typeof raw.settled.m1 === "object" ? raw.settled.m1 : {},
          m2: raw?.settled?.m2 && typeof raw.settled.m2 === "object" ? raw.settled.m2 : {},
        },
        points: Array.isArray(raw?.points) ? raw.points : [],
      };
    }
  } catch {
    // start fresh on corrupt file
  }
  return {
    lastBlock: 0,
    updatedAt: null,
    declared: { ...DEFAULT_DECLARED },
    channelOwners: {},
    settled: { m1: {}, m2: {} },
    points: [],
  };
}

async function fetchDeclaredCaps(api, prevDeclared) {
  const prev = prevDeclared || DEFAULT_DECLARED;
  const out = {
    m1: { ...(prev.m1 || DEFAULT_DECLARED.m1) },
    m2: { ...(prev.m2 || DEFAULT_DECLARED.m2) },
  };
  if (api?.query?.hwCalibration?.benchmarkBurstCaps) {
    for (const [addr, key] of WATCHED.entries()) {
      try {
        const c = (await api.query.hwCalibration.benchmarkBurstCaps(addr)).toJSON();
        const cap = Number(c?.capGflopsPerSec || 0);
        if (cap > 0) {
          out[key] = {
            capGflopsPerSec: Math.round(cap),
            tflops: Number((cap / 1000).toFixed(2)),
            verifiedJobs: Number(c?.verifiedJobs || 0),
          };
        }
      } catch {
        // keep previous value on transient RPC error
      }
    }
  }
  const totalGflopsPerSec = (out.m1.capGflopsPerSec || 0) + (out.m2.capGflopsPerSec || 0);
  return {
    ...out,
    totalGflopsPerSec,
    totalTflops: Number((totalGflopsPerSec / 1000).toFixed(2)),
  };
}

function computeRolling1h(settledMap, nowMs, coverageMs) {
  const cutoff = nowMs - 3_600_000;
  let gn = 0;
  let count = 0;
  for (const entry of Object.values(settledMap)) {
    const ts = Number(entry?.ts || 0);
    if (ts >= cutoff && ts <= nowMs) {
      gn += Number(entry?.gn || 0);
      count += 1;
    }
  }
  // If we only have partial recent coverage on a fresh start, scale smoothly to /h
  const scale = coverageMs > 0 && coverageMs < 3_300_000 ? 3_600_000 / Math.max(600_000, coverageMs) : 1;
  return {
    gnH: Math.round(gn * scale),
    sessH: Math.round(count * scale),
  };
}

async function fetchBatch(api, nums, opensOnly) {
  const hashes = await Promise.all(nums.map((n) => api.rpc.chain.getBlockHash(n)));
  return Promise.all(
    hashes.map(async (h) => {
      try {
        const apiAt = await api.at(h);
        if (opensOnly) {
          const evs = await apiAt.query.system.events().catch(() => []);
          return { ts: Date.now(), evs };
        }
        const [ts, evs] = await Promise.all([
          apiAt.query.timestamp.now().catch(() => null),
          apiAt.query.system.events().catch(() => []),
        ]);
        return { ts: ts ? ts.toNumber() : Date.now(), evs };
      } catch (e) {
        const msg = String(e?.message || e);
        if (/discarded|UnknownBlock|4003/i.test(msg)) {
          return { ts: Date.now(), evs: [] };
        }
        throw e;
      }
    })
  );
}

async function scanRange(api, state, fromBlock, toBlock, opensOnly = false) {
  let caught = 0;
  for (let b = fromBlock; b <= toBlock; b += BATCH_SIZE) {
    const nums = [];
    for (let k = b; k < Math.min(b + BATCH_SIZE, toBlock + 1); k++) nums.push(k);

    let payloads = null;
    let lastErr = null;
    for (let attempt = 1; attempt <= 3; attempt++) {
      try {
        payloads = await fetchBatch(api, nums, opensOnly);
        break;
      } catch (e) {
        lastErr = e;
        if (attempt < 3) await sleep(1200 * attempt);
      }
    }
    if (!payloads) throw lastErr || new Error(`Batch #${nums[0]}..#${nums[nums.length - 1]} failed`);

    for (let i = 0; i < nums.length; i++) {
      const blockTs = payloads[i].ts;
      for (const rec of payloads[i].evs) {
        const ev = rec?.event;
        if (!ev || ev.section !== "computeChannel") continue;
        const j = ev.data.toJSON();
        const h = ev.data.toHuman();
        if (ev.method === "ChannelOpened") {
          const cid = String(j?.channelId ?? j?.[0] ?? "").toLowerCase();
          const miner = String(h?.miner ?? h?.[2] ?? "");
          const key = WATCHED.get(miner);
          if (cid && key) {
            state.channelOwners[cid] = { key, ts: blockTs };
          }
        } else if (ev.method === "Settled" && !opensOnly) {
          const cid = String(j?.channelId ?? j?.[0] ?? "").toLowerCase();
          const owner = state.channelOwners[cid];
          if (!owner) continue;
          const gn = Number(j?.aggregateGn ?? j?.[3] ?? 0);
          state.settled[owner.key][cid] = { gn, ts: blockTs };
          caught++;
        }
      }
    }
    if (b + BATCH_SIZE <= toBlock) await sleep(BATCH_PAUSE_MS);
  }
  return caught;
}

async function runOnce() {
  const t0 = Date.now();
  const state = loadState();
  const provider = new WsProvider(RPC_URL, 2500, {}, RPC_TIMEOUT_MS);
  let api = null;
  try {
    api = await Promise.race([
      ApiPromise.create({ provider, noInitWarn: true }),
      new Promise((_, reject) => setTimeout(() => reject(new Error("RPC connect timeout (25s)")), 25_000)),
    ]);
    const finHash = await api.rpc.chain.getFinalizedHead();
    const finHdr = await api.rpc.chain.getHeader(finHash);
    const head = finHdr.number.toNumber();
    const headTs = (await (await api.at(finHash)).query.timestamp.now()).toNumber();

    let startBlock;
    let needsPreOpen = false;
    if (state.lastBlock > 0 && head > state.lastBlock && head - state.lastBlock <= MAX_CATCHUP_BLOCKS) {
      startBlock = state.lastBlock + 1;
    } else if (state.lastBlock > 0 && head <= state.lastBlock) {
      console.log(`Already up to date at block #${head}`);
      return;
    } else {
      startBlock = Math.max(1, head - FIRST_RUN_BLOCKS);
      needsPreOpen = true;
    }

    if (needsPreOpen) {
      const preStart = Math.max(1, startBlock - PRE_OPEN_BLOCKS);
      if (preStart < startBlock) {
        console.log(`Pre-loading ChannelOpened #${preStart}..#${startBlock - 1}...`);
        await scanRange(api, state, preStart, startBlock - 1, true);
      }
    }

    console.log(`Scanning #${startBlock}..#${head} (${head - startBlock + 1} blocks)...`);
    const caught = await scanRange(api, state, startBlock, head, false);
    state.declared = await fetchDeclaredCaps(api, state.declared);
    state.lastBlock = head;
    state.updatedAt = new Date(headTs).toISOString();

    // Prune old settled records (> 26h) and channelOwners (> 4h)
    const cutSettled = headTs - MAX_RETENTION_MS;
    const cutOwners = headTs - 4 * 3_600_000;
    for (const k of ["m1", "m2"]) {
      for (const [cid, entry] of Object.entries(state.settled[k])) {
        if (Number(entry?.ts || 0) < cutSettled) delete state.settled[k][cid];
      }
    }
    for (const [cid, meta] of Object.entries(state.channelOwners)) {
      if (Number(meta?.ts || 0) < cutOwners) delete state.channelOwners[cid];
    }

    // Coverage check (if we already have history > 55m old, coverage is full 1h)
    const allTs = [
      ...Object.values(state.settled.m1).map((x) => Number(x.ts || 0)),
      ...Object.values(state.settled.m2).map((x) => Number(x.ts || 0)),
    ].filter((x) => x > 0);
    const earliestTs = allTs.length ? Math.min(...allTs) : headTs;
    const coverageMs = headTs - earliestTs;

    const r1 = computeRolling1h(state.settled.m1, headTs, coverageMs);
    const r2 = computeRolling1h(state.settled.m2, headTs, coverageMs);

    state.points.push({
      ts: headTs,
      m1GnH: r1.gnH,
      m1SessH: r1.sessH,
      m2GnH: r2.gnH,
      m2SessH: r2.sessH,
    });
    const cutPts = headTs - POINT_RETENTION_MS;
    state.points = state.points
      .filter((p) => p && Number(p.ts) >= cutPts)
      .sort((a, b) => a.ts - b.ts);

    fs.mkdirSync(path.dirname(DATA_FILE), { recursive: true });
    fs.writeFileSync(DATA_FILE, JSON.stringify(state), "utf8");
    const dur = ((Date.now() - t0) / 1000).toFixed(1);
    console.log(
      `OK #${head} | caught=${caught} | M1=${(r1.gnH / 1e6).toFixed(2)}M/h (${r1.sessH}) | M2=${(r2.gnH / 1e6).toFixed(2)}M/h (${r2.sessH}) | pts=${state.points.length} | ${dur}s`
    );
  } finally {
    if (api) await api.disconnect().catch(() => {});
    else await provider.disconnect().catch(() => {});
  }
}

async function main() {
  let lastErr = null;
  for (let attempt = 1; attempt <= 3; attempt++) {
    try {
      await runOnce();
      return;
    } catch (e) {
      lastErr = e;
      console.warn(`Attempt ${attempt}/3 failed: ${e?.message || e}`);
      if (attempt < 3) await sleep(4000 * attempt);
    }
  }
  throw lastErr;
}

main()
  .then(() => process.exit(0))
  .catch((e) => {
    console.error("UPDATE_FAILED:", e?.message || e);
    process.exit(1);
  });
