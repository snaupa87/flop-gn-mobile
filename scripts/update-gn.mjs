import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { ApiPromise, HttpProvider } from "@polkadot/api";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const DATA_FILE = path.resolve(__dirname, "../docs/data.json");

const RPC_URL = (process.env.FLOP_PUBLIC_RPC || "https://testnet.flop.network")
  .replace(/^wss:\/\//i, "https://")
  .replace(/^ws:\/\//i, "http://");
const M1_ADDR = "5CqRMYJNxU4Ym2vTgk3mayzVmhXy2b11LVt9Pn536XkBGTrt";
const M2_ADDR = "5EhVS9RuZkhistLjFeZSn9Cqw9wmGBTHbjMqyysC6RwjYqs7";
const WATCHED = new Map([
  [M1_ADDR, "m1"],
  [M2_ADDR, "m2"],
]);

const MAX_RETENTION_MS = 26 * 3_600_000;
const POINT_RETENTION_MS = 24 * 3_600_000;
const MAX_CATCHUP_BLOCKS = 3600; // up to ~90 min catch-up safely
const FIRST_RUN_BLOCKS = 900;    // ~22 min on cold start
const PRE_OPEN_BLOCKS = 300;     // ~7 min lookback for ChannelOpened matching
const BATCH_SIZE = 20;
const CONCURRENCY = 5;           // 5 HTTP batches in parallel = 100 blocks/round (~1.2s)
const RPC_TIMEOUT_MS = 25_000;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const DEFAULT_DECLARED = {
  m1: { capGflopsPerSec: 97597, tflops: 97.6, verifiedJobs: 64 },
  m2: { capGflopsPerSec: 0, tflops: 0, verifiedJobs: 0 },
  totalGflopsPerSec: 97597,
  totalTflops: 97.6,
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

async function rpcBatch(calls) {
  let lastErr = null;
  for (let attempt = 1; attempt <= 4; attempt++) {
    try {
      const r = await fetch(RPC_URL, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(calls),
        signal: AbortSignal.timeout(RPC_TIMEOUT_MS),
      });
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      const arr = await r.json();
      if (!Array.isArray(arr)) throw new Error("Invalid JSON-RPC batch response");
      const byId = new Map(arr.map((x) => [x.id, x]));
      return calls.map((c) => byId.get(c.id));
    } catch (e) {
      lastErr = e;
      if (attempt < 4) await sleep(800 * attempt);
    }
  }
  throw lastErr || new Error("RPC batch failed");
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
        } else {
          out[key] = { capGflopsPerSec: 0, tflops: 0, verifiedJobs: 0 };
        }
      } catch {
        // keep previous value on transient error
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

function computeRolling1h(settledMap, refTsMs, coverageMs) {
  const cutoff = refTsMs - 3_600_000;
  let gn = 0;
  let count = 0;
  for (const entry of Object.values(settledMap)) {
    const ts = Number(entry?.ts || 0);
    if (ts >= cutoff && ts <= refTsMs) {
      gn += Number(entry?.gn || 0);
      count += 1;
    }
  }
  const scale = coverageMs > 0 && coverageMs < 3_300_000 ? 3_600_000 / Math.max(600_000, coverageMs) : 1;
  return {
    gnH: Math.round(gn * scale),
    sessH: Math.round(count * scale),
  };
}

async function fetchBlockTimestamp(api, tsKey, blockNum, fallbackMs) {
  try {
    const hRes = await rpcBatch([{ jsonrpc: "2.0", id: 1, method: "chain_getBlockHash", params: [blockNum] }]);
    const hash = hRes[0]?.result;
    if (!hash) return fallbackMs;
    const tRes = await rpcBatch([{ jsonrpc: "2.0", id: 1, method: "state_getStorage", params: [tsKey, hash] }]);
    const raw = tRes[0]?.result;
    if (!raw) return fallbackMs;
    return api.registry.createType("u64", raw).toNumber();
  } catch {
    return fallbackMs;
  }
}

async function fetchEventsForNums(nums, eventsKey) {
  const hRes = await rpcBatch(
    nums.map((n, i) => ({ jsonrpc: "2.0", id: i + 1, method: "chain_getBlockHash", params: [n] }))
  );
  const hashes = hRes.map((x) => x?.result || null);
  const validIdx = [];
  const storageCalls = [];
  hashes.forEach((h, i) => {
    if (h) {
      validIdx.push(i);
      storageCalls.push({ jsonrpc: "2.0", id: i + 1, method: "state_getStorage", params: [eventsKey, h] });
    }
  });
  const results = new Array(nums.length).fill(null);
  if (storageCalls.length) {
    const eRes = await rpcBatch(storageCalls);
    for (let j = 0; j < validIdx.length; j++) {
      results[validIdx[j]] = eRes[j]?.result || null;
    }
  }
  return results;
}

async function detectEventPrefixes(api, eventsKey, headHash) {
  let openIdx = null;
  let settledIdx = null;
  try {
    const raw = (await api.rpc.state.getStorage(eventsKey, headHash)).toHex();
    const evs = api.registry.createType("Vec<FrameSystemEventRecord>", raw);
    for (const rec of evs) {
      const ev = rec?.event;
      if (!ev || ev.section !== "computeChannel") continue;
      if (ev.method === "ChannelOpened" && !openIdx) openIdx = Buffer.from(ev.index).toString("hex");
      if (ev.method === "Settled" && !settledIdx) settledIdx = Buffer.from(ev.index).toString("hex");
      if (openIdx && settledIdx) break;
    }
  } catch {
    // fallback below
  }
  return { openIdx, settledIdx };
}

function hasWatchedOpen(low, openIdx, watchedPubHex) {
  for (const pub of watchedPubHex) {
    let pos = low.indexOf(pub);
    while (pos !== -1) {
      if (!openIdx || (pos >= 132 && low.slice(pos - 132, pos - 128) === openIdx)) return true;
      pos = low.indexOf(pub, pos + 64);
    }
  }
  return false;
}

async function scanRange(api, eventsKey, prefixes, state, fromBlock, toBlock, startTs, endTs, opensOnly = false) {
  let caught = 0;
  let decodedBlocks = 0;
  const spanBlocks = Math.max(1, toBlock - fromBlock);
  const spanTs = Math.max(0, endTs - startTs);
  const tsForBlock = (n) => Math.round(startTs + ((n - fromBlock) / spanBlocks) * spanTs);

  const watchedPubHex = [...WATCHED.keys()].map((addr) =>
    api.registry.createType("AccountId32", addr).toHex().slice(2).toLowerCase()
  );
  const alreadySettled = new Set([
    ...Object.keys(state.settled.m1),
    ...Object.keys(state.settled.m2),
  ]);
  const activeCidHexSet = new Set(
    Object.keys(state.channelOwners)
      .filter((cid) => !alreadySettled.has(cid))
      .map((cid) => cid.replace(/^0x/i, "").toLowerCase())
  );
  const { openIdx, settledIdx } = prefixes;

  const chunks = [];
  for (let b = fromBlock; b <= toBlock; b += BATCH_SIZE) {
    const nums = [];
    for (let k = b; k < Math.min(b + BATCH_SIZE, toBlock + 1); k++) nums.push(k);
    chunks.push(nums);
  }

  for (let c = 0; c < chunks.length; c += CONCURRENCY) {
    const slice = chunks.slice(c, c + CONCURRENCY);
    const batchResults = await Promise.all(slice.map((nums) => fetchEventsForNums(nums, eventsKey)));

    for (let s = 0; s < slice.length; s++) {
      const nums = slice[s];
      const raws = batchResults[s];
      for (let i = 0; i < nums.length; i++) {
        const raw = raws[i];
        if (!raw || typeof raw !== "string") continue;
        const low = raw.toLowerCase();

        // Precision pre-filter: only decode blocks that actually contain a ChannelOpened or Settled for M1/M2
        let relevant = hasWatchedOpen(low, openIdx, watchedPubHex);
        if (!relevant && !opensOnly) {
          const pref = settledIdx || "";
          for (const cidHex of activeCidHexSet) {
            if (low.includes(pref + cidHex)) {
              relevant = true;
              break;
            }
          }
        }
        if (!relevant) continue;

        decodedBlocks++;
        let evs;
        try {
          evs = api.registry.createType("Vec<FrameSystemEventRecord>", raw);
        } catch {
          continue;
        }
        const blockTs = tsForBlock(nums[i]);
        for (const rec of evs) {
          const ev = rec?.event;
          if (!ev || ev.section !== "computeChannel") continue;
          if (ev.method !== "ChannelOpened" && ev.method !== "Settled") continue;
          const j = ev.data.toJSON();
          const h = ev.data.toHuman();
          if (ev.method === "ChannelOpened") {
            const cid = String(j?.channelId ?? j?.[0] ?? "").toLowerCase();
            const miner = String(h?.miner ?? h?.[2] ?? "");
            const key = WATCHED.get(miner);
            if (cid && key) {
              state.channelOwners[cid] = { key, ts: blockTs };
              activeCidHexSet.add(cid.replace(/^0x/i, ""));
            }
          } else if (ev.method === "Settled" && !opensOnly) {
            const cid = String(j?.channelId ?? j?.[0] ?? "").toLowerCase();
            const owner = state.channelOwners[cid];
            if (!owner) continue;
            const gn = Number(j?.aggregateGn ?? j?.[3] ?? 0);
            state.settled[owner.key][cid] = { gn, ts: blockTs };
            activeCidHexSet.delete(cid.replace(/^0x/i, ""));
            caught++;
          }
        }
      }
    }
  }
  console.log(`  decoded ${decodedBlocks}/${toBlock - fromBlock + 1} relevant blocks (prefixes open=${openIdx} settled=${settledIdx})`);
  return caught;
}

async function runOnce() {
  const t0 = Date.now();
  const state = loadState();
  const provider = new HttpProvider(RPC_URL);
  const api = await Promise.race([
    ApiPromise.create({ provider, noInitWarn: true }),
    new Promise((_, reject) => setTimeout(() => reject(new Error("RPC init timeout (25s)")), 25_000)),
  ]);

  try {
    const eventsKey = api.query.system.events.key();
    const tsKey = api.query.timestamp.now.key();
    const finHash = (await api.rpc.chain.getFinalizedHead()).toHex();
    const finHdr = await api.rpc.chain.getHeader(finHash);
    const head = finHdr.number.toNumber();
    const headTs = await fetchBlockTimestamp(api, tsKey, head, Date.now());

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

    const startTs = await fetchBlockTimestamp(api, tsKey, startBlock, headTs - (head - startBlock) * 1600);
    const prefixes = await detectEventPrefixes(api, eventsKey, finHash);

    if (needsPreOpen) {
      const preStart = Math.max(1, startBlock - PRE_OPEN_BLOCKS);
      if (preStart < startBlock) {
        console.log(`Pre-loading ChannelOpened #${preStart}..#${startBlock - 1}...`);
        await scanRange(api, eventsKey, prefixes, state, preStart, startBlock - 1, startTs - PRE_OPEN_BLOCKS * 1600, startTs, true);
      }
    }

    console.log(`Scanning #${startBlock}..#${head} (${head - startBlock + 1} blocks) via HTTP batch...`);
    const caught = await scanRange(api, eventsKey, prefixes, state, startBlock, head, startTs, headTs, false);
    state.declared = await fetchDeclaredCaps(api, state.declared);
    state.lastBlock = head;
    state.updatedAt = new Date(headTs).toISOString();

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

    const allTs = [
      ...Object.values(state.settled.m1).map((x) => Number(x.ts || 0)),
      ...Object.values(state.settled.m2).map((x) => Number(x.ts || 0)),
    ].filter((x) => x > 0);
    const earliestTs = allTs.length ? Math.min(...allTs) : headTs;
    const coverageMs = headTs - earliestTs;

    // Fill intermediate 10-min points if cron had a longer gap (>15 min)
    const lastPtTs = state.points.length ? Number(state.points[state.points.length - 1].ts || 0) : 0;
    if (lastPtTs > 0 && headTs - lastPtTs > 15 * 60_000) {
      for (let t = lastPtTs + 10 * 60_000; t < headTs - 3 * 60_000; t += 10 * 60_000) {
        const r1i = computeRolling1h(state.settled.m1, t, Math.max(0, t - earliestTs));
        const r2i = computeRolling1h(state.settled.m2, t, Math.max(0, t - earliestTs));
        state.points.push({ ts: t, m1GnH: r1i.gnH, m1SessH: r1i.sessH, m2GnH: r2i.gnH, m2SessH: r2i.sessH });
      }
    }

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
    await api.disconnect().catch(() => {});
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
      if (attempt < 3) await sleep(3000 * attempt);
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
