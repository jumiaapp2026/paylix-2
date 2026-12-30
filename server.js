import crypto from "node:crypto";
import express from "express";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const app = express();
app.use(express.json({ limit: "1mb" }));
app.use(express.static(path.join(__dirname, "public")));

const PORT = process.env.PORT || 3000;
const STK_URL = "https://api.paylix.co.ke/v1/mpesa/stk-initiate";
const REQUEST_INTERVAL_MS = 4000; // 1 request every 4 seconds
const ROTATE_EVERY_N_REQUESTS = 5;

function loadApiKeys() {
  const numberedEntries = Object.entries(process.env)
    .map(([name, value]) => {
      const match = /^PAYLIX_API_KEY_(\d+)$/.exec(name);
      if (!match) return null;
      const trimmed = String(value ?? "").trim();
      if (!trimmed) return null;
      return { num: Number(match[1]), name, key: trimmed };
    })
    .filter(Boolean)
    .sort((a, b) => a.num - b.num);

  if (numberedEntries.length > 0) {
    return numberedEntries.map((entry) => ({ name: entry.name, key: entry.key }));
  }

  const rawList = process.env.PAYLIX_API_KEYS || process.env.PAYLIX_API_KEY || "";
  const keys = rawList
    .split(",")
    .map((k) => k.trim())
    .filter(Boolean);

  if (keys.length === 0) {
    throw new Error(
      "No API keys found. Set PAYLIX_API_KEY_1, PAYLIX_API_KEY_2, ... in Render Environment."
    );
  }

  return keys.map((key, idx) => ({ name: `PAYLIX_API_KEY_FALLBACK_${idx + 1}`, key }));
}

function maskKey(key) {
  if (!key) return "none";
  if (key.length <= 8) return "***";
  return `${key.slice(0, 4)}...${key.slice(-4)}`;
}

function normalizePhone(phone) {
  const digits = String(phone ?? "").replace(/\D/g, "");
  if (digits.startsWith("254") && digits.length === 12) return digits;
  if (digits.startsWith("0") && digits.length === 10) return `254${digits.slice(1)}`;
  if ((digits.startsWith("7") || digits.startsWith("1")) && digits.length === 9) {
    return `254${digits}`;
  }
  throw new Error(`Invalid phone number: ${phone}`);
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

let currentJob = {
  jobId: null,
  status: "idle", // idle | running | completed | failed
  total: 0,
  processed: 0,
  succeeded: 0,
  failed: 0,
  requestsSentWithCurrentKey: 0,
  keyIndex: 0,
  keyEnvName: "none",
  totalKeys: 0,
  startedAt: null,
  finishedAt: null,
  results: [],
  error: null,
};

let globalRequestCounter = 0;
let activeKeyIndex = 0;

function getKeyForNextRequest(keys) {
  if (activeKeyIndex >= keys.length) {
    activeKeyIndex = 0;
  }
  if (globalRequestCounter > 0 && globalRequestCounter % ROTATE_EVERY_N_REQUESTS === 0) {
    const prevIndex = activeKeyIndex;
    activeKeyIndex = (activeKeyIndex + 1) % keys.length;
    console.log(
      `[KEY_ROTATE] Completed ${globalRequestCounter} requests -> switching ${keys[prevIndex].name} (${maskKey(keys[prevIndex].key)}) to ${keys[activeKeyIndex].name} (${maskKey(keys[activeKeyIndex].key)})`
    );
  }
  return { entry: keys[activeKeyIndex], keyIndex: activeKeyIndex };
}

async function sendStkPush({ apiKey, amount, phone, channelId, reference, customerName, description, callbackUrl }) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 15000);

  try {
    const res = await fetch(STK_URL, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${apiKey}`,
        "Content-Type": "application/json",
        "Idempotency-Key": `${reference}-${crypto.randomUUID().slice(0, 8)}`,
      },
      body: JSON.stringify({
        amount: Number(amount),
        phone_number: phone,
        channel_id: Number(channelId),
        external_reference: reference,
        customer_name: customerName || "Customer",
        description: description || reference,
        ...(callbackUrl ? { callback_url: callbackUrl } : {}),
      }),
      signal: controller.signal,
    });

    const text = await res.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch {
      throw new Error(`Non-JSON response (HTTP ${res.status}): ${text.slice(0, 200)}`);
    }

    if (!res.ok || json?.success === false) {
      const msg = json?.message || `HTTP ${res.status}`;
      const err = new Error(msg);
      err.status = res.status;
      err.code = json?.error_code || json?.code;
      throw err;
    }

    return json?.data ?? json;
  } finally {
    clearTimeout(timeout);
  }
}

app.get("/api/status", (_req, res) => {
  res.json(currentJob);
});

app.post("/api/run", async (req, res) => {
  if (currentJob.status === "running") {
    return res.status(409).json({ error: "A batch is already running. Wait for it to finish." });
  }

  let keys;
  try {
    keys = loadApiKeys();
  } catch (err) {
    console.error(`[CONFIG_ERROR] ${err.message}`);
    return res.status(500).json({ error: err.message });
  }

  const {
    phonesRaw,
    amount,
    channelId,
    referencePrefix = "BOT",
    customerName = "Customer",
    description = "STK Push Bot",
    callbackUrl = "",
  } = req.body || {};

  const rawPhones = String(phonesRaw || "")
    .split(/[\n,;]+/)
    .map((p) => p.trim())
    .filter(Boolean);

  if (rawPhones.length === 0) {
    return res.status(400).json({ error: "Provide at least one phone number." });
  }
  if (!Number.isInteger(Number(amount)) || Number(amount) < 1) {
    return res.status(400).json({ error: "Amount must be a whole number >= 1." });
  }
  if (!Number.isInteger(Number(channelId)) || Number(channelId) < 1) {
    return res.status(400).json({ error: "Valid channel_id is required." });
  }

  const jobId = crypto.randomUUID().slice(0, 8);
  const initialIndex = activeKeyIndex % keys.length;

  currentJob = {
    jobId,
    status: "running",
    total: rawPhones.length,
    processed: 0,
    succeeded: 0,
    failed: 0,
    requestsSentWithCurrentKey: globalRequestCounter % ROTATE_EVERY_N_REQUESTS,
    keyIndex: initialIndex + 1,
    keyEnvName: keys[initialIndex].name,
    totalKeys: keys.length,
    startedAt: new Date().toISOString(),
    finishedAt: null,
    results: [],
    error: null,
  };

  console.log(
    `[JOB_START] id=${jobId} total=${rawPhones.length} amount=${amount} channel=${channelId} keys=[${keys.map((k) => k.name).join(",")}] intervalMs=${REQUEST_INTERVAL_MS}`
  );

  res.status(202).json({ jobId, status: "running", total: rawPhones.length });

  (async () => {
    for (let i = 0; i < rawPhones.length; i++) {
      const rawPhone = rawPhones[i];
      const index = i + 1;
      const reference = `${referencePrefix}-${jobId}-${index}`;

      if (i > 0) {
        console.log(`[RATE_LIMIT] Waiting ${REQUEST_INTERVAL_MS}ms before request ${index}/${rawPhones.length}...`);
        await sleep(REQUEST_INTERVAL_MS);
      }

      const { entry, keyIndex } = getKeyForNextRequest(keys);
      currentJob.keyIndex = keyIndex + 1;
      currentJob.keyEnvName = entry.name;

      let normalizedPhone;
      try {
        normalizedPhone = normalizePhone(rawPhone);
        const data = await sendStkPush({
          apiKey: entry.key,
          amount,
          phone: normalizedPhone,
          channelId,
          reference,
          customerName,
          description,
          callbackUrl,
        });

        globalRequestCounter += 1;
        currentJob.processed += 1;
        currentJob.succeeded += 1;
        currentJob.requestsSentWithCurrentKey = globalRequestCounter % ROTATE_EVERY_N_REQUESTS;

        const txId = data?.transaction_id || "n/a";
        console.log(
          `[STK_OK] job=${jobId} ${index}/${rawPhones.length} phone=${normalizedPhone} key=${entry.name}(${maskKey(entry.key)}) tx=${txId}`
        );

        currentJob.results.push({
          index,
          phone: normalizedPhone,
          status: "sent",
          keyUsed: entry.name,
          transactionId: txId,
          message: data?.message || "STK push sent",
        });
      } catch (err) {
        globalRequestCounter += 1;
        currentJob.processed += 1;
        currentJob.failed += 1;
        currentJob.requestsSentWithCurrentKey = globalRequestCounter % ROTATE_EVERY_N_REQUESTS;

        const errMsg = err?.message || String(err);
        console.error(
          `[STK_ERR] job=${jobId} ${index}/${rawPhones.length} phone=${rawPhone} key=${entry.name}(${maskKey(entry.key)}) status=${err?.status || "ERR"} msg=${errMsg}`
        );

        currentJob.results.push({
          index,
          phone: rawPhone,
          status: "failed",
          keyUsed: entry.name,
          error: errMsg,
        });
      }
    }

    currentJob.status = "completed";
    currentJob.finishedAt = new Date().toISOString();
    console.log(
      `[JOB_DONE] id=${jobId} succeeded=${currentJob.succeeded} failed=${currentJob.failed} totalRequests=${globalRequestCounter}`
    );
  })().catch((err) => {
    currentJob.status = "failed";
    currentJob.error = err?.message || String(err);
    currentJob.finishedAt = new Date().toISOString();
    console.error(`[JOB_FATAL] id=${jobId} err=${currentJob.error}`);
  });
});

app.listen(PORT, () => {
  let loadedNames = [];
  try {
    loadedNames = loadApiKeys().map((k) => k.name);
  } catch {
    loadedNames = [];
  }
  console.log(
    `[BOOT] STK Push Bot listening on port ${PORT} | loadedKeys=${loadedNames.length} (${loadedNames.join(",") || "none"})`
  );
});
