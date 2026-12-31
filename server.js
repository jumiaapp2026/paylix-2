const express = require('express');
const crypto = require('crypto');
const path = require('path');

const app = express();
const PORT = process.env.PORT || 3000;

const PAYLIX_BASE_URL = (
  process.env.PAYLIX_BASE_URL || 'https://partners.paylix.co.ke/api/mpesa/v1'
).replace(/\/+$/, '');
const PAYLIX_API_KEY = process.env.PAYLIX_API_KEY || '';
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || '';
const DEFAULT_CHANNEL_ID = Number(process.env.PAYLIX_CHANNEL_ID || 1);
const DEFAULT_CALLBACK_URL = process.env.CALLBACK_URL || 'https://example.com/paylix';

// 90 requests/min => ~667ms spacing between outbound STK requests
const REQUESTS_PER_MINUTE = Math.max(1, Number(process.env.REQUESTS_PER_MINUTE || 90));
const DEFAULT_RATE_LIMIT_MS = Math.ceil(60000 / REQUESTS_PER_MINUTE);
const RATE_LIMIT_MS = Math.max(
  0,
  process.env.RATE_LIMIT_MS !== undefined
    ? Number(process.env.RATE_LIMIT_MS)
    : DEFAULT_RATE_LIMIT_MS
);
const FETCH_TIMEOUT_MS = Number(process.env.FETCH_TIMEOUT_MS || 15000);

app.disable('x-powered-by');
app.use(express.json({ limit: '1mb' }));
app.use(express.static(path.join(__dirname, 'public')));

// Active SSE clients for live UI updates
const clients = new Set();

function writeSse(res, event, data) {
  try {
    res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
    return true;
  } catch {
    return false;
  }
}

function broadcast(event, data) {
  for (const res of clients) {
    if (!writeSse(res, event, data)) {
      clients.delete(res);
    }
  }
}

function log(level, message, meta = null) {
  const ts = new Date().toISOString();
  const formatted =
    meta == null ? '' : typeof meta === 'string' ? meta : JSON.stringify(meta);
  if (formatted) {
    console[level](`[${ts}] ${message}`, formatted);
  } else {
    console[level](`[${ts}] ${message}`);
  }
}

function normalizePhone(raw) {
  const digits = String(raw || '').replace(/\D/g, '');
  if (!digits) return '';
  if (digits.startsWith('254') && digits.length === 12) return '0' + digits.slice(3);
  if ((digits.startsWith('7') || digits.startsWith('1')) && digits.length === 9) {
    return '0' + digits;
  }
  return digits;
}

function requireAdmin(req, res, next) {
  if (!ADMIN_TOKEN) return next();
  const header = req.get('authorization') || '';
  const token = header.startsWith('Bearer ') ? header.slice(7) : req.get('x-admin-token') || '';
  if (token !== ADMIN_TOKEN) {
    return res.status(401).json({ error: 'Unauthorized' });
  }
  return next();
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// In-memory queue state
let queue = [];
let running = false;
let stopRequested = false;
let jobCounter = 0;

async function processQueue() {
  if (running) return;
  running = true;
  stopRequested = false;

  log('log', `QUEUE START | total=${queue.length} | rateLimit=${RATE_LIMIT_MS}ms (~${REQUESTS_PER_MINUTE}/min)`);
  broadcast('status', { running: true, remaining: queue.length, rateLimitMs: RATE_LIMIT_MS });

  try {
    while (queue.length > 0) {
      if (stopRequested) {
        queue = [];
        break;
      }

      const job = queue.shift();
      jobCounter += 1;
      const index = jobCounter;
      const requestStart = Date.now();

      const url = `${PAYLIX_BASE_URL}/stk-initiate`;
      const body = {
        channel_id: job.channel_id,
        amount: job.amount,
        phone_number: job.phone,
        external_reference: job.external_reference,
        callback_url: job.callback_url,
      };

      log('log', `OUTBOUND [${index}] -> ${job.phone} | amount=${job.amount} | ref=${job.external_reference}`);
      broadcast('progress', {
        state: 'sending',
        phone: job.phone,
        amount: job.amount,
        ref: job.external_reference,
        remaining: queue.length,
      });

      try {
        const response = await fetch(url, {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${PAYLIX_API_KEY}`,
            'Content-Type': 'application/json',
            'Idempotency-Key': job.idempotency_key,
          },
          body: JSON.stringify(body),
          signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
        });

        const rawText = await response.text();
        if (response.ok) {
          log('log', `SUCCESS [${response.status}] <- ${job.phone} | ref=${job.external_reference}`, rawText);
          broadcast('progress', {
            state: 'success',
            status: response.status,
            phone: job.phone,
            ref: job.external_reference,
            message: rawText,
            remaining: queue.length,
          });
        } else {
          log('error', `FAILED [${response.status}] <- ${job.phone} | ref=${job.external_reference}`, rawText);
          broadcast('progress', {
            state: 'error',
            status: response.status,
            phone: job.phone,
            ref: job.external_reference,
            message: rawText,
            remaining: queue.length,
          });
        }
      } catch (err) {
        const message = err?.name === 'TimeoutError' ? 'Request timed out' : err.message;
        log('error', `NETWORK ERROR <- ${job.phone} | ref=${job.external_reference} | ${message}`);
        broadcast('progress', {
          state: 'error',
          status: 0,
          phone: job.phone,
          ref: job.external_reference,
          message,
          remaining: queue.length,
        });
      }

      if (queue.length > 0 && !stopRequested && RATE_LIMIT_MS > 0) {
        const elapsed = Date.now() - requestStart;
        const waitMs = Math.max(0, RATE_LIMIT_MS - elapsed);
        if (waitMs > 0) {
          log('log', `RATE LIMIT WAIT | sleeping ${waitMs}ms before next request (${queue.length} left)`);
          await sleep(waitMs);
        }
      }
    }
  } finally {
    const stopped = stopRequested;
    running = false;
    stopRequested = false;
    log('log', `QUEUE FINISHED | stopped=${stopped} | remaining=${queue.length}`);
    broadcast('status', { running: false, remaining: queue.length, stopped });
  }
}

app.get('/health', (_req, res) => {
  res.status(200).json({
    ok: true,
    running,
    queued: queue.length,
    rateLimitMs: RATE_LIMIT_MS,
    targetRpm: REQUESTS_PER_MINUTE,
  });
});

app.get('/api/events', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  writeSse(res, 'status', { running, remaining: queue.length, rateLimitMs: RATE_LIMIT_MS });
  clients.add(res);

  const keepAlive = setInterval(() => {
    if (!writeSse(res, 'ping', { ts: Date.now() })) {
      clearInterval(keepAlive);
      clients.delete(res);
    }
  }, 25000);

  req.on('close', () => {
    clearInterval(keepAlive);
    clients.delete(res);
  });
});

app.post('/api/send-batch', requireAdmin, (req, res) => {
  if (!PAYLIX_API_KEY) {
    log('error', 'CONFIG ERROR | PAYLIX_API_KEY environment variable is missing');
    return res.status(500).json({ error: 'PAYLIX_API_KEY is not configured on the server.' });
  }

  const { numbers = '', amount, channel_id, callback_url } = req.body || {};
  const parsedAmount = Number(amount);
  const parsedChannelId =
    channel_id === undefined || channel_id === null || channel_id === ''
      ? DEFAULT_CHANNEL_ID
      : Number(channel_id);

  if (!Number.isInteger(parsedAmount) || parsedAmount < 1 || parsedAmount > 250000) {
    return res.status(400).json({ error: 'Amount must be a whole KES integer between 1 and 250000.' });
  }
  if (!Number.isInteger(parsedChannelId) || parsedChannelId < 1) {
    return res.status(400).json({ error: 'channel_id must be a positive integer.' });
  }

  let parsedCallbackUrl = DEFAULT_CALLBACK_URL;
  if (callback_url !== undefined && callback_url !== '') {
    try {
      const u = new URL(String(callback_url));
      if (!['https:', 'http:'].includes(u.protocol)) throw new Error('Invalid protocol');
      parsedCallbackUrl = u.toString();
    } catch {
      return res.status(400).json({ error: 'callback_url must be a valid HTTP(S) URL.' });
    }
  }

  const rawList = Array.isArray(numbers) ? numbers : String(numbers).split(/[\s,;]+/);
  const cleaned = rawList.map(normalizePhone).filter((n) => /^0(7|1)\d{8}$/.test(n));

  if (cleaned.length === 0) {
    return res.status(400).json({ error: 'No valid Kenyan phone numbers found (use 07..., 01..., or 254...).' });
  }

  const batchId = crypto.randomUUID().slice(0, 8);
  const newJobs = cleaned.map((phone, i) => ({
    phone,
    amount: parsedAmount,
    channel_id: parsedChannelId,
    callback_url: parsedCallbackUrl,
    external_reference: `INV-${batchId}-${i + 1}`,
    idempotency_key: `order-${batchId}-${i + 1}`,
  }));

  stopRequested = false;
  queue.push(...newJobs);
  log('log', `ENQUEUED ${newJobs.length} numbers | amount=${parsedAmount} | totalQueued=${queue.length}`);

  void processQueue();
  return res.status(202).json({
    queued: newJobs.length,
    totalQueued: queue.length,
    rateLimitMs: RATE_LIMIT_MS,
  });
});

app.post('/api/stop', requireAdmin, (_req, res) => {
  const cleared = queue.length;
  queue = [];
  stopRequested = running;
  log('log', `QUEUE STOPPED BY USER | cleared=${cleared}`);
  broadcast('status', { running: false, remaining: 0, stopped: true });
  res.json({ stopped: true, cleared });
});

app.post('/paylix-callback', (req, res) => {
  log('log', 'CALLBACK RECEIVED', req.body);
  res.status(200).json({ received: true });
});

app.listen(PORT, () => {
  log(
    'log',
    `Paylix STK Bot listening on port ${PORT} | baseUrl=${PAYLIX_BASE_URL} | rateLimit=${RATE_LIMIT_MS}ms`
  );
});
