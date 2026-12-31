const express = require('express');
const path = require('path');

const app = express();
const PORT = process.env.PORT || 3000;

const PAYLIX_BASE_URL = (process.env.PAYLIX_BASE_URL || 'https://partners.paylix.co.ke/api/mpesa/v1').replace(/\/+$/, '');
const PAYLIX_API_KEY = process.env.PAYLIX_API_KEY || '';
const DEFAULT_CHANNEL_ID = Number(process.env.PAYLIX_CHANNEL_ID || 1);
const DEFAULT_CALLBACK_URL = process.env.CALLBACK_URL || 'https://example.com/paylix';
const RATE_LIMIT_MS = 3000;

app.use(express.json({ limit: '1mb' }));
app.use(express.static(path.join(__dirname, 'public')));

// Active SSE clients for live UI updates
const clients = new Set();

function broadcast(event, data) {
  const payload = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const res of clients) {
    res.write(payload);
  }
}

function log(level, message, meta = null) {
  const ts = new Date().toISOString();
  if (meta) {
    console[level](`[${ts}] ${message}`, typeof meta === 'string' ? meta : JSON.stringify(meta));
  } else {
    console[level](`[${ts}] ${message}`);
  }
}

function normalizePhone(raw) {
  let digits = String(raw || '').replace(/\D/g, '');
  if (!digits) return '';
  if (digits.startsWith('254') && digits.length === 12) return '0' + digits.slice(3);
  if ((digits.startsWith('7') || digits.startsWith('1')) && digits.length === 9) return '0' + digits;
  return digits;
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// In-memory queue state
let queue = [];
let running = false;
let stopRequested = false;

async function processQueue() {
  if (running) return;
  running = true;
  stopRequested = false;
  log('log', `QUEUE START | total=${queue.length} | rateLimit=${RATE_LIMIT_MS}ms`);
  broadcast('status', { running: true, remaining: queue.length });

  let index = 0;
  while (queue.length > 0 && !stopRequested) {
    const job = queue.shift();
    index += 1;

    const url = `${PAYLIX_BASE_URL}/stk-initiate`;
    const body = {
      channel_id: job.channel_id,
      amount: job.amount,
      phone_number: job.phone,
      external_reference: job.external_reference,
      callback_url: job.callback_url,
    };

    log('log', `OUTBOUND [${index}] -> ${job.phone} | amount=${job.amount} | ref=${job.external_reference}`, body);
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
      log('error', `NETWORK ERROR <- ${job.phone} | ref=${job.external_reference} | ${err.message}`);
      broadcast('progress', {
        state: 'error',
        status: 0,
        phone: job.phone,
        ref: job.external_reference,
        message: err.message,
        remaining: queue.length,
      });
    }

    if (queue.length > 0 && !stopRequested) {
      log('log', `RATE LIMIT WAIT | sleeping ${RATE_LIMIT_MS}ms before next request (${queue.length} left)`);
      await sleep(RATE_LIMIT_MS);
    }
  }

  running = false;
  log('log', `QUEUE FINISHED | stopped=${stopRequested} | remaining=${queue.length}`);
  broadcast('status', { running: false, remaining: queue.length, stopped: stopRequested });
}

// Health check for UptimeRobot / Render
app.get('/health', (_req, res) => {
  res.status(200).json({ ok: true, running, queued: queue.length });
});

// Live SSE stream for browser UI
app.get('/api/events', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();
  res.write(`event: status\ndata: ${JSON.stringify({ running, remaining: queue.length })}\n\n`);
  clients.add(res);
  req.on('close', () => clients.delete(res));
});

// Enqueue numbers
app.post('/api/send-batch', (req, res) => {
  if (!PAYLIX_API_KEY) {
    log('error', 'CONFIG ERROR | PAYLIX_API_KEY environment variable is missing');
    return res.status(500).json({ error: 'PAYLIX_API_KEY is not configured on the server.' });
  }

  const { numbers = '', amount, channel_id, callback_url } = req.body || {};
  const parsedAmount = Number(amount);

  if (!Number.isInteger(parsedAmount) || parsedAmount < 1 || parsedAmount > 250000) {
    return res.status(400).json({ error: 'Amount must be a whole KES integer between 1 and 250000.' });
  }

  const rawList = Array.isArray(numbers) ? numbers : String(numbers).split(/[\s,;]+/);
  const cleaned = rawList.map(normalizePhone).filter((n) => /^0(7|1)\d{8}$/.test(n));

  if (cleaned.length === 0) {
    return res.status(400).json({ error: 'No valid Kenyan phone numbers found (use 07..., 01..., or 254...).' });
  }

  const batchStamp = Date.now();
  const newJobs = cleaned.map((phone, i) => ({
    phone,
    amount: parsedAmount,
    channel_id: Number(channel_id || DEFAULT_CHANNEL_ID),
    callback_url: callback_url || DEFAULT_CALLBACK_URL,
    external_reference: `INV-${batchStamp}-${i + 1}`,
    idempotency_key: `order-${batchStamp}-${i + 1}`,
  }));

  queue.push(...newJobs);
  log('log', `ENQUEUED ${newJobs.length} numbers | amount=${parsedAmount} | totalQueued=${queue.length}`);

  processQueue();
  return res.status(202).json({ queued: newJobs.length, totalQueued: queue.length });
});

// Stop active queue
app.post('/api/stop', (_req, res) => {
  stopRequested = true;
  const cleared = queue.length;
  queue = [];
  log('log', `QUEUE STOPPED BY USER | cleared=${cleared}`);
  broadcast('status', { running: false, remaining: 0, stopped: true });
  res.json({ stopped: true, cleared });
});

// Callback endpoint to log incoming Paylix webhooks in Render
app.post('/paylix-callback', (req, res) => {
  log('log', 'CALLBACK RECEIVED', req.body);
  res.status(200).json({ received: true });
});

app.listen(PORT, () => {
  log('log', `Paylix STK Bot listening on port ${PORT} | baseUrl=${PAYLIX_BASE_URL}`);
});
