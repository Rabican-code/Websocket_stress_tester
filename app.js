const express = require("express");
const bodyParser = require("body-parser");
const WebSocket = require("ws");
const { v4: uuidv4 } = require("uuid");
const path = require("path");
const fs = require("fs");

const app = express();
app.use(bodyParser.json());

const PUBLIC_DIR = path.join(__dirname, "public");
console.log("Static public dir:", PUBLIC_DIR);
console.log("index.html exists?", fs.existsSync(path.join(PUBLIC_DIR, "index.html")));

// serve static assets if present
if (fs.existsSync(PUBLIC_DIR)) {
    app.use(express.static(PUBLIC_DIR));
}

// explicit root route fallback so GET / never returns "Cannot GET /"
app.get("/", (req, res) => {
    const indexPath = path.join(PUBLIC_DIR, "index.html");
    if (fs.existsSync(indexPath)) {
        res.sendFile(indexPath);
    } else {
        res.status(404).send("index.html not found in public/");
    }
});


const PORT = process.env.PORT || 3000;

// In-memory tests registry
const tests = new Map();


function normalizeWsUrl(input) {
    if (typeof input !== "string") return null;
    let trimmed = input.trim();
    if (!/^wss?:\/\//i.test(trimmed)) {
        // If user passed "localhost:8080" or "example.com", assume ws
        trimmed = `ws://${trimmed}`;
    }
    return trimmed;
}

function isValidWsUrl(input) {
    try {
        const u = new URL(input);
        if (u.protocol !== "ws:" && u.protocol !== "wss:") return false;
        if (!u.hostname) return false;
        if (u.port) {
            const p = Number(u.port);
            if (!Number.isInteger(p) || p < 0 || p > 65535) return false;
        }
        return true;
    } catch (e) {
        return false;
    }
}

app.post("/start", async (req, res) => {
    try {
        let {
            url,
            connections = 100,
            rate = 100,
            duration = 30,
            ramp = 0,
            payload = "ping"
        } = req.body;

        if (!url) return res.status(400).json({ error: "Missing url" });

        // normalize & validate
        const normalized = normalizeWsUrl(String(url));
        if (!isValidWsUrl(normalized)) {
            return res.status(400).json({ error: "Invalid WebSocket URL. Use ws:// or wss:// with a valid port (0-65535)." });
        }

        console.log("Starting test for URL:", normalized);

        const testId = uuidv4();
        const config = {
            url: normalized,
            connections: Number(connections),
            rate: Number(rate),
            duration: Number(duration),
            ramp: Number(ramp),
            payload: String(payload),
            createdAt: Date.now()
        };

        const test = makeTestRunner(testId, config);
        tests.set(testId, test);
        // start asynchronously and don't await - runner manages its lifecycle
        test.start();

        res.json({ testId });
    } catch (err) {
        console.error(err);
        res.status(500).json({ error: "Failed to start test" });
    }
});

/**
 * Stop (abort) a running test
 */
app.post("/stop/:testId", (req, res) => {
    const { testId } = req.params;
    const test = tests.get(testId);
    if (!test) return res.status(404).json({ error: "test not found" });
    try {
        test.stop();
        res.json({ stopped: true, testId });
    } catch (e) {
        console.error(e);
        res.status(500).json({ error: "failed to stop test" });
    }
});

/**
 * Broadcast from server to all connections in a test
 * Body: { message: <string | object> }
 */
app.post("/broadcast/:testId", (req, res) => {
    const { testId } = req.params;
    const test = tests.get(testId);
    if (!test) return res.status(404).json({ error: "test not found" });

    const message = typeof req.body.message !== "undefined" ? req.body.message : req.body;
    try {
        test.broadcast(message ?? "");
        res.json({ ok: true, testId });
    } catch (e) {
        console.error(e);
        res.status(500).json({ error: "broadcast failed" });
    }
});


app.post("/send/:testId/:connIndex", (req, res) => {
    const { testId, connIndex } = req.params;
    const test = tests.get(testId);
    if (!test) return res.status(404).json({ error: "test not found" });

    const message = typeof req.body.message !== "undefined" ? req.body.message : req.body;
    try {
        const idx = Number(connIndex);
        const ok = test.sendTo(idx, message ?? "");
        if (!ok) return res.status(400).json({ error: "send failed (invalid index or socket not open)" });
        res.json({ ok: true, testId, connIndex: idx });
    } catch (e) {
        console.error(e);
        res.status(500).json({ error: "send failed" });
    }
});

/**
 * SSE endpoint for streaming events for a test
 */
app.get("/events/:testId", (req, res) => {
    const { testId } = req.params;
    const test = tests.get(testId);
    if (!test) {
        res.status(404).send("test not found");
        return;
    }

    // SSE headers
    res.setHeader("Cache-Control", "no-cache");
    res.setHeader("Content-Type", "text/event-stream");
    res.setHeader("Connection", "keep-alive");
    if (res.flushHeaders) res.flushHeaders();

    // Send a welcome/meta event
    res.write(`event: meta\n`);
    res.write(`data: ${JSON.stringify({ testId, config: test.config })}\n\n`);

    // Register listener
    const listener = (ev) => {
        try {
            res.write(`event: update\n`);
            res.write(`data: ${JSON.stringify(ev)}\n\n`);
        } catch (e) {
            // broken pipe / client disconnected — will be handled by 'close' below
        }
    };
    test.onUpdate(listener);

    // When client disconnects, remove listener
    req.on("close", () => {
        test.removeListener(listener);
    });
});

/**
 * Basic GET to show list of active tests (small helper)
 */
app.get("/tests", (req, res) => {
    const list = [];
    for (const [id, t] of tests.entries()) {
        list.push({ id, status: t.status, config: t.config, connections: (t._connsCount ? t._connsCount() : undefined) });
    }
    res.json(list);
});

app.listen(PORT, () => {
    console.log(`Server listening on http://localhost:${PORT}`);
});

function makeTestRunner(testId, config) {
    const listeners = new Set();
    function emit(obj) {
        for (const cb of Array.from(listeners)) {
            try { cb(obj); } catch (e) { /* ignore listener errors */ }
        }
    }

    let status = "pending";
    let conns = []; // array of { ws, ready, index }
    let connCountEstablished = 0;
    let connCountFailed = 0;
    let connCountClosed = 0;

    const stats = {
        sent: 0,
        received: 0,
        errors: 0,
        rtts: []
    };

    const pending = new Map();
    let nextId = 1;

    function nowMs() { return Date.now(); }

    async function createConnection(index) {
        return new Promise((resolve) => {
            // Defensive: guard against synchronous throw from new WebSocket()
            let ws;
            try {
                ws = new WebSocket(config.url);
            } catch (err) {
                connCountFailed++;
                stats.errors++;
                emit({ type: "conn_error", index, error: String(err), failed: connCountFailed });
                return resolve(null);
            }

            const conn = { ws, ready: false, index };
            ws.once("open", () => {
                conn.ready = true;
                connCountEstablished++;
                emit({ type: "conn_open", index, established: connCountEstablished });
                resolve(conn);
            });

            ws.once("error", (err) => {
                connCountFailed++;
                stats.errors++;
                emit({ type: "conn_error", index, error: String(err), failed: connCountFailed });
                resolve(null);
            });

            ws.on("close", () => {
                conn.ready = false;
                connCountClosed++;
                emit({ type: "conn_close", index, closed: connCountClosed });
            });

            ws.on("message", (data) => {
                const raw = typeof data === "string" ? data : data.toString();
                let parsed = null;
                try { parsed = JSON.parse(raw); } catch (e) { /* not JSON */ }

                // If the message matches a pending request id, compute RTT
                try {
                    if (parsed && parsed.id && pending.has(parsed.id)) {
                        const sentTs = pending.get(parsed.id);
                        pending.delete(parsed.id);
                        const rtt = nowMs() - sentTs;
                        stats.rtts.push(rtt);
                        stats.received++;
                    }
                } catch (e) { /* ignore */ }

                // Always emit inbound message for UI
                emit({
                    type: "message_in",
                    index,
                    raw,
                    parsed
                });
            });
        });
    }

    function sendMessageToConn(conn, message) {
        if (!conn || !conn.ready || !conn.ws || conn.ws.readyState !== WebSocket.OPEN) return false;
        const payload = (typeof message === "string") ? message : JSON.stringify(message);
        try {
            conn.ws.send(payload);
            // Optionally, track RTT if message contains an id & ts like the auto messages
            try {
                const maybeObj = JSON.parse(payload);
                if (maybeObj && maybeObj.id) {
                    pending.set(String(maybeObj.id), nowMs());
                    stats.sent++;
                } else {
                    // still count as sent
                    stats.sent++;
                }
            } catch (e) {
                stats.sent++;
            }
            emit({ type: "server_sent", index: conn.index, message: payload });
            return true;
        } catch (e) {
            stats.errors++;
            emit({ type: "server_send_error", index: conn.index, error: String(e) });
            return false;
        }
    }

    function broadcast(message) {
        const strOrObj = message;
        let okCount = 0;
        for (let i = 0; i < conns.length; i++) {
            const c = conns[i];
            if (c && c.ready && c.ws && c.ws.readyState === WebSocket.OPEN) {
                const ok = sendMessageToConn(c, strOrObj);
                if (ok) okCount++;
            }
        }
        emit({ type: "server_broadcast", count: okCount, message: (typeof message === "string" ? message : JSON.stringify(message)) });
        return okCount;
    }

    function sendTo(connIndex, message) {
        const idx = Number(connIndex);
        if (!Number.isFinite(idx) || idx < 0 || idx >= conns.length) return false;
        const c = conns[idx];
        return sendMessageToConn(c, message);
    }

    function percentile(arr, p) {
        if (!arr.length) return 0;
        const s = arr.slice().sort((a, b) => a - b);
        const idx = Math.floor((p / 100) * (s.length - 1));
        return s[idx];
    }

    // helper to expose approximate conns count
    function _connsCount() { return conns.length; }

    // dispatcher state
    let dispatcherInterval = null;
    let updateInterval = null;
    let stopTimeout = null;
    let autoCleanupTimeout = null;

    async function start() {
        status = "starting";
        emit({ status, progress: 0 });

        // ramp up connections
        const total = Math.max(0, Math.floor(config.connections));
        const rampSeconds = Math.max(0, config.ramp);
        const rampStepMs = rampSeconds > 0 ? Math.floor((rampSeconds * 1000) / Math.max(1, total)) : 0;

        for (let i = 0; i < total; i++) {
            const c = await createConnection(i);
            if (c) conns.push(c);
            if (rampStepMs) await new Promise(r => setTimeout(r, rampStepMs));
            emit({ status: "starting", progress: Math.round(((i + 1) / total) * 100), established: connCountEstablished, failed: connCountFailed });
        }

        status = "running";
        emit({ status, established: connCountEstablished, failed: connCountFailed });

        // dispatcher: send at global rate, distributed round-robin over ready connections
        // We'll run a tick every 100ms and send rate/10 messages per tick (adjusting for fractional)
        const globalRate = Math.max(0, Math.floor(config.rate));
        if (globalRate > 0 && conns.length > 0) {
            const tickMs = 100; // 10 ticks/sec
            let carry = 0; // handle fractional messages
            let connIndex = 0;

            dispatcherInterval = setInterval(() => {
                // how many messages to send this tick (approx)
                const idealPerTick = (globalRate / 1000) * tickMs; // rate * tick_duration
                const toSendFloat = idealPerTick + carry;
                const toSend = Math.floor(toSendFloat);
                carry = toSendFloat - toSend;

                for (let i = 0; i < toSend; i++) {
                    // find next available ready connection (round-robin)
                    if (conns.length === 0) break;
                    let tries = 0;
                    let sent = false;
                    while (tries < conns.length && !sent) {
                        const c = conns[connIndex % conns.length];
                        connIndex = (connIndex + 1) % conns.length;
                        tries++;
                        if (c && c.ready && c.ws.readyState === WebSocket.OPEN) {
                            // auto message with id/ts so RTT tracking works
                            const id = String(nextId++);
                            const ts = nowMs();
                            const msgObj = { id, ts, payload: config.payload };
                            try {
                                c.ws.send(JSON.stringify(msgObj));
                                pending.set(id, ts);
                                stats.sent++;
                            } catch (e) {
                                stats.errors++;
                            }
                            sent = true;
                        }
                    }
                    // if none ready, drop this tick message
                }
            }, tickMs);
        }

        // periodic updates to SSE listeners
        updateInterval = setInterval(() => {
            const mean = stats.rtts.length ? (stats.rtts.reduce((a, b) => a + b, 0) / stats.rtts.length) : 0;
            emit({
                status,
                established: connCountEstablished,
                failed: connCountFailed,
                closed: connCountClosed,
                sent: stats.sent,
                received: stats.received,
                errors: stats.errors,
                rtt_samples: stats.rtts.length,
                rtt_mean: Math.round(mean),
                rtt_p50: Math.round(percentile(stats.rtts, 50)),
                rtt_p90: Math.round(percentile(stats.rtts, 90)),
                rtt_p99: Math.round(percentile(stats.rtts, 99))
            });
        }, 1000);

        // schedule stop
        stopTimeout = setTimeout(() => {
            stop();
        }, Math.max(1000, config.duration * 1000));
    }

    function stop() {
        if (status === "stopped" || status === "stopping") return;
        status = "stopping";

        // clear dispatcher & intervals
        if (dispatcherInterval) clearInterval(dispatcherInterval);
        if (updateInterval) clearInterval(updateInterval);
        if (stopTimeout) clearTimeout(stopTimeout);

        // close connections
        for (const c of conns) {
            try { if (c && c.ws) c.ws.close(); } catch (e) { /* ignore */ }
        }

        // final report
        const mean = stats.rtts.length ? (stats.rtts.reduce((a, b) => a + b, 0) / stats.rtts.length) : 0;
        const final = {
            status: "done",
            established: connCountEstablished,
            failed: connCountFailed,
            closed: connCountClosed,
            sent: stats.sent,
            received: stats.received,
            errors: stats.errors,
            rtt_samples: stats.rtts.length,
            rtt_mean: Math.round(mean),
            rtt_p50: Math.round(percentile(stats.rtts, 50)),
            rtt_p90: Math.round(percentile(stats.rtts, 90)),
            rtt_p99: Math.round(percentile(stats.rtts, 99))
        };

        status = "stopped";
        emit(final);

        // schedule auto-cleanup of the test entry from `tests` after 5 minutes
        autoCleanupTimeout = setTimeout(() => {
            try { tests.delete(testId); } catch (e) { }
        }, 5 * 60 * 1000);
    }

    return {
        testId,
        config,
        start,
        stop,
        broadcast,
        sendTo,
        get status() { return status; },
        onUpdate(cb) { listeners.add(cb); },
        removeListener(cb) { listeners.delete(cb); },
        // internal helper (not strictly necessary but useful for /tests)
        _connsCount
    };
}
