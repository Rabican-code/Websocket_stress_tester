
const WebSocket = require("ws");
const url = require("url");

const LISTEN_PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: LISTEN_PORT });

console.log(`WebSocket test server listening on ws://localhost:${LISTEN_PORT}`);

function safeParseJson(msg) {
    if (typeof msg !== "string") {
        try { msg = msg.toString(); } catch (e) { return null; }
    }
    try {
        return JSON.parse(msg);
    } catch (e) {
        return null;
    }
}

wss.on("connection", (ws, req) => {
    const qs = url.parse(req.url, true).query;

    // parse options
    const delay = Math.max(0, Number(qs.delay) || 0);       // ms
    const dropProb = Math.max(0, Math.min(1, Number(qs.drop) || 0)); // 0..1
    const broadcast = qs.broadcast && String(qs.broadcast) !== "0";

    const peer = req.socket.remoteAddress + ":" + req.socket.remotePort;
    console.log(`client connected: ${peer} (delay=${delay}ms drop=${dropProb} broadcast=${broadcast})`);

    // send welcome
    const welcome = { type: "welcome", serverTs: Date.now(), msg: "ws-echo-server ready" };
    try { ws.send(JSON.stringify(welcome)); } catch (e) { }

    ws.on("message", (data) => {
        // Simulate random drops
        if (dropProb > 0 && Math.random() < dropProb) {
            // drop (do nothing)
            // optionally log occasionally
            if (Math.random() < 0.001) console.log("dropped msg (simulated)");
            return;
        }

        // Process (with optional delay)
        setTimeout(() => {
            let parsed = safeParseJson(data);
            if (parsed && typeof parsed === "object") {
                // add server timestamp
                parsed.serverTs = Date.now();

                const out = JSON.stringify(parsed);

                // Echo back to sender
                try { ws.send(out); } catch (e) { }

                // Broadcast to all if requested
                if (broadcast) {
                    for (const client of wss.clients) {
                        if (client.readyState === WebSocket.OPEN) {
                            try { client.send(out); } catch (e) { }
                        }
                    }
                }
            } else {
                // Not JSON — echo raw data with a small wrapper
                const outObj = { echoed: String(data), serverTs: Date.now() };
                const out = JSON.stringify(outObj);
                try { ws.send(out); } catch (e) { }
                if (broadcast) {
                    for (const client of wss.clients) {
                        if (client.readyState === WebSocket.OPEN) {
                            try { client.send(out); } catch (e) { }
                        }
                    }
                }
            }
        }, delay);
    });

    ws.on("close", (code, reason) => {
        console.log(`client disconnected: ${peer} code=${code} reason=${reason}`);
    });

    ws.on("error", (err) => {
        console.log(`client error: ${peer} ${err && err.message}`);
    });
});