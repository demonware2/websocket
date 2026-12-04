const Redis = require('ioredis');
const { logInfo, logError, logWarning } = require('../Helper/errorHandler');

const redisConfig = {
    host: process.env.REDIS_HOST || '127.0.0.1',
    port: Number(process.env.REDIS_PORT || 6379),
    password: process.env.REDIS_PASSWORD || undefined,
};

const EVENTS_CHANNEL = 'secure-view:events';
const PRESENCE_TTL = 60;
const PRESENCE_REFRESH_MS = 20000;
const STATE_MIN_GAP_MS = 5000;
const VIEWER_COMMANDS = ['revoke', 'extend', 'message', 'copy_approved', 'copy_rejected'];
const MAX_MESSAGE_LENGTH = 500;

const CLOSE_UNAUTHORIZED = 4401;
const CLOSE_FORBIDDEN = 4403;

const subscriber = new Redis(redisConfig);
const redis = new Redis(redisConfig);

const viewersBySid = new Map();
const ownConnections = new Map();
const monitors = new Set();

function send(ws, payload) {
    try {
        if (ws && ws.readyState === 1) {
            ws.send(JSON.stringify(payload));
        }
    } catch (_) { }
}

function broadcastToMonitors(payload) {
    monitors.forEach((ws) => send(ws, payload));
}

function addViewer(key, ws) {
    if (!viewersBySid.has(key)) {
        viewersBySid.set(key, new Set());
    }
    viewersBySid.get(key).add(ws);
}

function removeViewer(key, ws) {
    const set = viewersBySid.get(key);
    if (!set) {
        return;
    }
    set.delete(ws);
    if (set.size === 0) {
        viewersBySid.delete(key);
    }
}

function viewerPayload(event) {
    const payload = { type: event.type };
    if (typeof event.message === 'string') {
        payload.message = event.message.slice(0, MAX_MESSAGE_LENGTH);
    }
    return payload;
}

function claimOf(user) {
    const md = (user && (user.md || user.metadata)) || {};
    return md.secureView && typeof md.secureView === 'object' ? md.secureView : null;
}

subscriber.subscribe(EVENTS_CHANNEL, (err) => {
    if (err) {
        logError('[SecureView WS] Redis subscribe error', { error: err.message });
    } else {
        logInfo('[SecureView WS] subscribed to ' + EVENTS_CHANNEL);
    }
});

subscriber.on('message', (channel, message) => {
    if (channel !== EVENTS_CHANNEL) {
        return;
    }
    try {
        const event = JSON.parse(message);
        if (!event || typeof event.type !== 'string') {
            return;
        }
        if (VIEWER_COMMANDS.includes(event.type) && event.sid) {
            const targets = viewersBySid.get(String(event.sid));
            if (targets) {
                targets.forEach((ws) => send(ws, viewerPayload(event)));
            }
        }
        broadcastToMonitors({ ...event, delivered: VIEWER_COMMANDS.includes(event.type) ? viewersBySid.has(String(event.sid)) : undefined });
    } catch (e) {
        logError('[SecureView WS] event parse error', { error: e.message });
    }
});

async function writePresence(sid, tab, connectedAt) {
    try {
        const key = 'sv:presence:' + sid;
        await redis.hset(key, 'connected_at', String(connectedAt), 'last_seen', String(Math.floor(Date.now() / 1000)), 'tab', tab);
        await redis.expire(key, PRESENCE_TTL);
    } catch (e) {
        logWarning('[SecureView WS] presence write failed', { error: e.message });
    }
}

async function handleSecureViewViewer(ws, user) {
    const claim = claimOf(user);
    const sid = claim && typeof claim.sid === 'string' && /^[a-f0-9]{32}$/.test(claim.sid) ? claim.sid : null;
    if (!sid) {
        try { ws.close(CLOSE_UNAUTHORIZED, 'Missing secure view claim'); } catch (_) { }
        return;
    }

    let session;
    try {
        session = await redis.hgetall('sv:session:' + sid);
        const revoked = await redis.exists('sv:revoked:' + sid, 'sv:revoked:' + (session.origin_sid || sid));
        if (!session || !session.user_id || String(session.user_id) !== String(user.userId) || revoked > 0) {
            try { ws.close(CLOSE_FORBIDDEN, 'Session not available'); } catch (_) { }
            return;
        }
    } catch (e) {
        logWarning('[SecureView WS] session lookup failed', { error: e.message });
        try { ws.close(1011, 'Session lookup failed'); } catch (_) { }
        return;
    }
    if (ws.readyState !== 1) {
        return;
    }

    const originSid = session.origin_sid && session.origin_sid !== sid ? session.origin_sid : null;
    const connectedAt = Math.floor(Date.now() / 1000);
    let tab = 'visible';
    let lastState = 0;

    addViewer(sid, ws);
    ownConnections.set(sid, (ownConnections.get(sid) || 0) + 1);
    if (originSid) {
        addViewer(originSid, ws);
    }
    await writePresence(sid, tab, connectedAt);
    broadcastToMonitors({ type: 'presence', sid, tab, connected: true });
    send(ws, { type: 'connected' });

    const refresh = setInterval(() => writePresence(sid, tab, connectedAt), PRESENCE_REFRESH_MS);

    ws.on('message', (raw) => {
        try {
            const data = JSON.parse(raw);
            if (!data || data.type !== 'sv:state' || !['visible', 'hidden'].includes(data.tab)) {
                return;
            }
            const now = Date.now();
            if (now - lastState < STATE_MIN_GAP_MS || data.tab === tab) {
                return;
            }
            lastState = now;
            tab = data.tab;
            writePresence(sid, tab, connectedAt);
            broadcastToMonitors({ type: 'presence', sid, tab, connected: true });
        } catch (_) { }
    });

    ws.on('close', () => {
        clearInterval(refresh);
        removeViewer(sid, ws);
        if (originSid) {
            removeViewer(originSid, ws);
        }
        const left = (ownConnections.get(sid) || 1) - 1;
        if (left > 0) {
            ownConnections.set(sid, left);
        } else {
            ownConnections.delete(sid);
            redis.del('sv:presence:' + sid).catch(() => { });
            broadcastToMonitors({ type: 'disconnected', sid });
        }
    });
}

function handleSecureViewMonitor(ws, user) {
    const md = (user && (user.md || user.metadata)) || {};
    if (md.secureViewMonitor !== true) {
        try { ws.close(CLOSE_FORBIDDEN, 'Missing monitor claim'); } catch (_) { }
        return;
    }

    monitors.add(ws);
    send(ws, { type: 'connected' });
    logInfo('[SecureView WS] monitor connected', { userId: user.userId });

    ws.on('close', () => {
        monitors.delete(ws);
    });
}

module.exports = {
    handleSecureViewViewer,
    handleSecureViewMonitor,
};