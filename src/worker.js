// DPI Get Together — real student-to-student matching.
// One global Durable Object ("Lobby") holds the waiting queue and pairs
// two students. WebSocket Hibernation API is used so idle connections
// cost almost nothing on the Workers Free plan.
//
// Privacy by design:
// - No name, photo, phone or email is ever asked for or stored.
// - Normal chat messages are relayed only; they are not stored.
// - Only a reported chat keeps a short snapshot (last 20 messages)
//   for review, and it expires automatically.
// - Bans/blocks are keyed to a one-way hash, never a raw IP address.

import { checkMessage, WARNINGS } from "./filter.js";

export const DEPARTMENTS = [
  "computer", "electrical", "electronics", "civil", "mechanical",
  "architecture", "automobile", "power", "chemical", "food",
  "environmental", "refrigeration",
];

const MAX_MESSAGE_LENGTH = 500;
const RATE_LIMIT_COUNT = 20;          // messages…
const RATE_LIMIT_WINDOW_MS = 10_000;  // …per 10 seconds
const REPORT_SNAPSHOT_MESSAGES = 20;
const REPORT_RETENTION_MS = 30 * 24 * 60 * 60 * 1000; // 30 days
const BLOCK_RETENTION_MS = 30 * 24 * 60 * 60 * 1000;  // 30 days
const REPORTS_BEFORE_BAN = 3;
const BAN_MS = 24 * 60 * 60 * 1000;   // 24 hours
const ABUSE_STRIKES_BEFORE_BAN = 3;
// Replies + reactions. The server assigns every message an id and keeps a
// short in-memory tail per chat, so a quote is always looked up by id from
// a real, already-filtered message — a client can never inject its own
// quoted text past the safety filter.
const RECENT_MESSAGES_KEPT = 100;     // per chat, in memory only
const QUOTE_MAX_LENGTH = 120;
export const ALLOWED_REACTIONS = ["❤️", "😂", "👍", "😮", "😢"];
const REACTION_RATE_COUNT = 30;       // reactions…
const REACTION_RATE_WINDOW_MS = 10_000; // …per 10 seconds
// Private analytics: anonymous counts only (no identity, IP or message
// content), bucketed by Dhaka-time hour, kept 90 days, owner-only view.
const STATS_RETENTION_MS = 90 * 24 * 60 * 60 * 1000;
const STATS_FLUSH_MS = 15_000;       // batch storage writes
const DHAKA_OFFSET_MS = 6 * 60 * 60 * 1000; // Asia/Dhaka = UTC+6, no DST

// Dhaka wall-clock parts for a timestamp: {date:"2026-12-19", hour:21,
// hourKey:"2026-12-19T21"}.
export function dhakaParts(ts = Date.now()) {
  const d = new Date(ts + DHAKA_OFFSET_MS);
  const pad = (n) => String(n).padStart(2, "0");
  const date = `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}`;
  const hour = d.getUTCHours();
  return { date, hour, hourKey: `${date}T${pad(hour)}` };
}
function dhakaDateMinus(days, ts = Date.now()) {
  return dhakaParts(ts - days * 24 * 60 * 60 * 1000).date;
}
const emptyHour = () => ({ joins: 0, matches: 0, messages: 0, reports: 0, peak: 0 });

function send(ws, obj) {
  try { ws.send(JSON.stringify(obj)); } catch { /* socket already gone */ }
}

async function sha256Hex(text) {
  const data = new TextEncoder().encode(text);
  const digest = await crypto.subtle.digest("SHA-256", data);
  return [...new Uint8Array(digest)].map((b) => b.toString(16).padStart(2, "0")).join("");
}

export class Lobby {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    // In-memory only. After hibernation these rebuild from socket attachments.
    this.rate = new Map();       // sessionId -> [timestamps]
    this.reactRate = new Map();  // sessionId -> [timestamps]
    // chatId -> [{id, from, fromId, text, ts, quote, reactions}]
    // reactions: { sessionId: emoji } (internal only, never sent as-is)
    this.recent = new Map();
    this.strikes = new Map();    // sessionId -> abuse strike count
    // Analytics pending counters, flushed to storage in batches.
    this.statsPending = new Map(); // hourKey -> counters
    this.deptPending = new Map();  // date -> {department: joins}
    this.statsTimer = null;
    this.statsFlushing = null;
  }

  // ---- private analytics (anonymous counts only) -----------------------
  // Never throws: counting must not break chat.
  bump(field, department = null) {
    try {
      const { date, hourKey } = dhakaParts();
      const h = this.statsPending.get(hourKey) || emptyHour();
      if (field) h[field] = (h[field] || 0) + 1;
      h.peak = Math.max(h.peak || 0, this.counts().online);
      this.statsPending.set(hourKey, h);
      if (department && DEPARTMENTS.includes(department)) {
        const d = this.deptPending.get(date) || {};
        d[department] = (d[department] || 0) + 1;
        this.deptPending.set(date, d);
      }
      this.scheduleStatsFlush();
    } catch { /* analytics is best-effort */ }
  }

  scheduleStatsFlush() {
    if (this.statsTimer) return;
    try {
      this.statsTimer = setTimeout(() => {
        this.statsTimer = null;
        const p = this.flushStats().catch(() => {});
        try { this.ctx.waitUntil?.(p); } catch { /* ignore */ }
      }, STATS_FLUSH_MS);
      this.statsTimer.unref?.();
    } catch { /* ignore */ }
  }

  async flushStats() {
    if (this.statsFlushing) return this.statsFlushing;
    const hours = this.statsPending, depts = this.deptPending;
    if (!hours.size && !depts.size) return;
    this.statsPending = new Map();
    this.deptPending = new Map();
    this.statsFlushing = (async () => {
      try {
        for (const [hourKey, add] of hours) {
          const key = `stats:hour:${hourKey}`;
          const prev = (await this.ctx.storage.get(key)) || emptyHour();
          const merged = emptyHour();
          for (const f of ["joins", "matches", "messages", "reports"]) {
            merged[f] = (prev[f] || 0) + (add[f] || 0);
          }
          merged.peak = Math.max(prev.peak || 0, add.peak || 0);
          merged.expiresAt = Date.now() + STATS_RETENTION_MS;
          await this.ctx.storage.put(key, merged);
        }
        for (const [date, add] of depts) {
          const key = `stats:dept:${date}`;
          const prev = (await this.ctx.storage.get(key)) || {};
          const merged = { departments: { ...(prev.departments || {}) } };
          for (const [dept, n] of Object.entries(add)) {
            merged.departments[dept] = (merged.departments[dept] || 0) + n;
          }
          merged.expiresAt = Date.now() + STATS_RETENTION_MS;
          await this.ctx.storage.put(key, merged);
        }
        // Daily cleanup alarm; alarm() reschedules to the next expiry.
        try { await this.ctx.storage.setAlarm(Date.now() + 24 * 60 * 60 * 1000); } catch { /* ignore */ }
      } catch {
        // Put counters back so a later flush can retry; chat unaffected.
        for (const [k, v] of hours) {
          const cur = this.statsPending.get(k) || emptyHour();
          for (const f of ["joins", "matches", "messages", "reports"]) cur[f] += v[f] || 0;
          cur.peak = Math.max(cur.peak, v.peak || 0);
          this.statsPending.set(k, cur);
        }
        for (const [k, v] of depts) {
          const cur = this.deptPending.get(k) || {};
          for (const [dept, n] of Object.entries(v)) cur[dept] = (cur[dept] || 0) + n;
          this.deptPending.set(k, cur);
        }
      } finally {
        this.statsFlushing = null;
      }
    })();
    return this.statsFlushing;
  }

  async adminStats() {
    await this.flushStats().catch(() => {});
    const today = dhakaParts().date;
    const hourRows = await this.ctx.storage.list({ prefix: "stats:hour:" });
    const deptRows = await this.ctx.storage.list({ prefix: "stats:dept:" });
    const byHour = new Map(), byDate = new Map();
    for (const [key, v] of hourRows) {
      const hourKey = key.slice("stats:hour:".length);
      byHour.set(hourKey, v);
      const date = hourKey.slice(0, 10);
      const tot = byDate.get(date) || emptyHour();
      for (const f of ["joins", "matches", "messages", "reports"]) tot[f] += v[f] || 0;
      tot.peak = Math.max(tot.peak, v.peak || 0);
      byDate.set(date, tot);
    }
    const pad = (n) => String(n).padStart(2, "0");
    const todayHourly = Array.from({ length: 24 }, (_, hour) => ({
      hour,
      ...(byHour.get(`${today}T${pad(hour)}`) || emptyHour()),
      expiresAt: undefined,
    })).map(({ expiresAt, ...rest }) => rest);
    const last7Days = Array.from({ length: 7 }, (_, i) => {
      const date = dhakaDateMinus(6 - i);
      const { expiresAt, ...tot } = byDate.get(date) || emptyHour();
      return { date, ...tot };
    });
    const deptFor = (dates) => {
      const out = {};
      for (const date of dates) {
        const row = deptRows.get(`stats:dept:${date}`);
        for (const [dept, n] of Object.entries(row?.departments || {})) {
          out[dept] = (out[dept] || 0) + n;
        }
      }
      return out;
    };
    const weekDates = last7Days.map((d) => d.date);
    return {
      timezone: "Asia/Dhaka",
      generatedAt: Date.now(),
      current: this.counts(),
      today,
      todayHourly,
      last7Days,
      departmentsToday: deptFor([today]),
      departments7d: deptFor(weekDates),
    };
  }

  // ---- session helpers -------------------------------------------------
  sessions() {
    const map = new Map();
    for (const ws of this.ctx.getWebSockets()) {
      const s = ws.deserializeAttachment();
      if (s && s.id) map.set(s.id, { ws, s });
    }
    return map;
  }

  save(ws, s) { ws.serializeAttachment(s); }

  counts() {
    let online = 0, waiting = 0;
    for (const { s } of this.sessions().values()) {
      if (s.state === "waiting" || s.state === "chatting") online++;
      if (s.state === "waiting") waiting++;
    }
    return { online, waiting };
  }

  broadcastCounts() {
    const c = this.counts();
    for (const { ws, s } of this.sessions().values()) {
      if (s.state === "waiting" || s.state === "chatting") {
        send(ws, { type: "counts", ...c });
      }
    }
  }

  // ---- connection ------------------------------------------------------
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/api/stats") {
      return Response.json(this.counts(), {
        headers: {
          "cache-control": "no-store",
          // The public page is on dpi-get-together.pages.dev; counts are
          // public numbers, safe to read cross-origin.
          "access-control-allow-origin": "*",
        },
      });
    }
    // Report review for the owner only. Disabled unless the ADMIN_KEY
    // secret is set (npx wrangler secret put ADMIN_KEY).
    if (url.pathname === "/api/admin/reports") {
      if (!this.env.ADMIN_KEY || request.headers.get("x-admin-key") !== this.env.ADMIN_KEY) {
        return new Response("Not found", { status: 404 });
      }
      const all = await this.ctx.storage.list({ prefix: "report:" });
      const reports = [...all.values()].sort((a, b) => b.createdAt - a.createdAt);
      return Response.json({ reports }, { headers: { "cache-control": "no-store" } });
    }
    // Private analytics for the owner only. Same ADMIN_KEY gate as
    // reports; disabled (404) unless the secret is set. CORS is open
    // because the key itself is the protection and hisab.html is served
    // from pages.dev while this API lives on workers.dev.
    if (url.pathname === "/api/admin/stats") {
      const cors = {
        "access-control-allow-origin": "*",
        "access-control-allow-headers": "x-admin-key",
        "access-control-allow-methods": "GET, OPTIONS",
      };
      if (request.method === "OPTIONS") return new Response(null, { status: 204, headers: cors });
      const key = request.headers.get("x-admin-key") || url.searchParams.get("key");
      if (!this.env.ADMIN_KEY || key !== this.env.ADMIN_KEY) {
        return new Response("Not found", { status: 404, headers: cors });
      }
      return Response.json(await this.adminStats(), {
        headers: { "cache-control": "no-store", ...cors },
      });
    }
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Expected WebSocket", { status: 426 });
    }
    // One-way hash of the visitor IP: used only for bans/blocks.
    // The raw IP is never stored anywhere.
    const ip = request.headers.get("CF-Connecting-IP") || "unknown";
    const hash = await sha256Hex(ip + "|dpi-get-together-v1");

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    this.handleConnect(server, hash);
    return new Response(null, { status: 101, webSocket: client });
  }

  handleConnect(ws, hash) {
    const session = {
      id: crypto.randomUUID(),
      hash,
      department: null,
      semester: null,
      state: "idle", // idle | waiting | chatting
      partnerId: null,
      chatId: null,
      lastPartnerId: null,
      joinedAt: 0,
    };
    this.ctx.acceptWebSocket(ws, [session.id]);
    this.save(ws, session);
    send(ws, { type: "welcome", ...this.counts() });
  }

  // ---- matching --------------------------------------------------------
  async isBlockedPair(a, b) {
    const key1 = `block:${a.hash}:${b.hash}`;
    const key2 = `block:${b.hash}:${a.hash}`;
    const [v1, v2] = await Promise.all([
      this.ctx.storage.get(key1),
      this.ctx.storage.get(key2),
    ]);
    const now = Date.now();
    return (v1 && v1 > now) || (v2 && v2 > now);
  }

  async tryMatch(me) {
    const all = this.sessions();
    const waiting = [...all.values()]
      .filter(({ s }) => s.state === "waiting" && s.id !== me.s.id)
      .sort((x, y) => x.s.joinedAt - y.s.joinedAt);

    for (const candidate of waiting) {
      // Avoid immediately re-pairing the same two students after Next.
      if (candidate.s.id === me.s.lastPartnerId) continue;
      if (candidate.s.lastPartnerId === me.s.id) continue;
      if (await this.isBlockedPair(me.s, candidate.s)) continue;
      this.pairUp(me, candidate);
      return true;
    }
    return false;
  }

  pairUp(a, b) {
    const chatId = crypto.randomUUID();
    for (const [self, other] of [[a, b], [b, a]]) {
      self.s.state = "chatting";
      self.s.partnerId = other.s.id;
      self.s.chatId = chatId;
      this.save(self.ws, self.s);
      send(self.ws, {
        type: "matched",
        partner: { department: other.s.department, semester: other.s.semester },
        ...this.counts(),
      });
    }
    this.recent.set(chatId, []);
    this.bump("matches");
    this.broadcastCounts();
  }

  endChat(entry, { notifyPartner = true } = {}) {
    const all = this.sessions();
    const partner = entry.s.partnerId ? all.get(entry.s.partnerId) : null;
    if (entry.s.chatId) this.recent.delete(entry.s.chatId);
    entry.s.lastPartnerId = entry.s.partnerId;
    entry.s.partnerId = null;
    entry.s.chatId = null;
    entry.s.state = "idle";
    this.save(entry.ws, entry.s);
    if (partner) {
      partner.s.lastPartnerId = entry.s.id;
      partner.s.partnerId = null;
      partner.s.chatId = null;
      partner.s.state = "idle";
      this.save(partner.ws, partner.s);
      if (notifyPartner) send(partner.ws, { type: "partner_left" });
    }
    return partner;
  }

  async startSearching(entry) {
    entry.s.state = "waiting";
    entry.s.joinedAt = Date.now();
    this.save(entry.ws, entry.s);
    this.bump("joins", entry.s.department);
    const matched = await this.tryMatch(entry);
    if (!matched) {
      send(entry.ws, { type: "searching", ...this.counts() });
      this.broadcastCounts();
    }
  }

  // ---- bans ------------------------------------------------------------
  async activeBan(hash) {
    const ban = await this.ctx.storage.get(`ban:${hash}`);
    if (ban && ban.until > Date.now()) return ban;
    return null;
  }

  async banHash(hash, ms, reason) {
    await this.ctx.storage.put(`ban:${hash}`, { until: Date.now() + ms, reason });
    await this.ctx.storage.setAlarm(Date.now() + REPORT_RETENTION_MS);
  }

  // ---- messages --------------------------------------------------------
  async webSocketMessage(ws, raw) {
    const session = ws.deserializeAttachment();
    if (!session) return;
    const entry = { ws, s: session };
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    switch (msg.type) {
      case "join": return this.onJoin(entry, msg);
      case "message": return this.onMessage(entry, msg);
      case "react": return this.onReact(entry, msg);
      case "typing": return this.onTyping(entry, msg);
      case "next": return this.onNext(entry);
      case "end": return this.onEnd(entry);
      case "report": return this.onReport(entry, msg);
      case "block": return this.onBlock(entry);
      case "ping": return send(ws, { type: "pong", ...this.counts() });
      default: return;
    }
  }

  async onJoin(entry, msg) {
    const department = String(msg.department || "");
    const semester = Number(msg.semester);
    if (!DEPARTMENTS.includes(department) || !Number.isInteger(semester) || semester < 1 || semester > 8) {
      return send(entry.ws, { type: "error", message: "ডিপার্টমেন্ট আর সেমিস্টার ঠিক করে বাছো।" });
    }
    if (msg.rulesAgreed !== true) {
      return send(entry.ws, { type: "error", message: "আগে নিয়মে রাজি হতে হবে।" });
    }
    const ban = await this.activeBan(entry.s.hash);
    if (ban) {
      return send(entry.ws, {
        type: "banned",
        message: "নিয়ম ভাঙার কারণে কিছু সময়ের জন্য আড্ডা বন্ধ আছে। পরে আবার এসো।",
        until: ban.until,
      });
    }
    if (entry.s.state === "chatting") this.endChat(entry);
    entry.s.department = department;
    entry.s.semester = semester;
    await this.startSearching(entry);
  }

  onMessage(entry, msg) {
    if (entry.s.state !== "chatting" || !entry.s.partnerId) return;
    const text = String(msg.text ?? "").trim();
    if (!text) return;
    if (text.length > MAX_MESSAGE_LENGTH) {
      return send(entry.ws, { type: "warning", message: "মেসেজটা অনেক বড়। ছোট করে লেখো।" });
    }
    // Rate limit
    const now = Date.now();
    const stamps = (this.rate.get(entry.s.id) || []).filter((t) => now - t < RATE_LIMIT_WINDOW_MS);
    if (stamps.length >= RATE_LIMIT_COUNT) {
      return send(entry.ws, { type: "warning", message: "একটু ধীরে লেখো। অনেক মেসেজ একসাথে পাঠানো যাবে না।" });
    }
    stamps.push(now);
    this.rate.set(entry.s.id, stamps);

    // Safety filter (server-side, cannot be bypassed)
    const verdict = checkMessage(text);
    if (!verdict.ok) {
      send(entry.ws, { type: "warning", message: WARNINGS[verdict.reason] });
      if (verdict.reason === "abuse") {
        const strikes = (this.strikes.get(entry.s.id) || 0) + 1;
        this.strikes.set(entry.s.id, strikes);
        if (strikes >= ABUSE_STRIKES_BEFORE_BAN) {
          this.banHash(entry.s.hash, BAN_MS, "abuse");
          this.endChat(entry);
          send(entry.ws, { type: "banned", message: "বারবার খারাপ ভাষা ব্যবহারের কারণে আড্ডা বন্ধ করা হলো।" });
          this.broadcastCounts();
        }
      }
      return;
    }

    const partner = this.sessions().get(entry.s.partnerId);
    if (!partner) {
      this.endChat(entry, { notifyPartner: false });
      return send(entry.ws, { type: "partner_left" });
    }
    // Reply: the client sends only the id of the message it answers.
    // The quote itself is built here from the stored, already-filtered
    // original, so quoted text can never bypass the safety filter.
    const tail = this.recent.get(entry.s.chatId) || [];
    let quote = null;
    if (msg.replyTo !== undefined && msg.replyTo !== null) {
      const original = typeof msg.replyTo === "string"
        ? tail.find((m) => m.id === msg.replyTo)
        : null;
      if (!original) {
        return send(entry.ws, {
          type: "warning",
          message: "যে মেসেজের উত্তর দিচ্ছিলে, সেটা আর পাওয়া যাচ্ছে না। উত্তর ছাড়া আবার পাঠাও।",
        });
      }
      quote = {
        id: original.id,
        fromId: original.fromId,
        text: original.text.length > QUOTE_MAX_LENGTH
          ? original.text.slice(0, QUOTE_MAX_LENGTH) + "…"
          : original.text,
      };
    }

    const record = {
      id: crypto.randomUUID(),
      from: `${entry.s.department}/${entry.s.semester}`,
      fromId: entry.s.id,
      text,
      ts: now,
      quote,
      reactions: {},
    };
    tail.push(record);
    this.recent.set(entry.s.chatId, tail.slice(-RECENT_MESSAGES_KEPT));

    // Quote sender label is relative: each side sees "fromSelf" for its
    // own messages, so the UI can label তুমি / সঙ্গী correctly.
    const quoteFor = (viewerId) => quote && {
      id: quote.id,
      text: quote.text,
      fromSelf: quote.fromId === viewerId,
    };
    send(partner.ws, { type: "message", id: record.id, text, ts: now, quote: quoteFor(partner.s.id) });
    send(entry.ws, { type: "sent", id: record.id, ts: now, quote: quoteFor(entry.s.id) });
    this.bump("messages");
  }

  onReact(entry, msg) {
    if (entry.s.state !== "chatting" || !entry.s.partnerId) return;
    if (!ALLOWED_REACTIONS.includes(msg.reaction)) return;
    const tail = this.recent.get(entry.s.chatId) || [];
    const target = typeof msg.messageId === "string"
      ? tail.find((m) => m.id === msg.messageId)
      : null;
    if (!target) return;
    const partner = this.sessions().get(entry.s.partnerId);
    if (!partner) return;

    const now = Date.now();
    const stamps = (this.reactRate.get(entry.s.id) || [])
      .filter((t) => now - t < REACTION_RATE_WINDOW_MS);
    if (stamps.length >= REACTION_RATE_COUNT) return;
    stamps.push(now);
    this.reactRate.set(entry.s.id, stamps);

    // Same reaction again removes it; a different one replaces it.
    if (target.reactions[entry.s.id] === msg.reaction) {
      delete target.reactions[entry.s.id];
    } else {
      target.reactions[entry.s.id] = msg.reaction;
    }
    const current = target.reactions[entry.s.id] || null;
    send(entry.ws, { type: "reaction", messageId: target.id, reaction: current, fromSelf: true });
    send(partner.ws, { type: "reaction", messageId: target.id, reaction: current, fromSelf: false });
  }

  onTyping(entry, msg) {
    if (entry.s.state !== "chatting" || !entry.s.partnerId) return;
    const partner = this.sessions().get(entry.s.partnerId);
    if (partner) send(partner.ws, { type: "typing", typing: msg.typing === true });
  }

  async onNext(entry) {
    if (entry.s.state === "chatting") this.endChat(entry);
    if (!entry.s.department) {
      return send(entry.ws, { type: "error", message: "আগে ডিপার্টমেন্ট আর সেমিস্টার বাছো।" });
    }
    await this.startSearching(entry);
  }

  onEnd(entry) {
    if (entry.s.state === "chatting") this.endChat(entry);
    entry.s.state = "idle";
    this.save(entry.ws, entry.s);
    send(entry.ws, { type: "ended" });
    this.broadcastCounts();
  }

  async onReport(entry, msg) {
    const partner = entry.s.partnerId ? this.sessions().get(entry.s.partnerId) : null;
    const reason = ["abuse", "personal", "spam", "other"].includes(msg.reason) ? msg.reason : "other";
    if (partner) this.bump("reports");
    if (partner) {
      const snapshot = {
        reason,
        reportedDepartment: partner.s.department,
        reportedSemester: partner.s.semester,
        reporterDepartment: entry.s.department,
        reporterSemester: entry.s.semester,
        // Last messages with reply context and reactions, stripped of
        // internal session ids so the snapshot holds no identity.
        messages: (this.recent.get(entry.s.chatId) || [])
          .slice(-REPORT_SNAPSHOT_MESSAGES)
          .map((m) => ({
            from: m.from,
            text: m.text,
            ts: m.ts,
            quote: m.quote ? { text: m.quote.text } : null,
            reactions: Object.values(m.reactions || {}),
          })),
        createdAt: Date.now(),
        expiresAt: Date.now() + REPORT_RETENTION_MS,
      };
      await this.ctx.storage.put(`report:${crypto.randomUUID()}`, snapshot);
      await this.ctx.storage.setAlarm(Date.now() + REPORT_RETENTION_MS);

      // Repeat reports against the same hashed identity -> temporary ban.
      const countKey = `reportcount:${partner.s.hash}`;
      const prev = await this.ctx.storage.get(countKey);
      const count = (prev && prev.expiresAt > Date.now() ? prev.count : 0) + 1;
      await this.ctx.storage.put(countKey, { count, expiresAt: Date.now() + 7 * 24 * 60 * 60 * 1000 });
      if (count >= REPORTS_BEFORE_BAN) {
        await this.banHash(partner.s.hash, BAN_MS, "reports");
      }
      // A reported partner is never re-matched with the reporter.
      await this.ctx.storage.put(
        `block:${entry.s.hash}:${partner.s.hash}`,
        Date.now() + BLOCK_RETENTION_MS,
      );
    }
    if (entry.s.state === "chatting") this.endChat(entry);
    send(entry.ws, { type: "reported", message: "রিপোর্ট পেয়েছি। ধন্যবাদ। ওই সহপাঠীর সাথে আর জোড়া হবে না।" });
    this.broadcastCounts();
  }

  async onBlock(entry) {
    const partner = entry.s.partnerId ? this.sessions().get(entry.s.partnerId) : null;
    if (partner) {
      await this.ctx.storage.put(
        `block:${entry.s.hash}:${partner.s.hash}`,
        Date.now() + BLOCK_RETENTION_MS,
      );
      await this.ctx.storage.setAlarm(Date.now() + BLOCK_RETENTION_MS);
    }
    if (entry.s.state === "chatting") this.endChat(entry);
    send(entry.ws, { type: "blocked", message: "ব্লক করা হয়েছে। ওই সহপাঠীর সাথে আর জোড়া হবে না।" });
    if (entry.s.department) await this.startSearching(entry);
  }

  async webSocketClose(ws) {
    const session = ws.deserializeAttachment();
    if (!session) return;
    const entry = { ws, s: session };
    if (session.state === "chatting") this.endChat(entry);
    this.rate.delete(session.id);
    this.reactRate.delete(session.id);
    this.strikes.delete(session.id);
    this.broadcastCounts();
  }

  async webSocketError(ws) {
    return this.webSocketClose(ws);
  }

  // Delete expired reports, blocks, bans and report counters.
  async alarm() {
    await this.flushStats().catch(() => {});
    const now = Date.now();
    const all = await this.ctx.storage.list();
    let nextExpiry = Infinity;
    for (const [key, value] of all) {
      const expiry =
        typeof value === "number" ? value :
        value?.expiresAt ?? value?.until ?? null;
      if (expiry === null) continue;
      if (expiry <= now) await this.ctx.storage.delete(key);
      else nextExpiry = Math.min(nextExpiry, expiry);
    }
    if (nextExpiry !== Infinity) await this.ctx.storage.setAlarm(nextExpiry);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/ws" || url.pathname.startsWith("/api/")) {
      const id = env.LOBBY.idFromName("dpi-get-together");
      return env.LOBBY.get(id).fetch(request);
    }
    return env.ASSETS.fetch(request);
  },
};
