// Local harness: simulates Cloudflare's Durable Object socket/storage APIs
// in plain Node and drives several fake students through the real Lobby code.
// Run: node test/harness.mjs
import { Lobby, dhakaParts } from "../src/worker.js";
import { checkMessage } from "../src/filter.js";

let passed = 0, failed = 0;
function check(name, cond) {
  if (cond) { passed++; console.log("PASS", name); }
  else { failed++; console.log("FAIL", name); }
}

class MockSocket {
  constructor() { this.inbox = []; this.attachment = null; this.tags = []; this.closed = false; }
  send(data) { this.inbox.push(JSON.parse(data)); }
  serializeAttachment(v) { this.attachment = structuredClone(v); }
  deserializeAttachment() { return this.attachment ? structuredClone(this.attachment) : null; }
  close() { this.closed = true; }
  last(type) { return [...this.inbox].reverse().find((m) => m.type === type); }
  has(type) { return this.inbox.some((m) => m.type === type); }
  clear() { this.inbox = []; }
}

class MockStorage {
  constructor() { this.map = new Map(); }
  async get(k) { return this.map.get(k); }
  async put(k, v) { this.map.set(k, v); }
  async delete(k) { this.map.delete(k); }
  async list(opts = {}) {
    const entries = [...this.map.entries()].filter(([k]) => !opts.prefix || k.startsWith(opts.prefix));
    return new Map(entries);
  }
  async setAlarm() {}
}

class MockCtx {
  constructor() { this.sockets = []; this.storage = new MockStorage(); }
  acceptWebSocket(ws, tags) { ws.tags = tags; this.sockets.push(ws); }
  getWebSockets() { return this.sockets.filter((s) => !s.closed); }
}

function makeLobby() {
  const ctx = new MockCtx();
  return { ctx, lobby: new Lobby(ctx, {}) };
}
function connect(lobby, hash) {
  const ws = new MockSocket();
  lobby.handleConnect(ws, hash);
  return ws;
}
const say = (lobby, ws, obj) => lobby.webSocketMessage(ws, JSON.stringify(obj));
const join = (lobby, ws, department, semester) =>
  say(lobby, ws, { type: "join", department, semester, rulesAgreed: true });

// ---------- filter unit checks ----------
check("filter: plain Bangla ok", checkMessage("ক্যান্টিনের চা কেমন?").ok);
check("filter: phone English digits blocked", checkMessage("amar number 01712345678").reason === "phone");
check("filter: phone Bangla digits blocked", checkMessage("নম্বর ০১৭১২৩৪৫৬৭৮").reason === "phone");
check("filter: spaced phone blocked", checkMessage("0 1 7 1 2 3 4 5 6 7 8").reason === "phone");
check("filter: dashed phone blocked", checkMessage("01712-345-678").reason === "phone");
check("filter: link blocked", checkMessage("dekho https://example.com").reason === "link");
check("filter: bare domain blocked", checkMessage("facebook.com/amarid").reason === "link");
check("filter: email blocked", checkMessage("mail me a@b.com").reason === "link");
check("filter: handle blocked", checkMessage("amar id @porbo123").reason === "contact");
check("filter: whatsapp ask blocked", checkMessage("whatsapp number dao").reason === "contact");
check("filter: abuse blocked", checkMessage("tui ekta khanki").reason === "abuse");
check("filter: semester talk ok", checkMessage("3rd semester e lab onek chap").ok);

// ---------- matching + relay ----------
{
  const { lobby } = makeLobby();
  const a = connect(lobby, "hash-a");
  const b = connect(lobby, "hash-b");
  await join(lobby, a, "computer", 3);
  check("match: first student waits", a.has("searching"));
  await join(lobby, b, "electrical", 5);
  check("match: A matched", a.has("matched"));
  check("match: B matched", b.has("matched"));
  check("match: A sees partner dept/sem only",
    a.last("matched").partner.department === "electrical" &&
    a.last("matched").partner.semester === 5 &&
    Object.keys(a.last("matched").partner).length === 2);
  check("match: real online count is 2", a.last("matched").online === 2);

  b.clear();
  await say(lobby, a, { type: "message", text: "হাই! কোন ডিপার্টমেন্ট?" });
  check("relay: B received A's message", b.last("message")?.text === "হাই! কোন ডিপার্টমেন্ট?");
  check("relay: A got sent ack", a.has("sent"));

  await say(lobby, a, { type: "typing", typing: true });
  check("typing: B sees typing", b.last("typing")?.typing === true);

  // filter inside chat
  b.clear(); a.clear();
  await say(lobby, a, { type: "message", text: "amar number 01712345678" });
  check("filter in chat: warning to sender", a.has("warning"));
  check("filter in chat: not delivered", !b.has("message"));

  // invalid join rejected
  const c = connect(lobby, "hash-c");
  await say(lobby, c, { type: "join", department: " Hogwarts ", semester: 99, rulesAgreed: true });
  check("validation: bad department/semester rejected", c.has("error"));
  const d = connect(lobby, "hash-d");
  await say(lobby, d, { type: "join", department: "civil", semester: 2, rulesAgreed: false });
  check("validation: rules must be agreed", d.has("error"));
}

// ---------- next / rematch avoidance ----------
{
  const { lobby } = makeLobby();
  const a = connect(lobby, "hash-a");
  const b = connect(lobby, "hash-b");
  const c = connect(lobby, "hash-c");
  await join(lobby, a, "computer", 3);
  await join(lobby, b, "civil", 2);       // a-b matched
  await join(lobby, c, "food", 4);        // c waits
  a.clear(); b.clear(); c.clear();
  await say(lobby, a, { type: "next" });  // a should pair with c, not b again
  check("next: A re-matched with waiting C", a.last("matched")?.partner.department === "food");
  check("next: B told partner left", b.has("partner_left"));
  check("next: C matched with A", c.last("matched")?.partner.department === "computer");
}

// ---------- report + snapshot + block ----------
{
  const { ctx, lobby } = makeLobby();
  const a = connect(lobby, "hash-a");
  const b = connect(lobby, "hash-b");
  await join(lobby, a, "computer", 3);
  await join(lobby, b, "mechanical", 6);
  await say(lobby, b, { type: "message", text: "tumi kothay thako?" });
  a.clear(); b.clear();
  await say(lobby, a, { type: "report", reason: "personal" });
  check("report: reporter confirmed", a.has("reported"));
  check("report: partner told chat ended", b.has("partner_left"));
  const reports = [...ctx.storage.map.entries()].filter(([k]) => k.startsWith("report:"));
  check("report: snapshot stored with expiry",
    reports.length === 1 && reports[0][1].messages.length === 1 && reports[0][1].expiresAt > Date.now());
  check("report: snapshot has no names/ids of people",
    !JSON.stringify(reports[0][1]).includes("hash-"));
  // reporter and reported must never re-match
  a.clear(); b.clear();
  await join(lobby, a, "computer", 3);
  await join(lobby, b, "mechanical", 6);
  check("report: no rematch after report", !a.has("matched") && !b.has("matched"));
}

// ---------- block ----------
{
  const { lobby } = makeLobby();
  const a = connect(lobby, "hash-a");
  const b = connect(lobby, "hash-b");
  const c = connect(lobby, "hash-c");
  await join(lobby, a, "computer", 3);
  await join(lobby, b, "civil", 2);
  await join(lobby, c, "food", 4);
  a.clear();
  await say(lobby, a, { type: "block" }); // blocks b, then searches -> pairs c
  check("block: blocker confirmed", a.has("blocked"));
  check("block: blocker moves to next student", a.last("matched")?.partner.department === "food");
}

// ---------- disconnect ----------
{
  const { lobby } = makeLobby();
  const a = connect(lobby, "hash-a");
  const b = connect(lobby, "hash-b");
  await join(lobby, a, "computer", 3);
  await join(lobby, b, "civil", 2);
  b.clear();
  a.closed = true;
  await lobby.webSocketClose(a);
  check("disconnect: partner notified", b.has("partner_left"));
  check("disconnect: online count drops", lobby.counts().online === 0);
}

// ---------- repeat reports -> temporary ban ----------
{
  const { lobby } = makeLobby();
  const bad = connect(lobby, "hash-bad");
  for (let i = 0; i < 3; i++) {
    const reporter = connect(lobby, "hash-reporter-" + i);
    await join(lobby, bad, "power", 7);
    await join(lobby, reporter, "computer", 1);
    await say(lobby, reporter, { type: "report", reason: "abuse" });
    reporter.closed = true;
    await lobby.webSocketClose(reporter);
  }
  bad.clear();
  await join(lobby, bad, "power", 7);
  check("ban: 3 reports -> temporary ban on next join", bad.has("banned"));
}

// ---------- alarm cleanup ----------
{
  const { ctx, lobby } = makeLobby();
  await ctx.storage.put("report:old", { expiresAt: Date.now() - 1000 });
  await ctx.storage.put("report:new", { expiresAt: Date.now() + 100000 });
  await lobby.alarm();
  check("alarm: expired report deleted, fresh kept",
    !ctx.storage.map.has("report:old") && ctx.storage.map.has("report:new"));
}

// ---------- admin report review ----------
{
  const ctx = new MockCtx();
  const lobby = new Lobby(ctx, { ADMIN_KEY: "test-secret" });
  await ctx.storage.put("report:1", { reason: "abuse", createdAt: 1, expiresAt: Date.now() + 100000, messages: [] });
  const noKey = await lobby.fetch(new Request("https://x.test/api/admin/reports"));
  check("admin: no key -> 404", noKey.status === 404);
  const withKey = await lobby.fetch(new Request("https://x.test/api/admin/reports", {
    headers: { "x-admin-key": "test-secret" },
  }));
  const body = await withKey.json();
  check("admin: correct key lists reports", withKey.status === 200 && body.reports.length === 1);
  const stats = await lobby.fetch(new Request("https://x.test/api/stats"));
  check("stats: real counts endpoint", (await stats.json()).online === 0);
}

// ---------- reply (quote) + reactions ----------
{
  const { ctx, lobby } = makeLobby();
  const a = connect(lobby, "hash-a");
  const b = connect(lobby, "hash-b");
  await join(lobby, a, "computer", 3);
  await join(lobby, b, "electrical", 5);
  a.clear(); b.clear();

  await say(lobby, a, { type: "message", text: "ক্যান্টিনের চা কেমন আজ?" });
  const firstId = b.last("message")?.id;
  check("reply: server assigns message id", typeof firstId === "string" && firstId.length > 0);
  check("reply: sender ack carries same id", a.last("sent")?.id === firstId);

  // B replies to A's message
  a.clear(); b.clear();
  await say(lobby, b, { type: "message", text: "ভালোই, লাইনটা লম্বা ছিল", replyTo: firstId });
  const relayed = a.last("message");
  check("reply: quote relayed with original text",
    relayed?.quote?.text === "ক্যান্টিনের চা কেমন আজ?" && relayed?.quote?.id === firstId);
  check("reply: quote labelled own for original sender", relayed?.quote?.fromSelf === true);
  check("reply: quote labelled partner for replier", b.last("sent")?.quote?.fromSelf === false);
  const replyId = relayed?.id;

  // Invalid replyTo is rejected, not delivered
  a.clear(); b.clear();
  await say(lobby, b, { type: "message", text: "হ্যালো", replyTo: "no-such-id" });
  check("reply: invalid replyTo warns sender", b.has("warning"));
  check("reply: invalid replyTo not delivered", !a.has("message"));

  // Client cannot inject arbitrary quoted text past the filter:
  // only an id is accepted, quote text always comes from the server.
  a.clear(); b.clear();
  await say(lobby, b, {
    type: "message", text: "দেখো এটা", replyTo: firstId,
    quote: { text: "amar number 01712345678" },
  });
  check("reply: injected quote text ignored, server quote used",
    a.last("message")?.quote?.text === "ক্যান্টিনের চা কেমন আজ?");
  // Reply text itself is filtered like a normal message
  a.clear(); b.clear();
  await say(lobby, b, { type: "message", text: "amar number 01712345678", replyTo: firstId });
  check("reply: reply text filtered", b.has("warning") && !a.has("message"));

  // Reactions: add, change, remove, both sides notified
  a.clear(); b.clear();
  await say(lobby, b, { type: "react", messageId: firstId, reaction: "❤️" });
  check("react: partner sees reaction", a.last("reaction")?.reaction === "❤️" && a.last("reaction")?.fromSelf === false);
  check("react: actor sees own reaction", b.last("reaction")?.reaction === "❤️" && b.last("reaction")?.fromSelf === true);
  await say(lobby, b, { type: "react", messageId: firstId, reaction: "😂" });
  check("react: choosing another replaces", a.last("reaction")?.reaction === "😂");
  await say(lobby, b, { type: "react", messageId: firstId, reaction: "😂" });
  check("react: same again removes", a.last("reaction")?.reaction === null);
  // Both users can react to the same message independently
  await say(lobby, a, { type: "react", messageId: replyId, reaction: "👍" });
  await say(lobby, b, { type: "react", messageId: replyId, reaction: "👍" });
  check("react: both sides independent", b.last("reaction")?.fromSelf === true && b.last("reaction")?.reaction === "👍");

  // Invalid reaction / unknown message ignored
  a.clear(); b.clear();
  await say(lobby, b, { type: "react", messageId: firstId, reaction: "🔥" });
  check("react: reaction outside allowed set ignored", !a.has("reaction") && !b.has("reaction"));
  await say(lobby, b, { type: "react", messageId: "no-such-id", reaction: "❤️" });
  check("react: unknown message ignored", !a.has("reaction") && !b.has("reaction"));

  // Report snapshot keeps quote + reactions, no session ids
  await say(lobby, a, { type: "report", reason: "other" });
  const reports = [...ctx.storage.map.entries()].filter(([k]) => k.startsWith("report:"));
  const snap = reports[0][1];
  check("report: snapshot has quote context",
    snap.messages.some((m) => m.quote?.text === "ক্যান্টিনের চা কেমন আজ?"));
  check("report: snapshot has reactions, no identity",
    snap.messages.some((m) => m.reactions.includes("👍")) &&
    !JSON.stringify(snap).includes("hash-"));
}

// ---------- private analytics ----------
{
  // Dhaka bucket: 2026-12-19T15:30Z = 21:30 Dhaka same day
  const parts = dhakaParts(Date.UTC(2026, 11, 19, 15, 30));
  check("analytics: Dhaka hour bucket", parts.date === "2026-12-19" && parts.hour === 21 && parts.hourKey === "2026-12-19T21");
  const parts2 = dhakaParts(Date.UTC(2026, 11, 19, 19, 0)); // 01:00 Dhaka next day
  check("analytics: Dhaka date rolls over", parts2.date === "2026-12-20" && parts2.hour === 1);

  const ctx = new MockCtx();
  const lobby = new Lobby(ctx, { ADMIN_KEY: "test-secret" });
  const a = connect(lobby, "hash-a");
  const b = connect(lobby, "hash-b");
  await join(lobby, a, "computer", 3);
  await join(lobby, b, "electrical", 5);   // match
  await say(lobby, a, { type: "message", text: "হাই" });
  await say(lobby, b, { type: "message", text: "হ্যালো" });
  await say(lobby, a, { type: "message", text: "amar number 01712345678" }); // filtered, not counted
  await say(lobby, a, { type: "report", reason: "other" });

  // Gate: no key / wrong key / unset secret all 404
  check("analytics: no key -> 404",
    (await lobby.fetch(new Request("https://x.test/api/admin/stats"))).status === 404);
  check("analytics: wrong key -> 404",
    (await lobby.fetch(new Request("https://x.test/api/admin/stats", { headers: { "x-admin-key": "nope" } }))).status === 404);
  const noSecret = new Lobby(new MockCtx(), {});
  check("analytics: disabled when secret unset",
    (await noSecret.fetch(new Request("https://x.test/api/admin/stats", { headers: { "x-admin-key": "x" } }))).status === 404);
  check("analytics: CORS preflight ok",
    (await lobby.fetch(new Request("https://x.test/api/admin/stats", { method: "OPTIONS" }))).status === 204);

  const res = await lobby.fetch(new Request("https://x.test/api/admin/stats", {
    headers: { "x-admin-key": "test-secret" },
  }));
  const d = await res.json();
  check("analytics: correct key returns stats", res.status === 200 && d.timezone === "Asia/Dhaka");
  const todayRow = d.last7Days[d.last7Days.length - 1];
  check("analytics: joins/matches/messages/reports counted",
    todayRow.joins === 2 && todayRow.matches === 1 && todayRow.messages === 2 && todayRow.reports === 1);
  check("analytics: peak online recorded", todayRow.peak === 2);
  check("analytics: hourly table has 24 rows", d.todayHourly.length === 24);
  check("analytics: department joins today",
    d.departmentsToday.computer === 1 && d.departmentsToday.electrical === 1);
  check("analytics: department joins 7d",
    d.departments7d.computer === 1 && d.departments7d.electrical === 1);
  check("analytics: no identity in stats payload",
    !JSON.stringify(d).includes("hash-") && !JSON.stringify(d).includes("হাই"));

  // ?key= also works
  check("analytics: query key works",
    (await lobby.fetch(new Request("https://x.test/api/admin/stats?key=test-secret"))).status === 200);

  // Stored with 90-day expiry; alarm cleans expired stats keys
  const hourKeys = [...ctx.storage.map.keys()].filter((k) => k.startsWith("stats:hour:"));
  check("analytics: stored under stats:hour key with expiry",
    hourKeys.length === 1 && ctx.storage.map.get(hourKeys[0]).expiresAt > Date.now() + 89 * 24 * 3600 * 1000);
  await ctx.storage.put("stats:hour:2020-01-01T00", { joins: 5, expiresAt: Date.now() - 1000 });
  await ctx.storage.put("stats:dept:2020-01-01", { departments: {}, expiresAt: Date.now() - 1000 });
  await lobby.alarm();
  check("analytics: alarm deletes expired stats, keeps fresh",
    !ctx.storage.map.has("stats:hour:2020-01-01T00") &&
    !ctx.storage.map.has("stats:dept:2020-01-01") &&
    ctx.storage.map.has(hourKeys[0]));

  // Counting failure must not break chat
  const ctx2 = new MockCtx();
  ctx2.storage.put = async () => { throw new Error("storage down"); };
  const lobby2 = new Lobby(ctx2, { ADMIN_KEY: "k" });
  const c = connect(lobby2, "hash-c");
  const e = connect(lobby2, "hash-e");
  await join(lobby2, c, "civil", 2);
  await join(lobby2, e, "food", 4);
  e.clear();
  await say(lobby2, c, { type: "message", text: "আড্ডা চলছে" });
  check("analytics: chat works even if counting storage fails",
    e.last("message")?.text === "আড্ডা চলছে");
}

console.log(`\n${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
