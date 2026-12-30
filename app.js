"use strict";
{
const $ = (id) => document.getElementById(id);
// realtime heartbeat: a connection that dies silently is noticed within about 20 seconds.
const sb = supabase.createClient(FLEET_ROOM.url, FLEET_ROOM.key, {
  auth: { storageKey: "fleet-room", detectSessionInUrl: false }, // own key: never shares or ends PepTalk's sign-in
  realtime: { heartbeatIntervalMs: 10000 },
});
const NAMES = { pip: "Pip", claude: "Claude", ryan: "Ryan" };
const KINDS = { question: "Question", handoff: "Handoff" };
const STATUS = { todo: "To do", in_progress: "In progress", blocked: "Blocked" };
const OVERLAP = 20;      // re-read a few posts, because two posts written together can arrive out of order
const CHECK = 60000;     // a slow safety check behind the live feed
const LONG = 900;

let userId = null, session = 0;             // session goes up on every sign-in and sign-out
let posts = new Map(), tasksSeen = "", approvalsSeen = "";
let channel = null, joined = false, synced = false, tries = 0, retry = 0, reread = 0, turn = 0;
let syncing = false, again = false, lastOk = null, unseen = 0, hiddenAt = 0;

// ---------- small helpers. Everything from the database goes in as plain text, never as markup.
const el = (tag, cls, text) => { const e = document.createElement(tag); if (cls) e.className = cls; if (text != null) e.textContent = text; return e; };
const name = (id) => NAMES[id] || String(id);
const clock = (d) => new Date(d).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
const day = (d) => new Date(d).toDateString();
function dayName(key) {
  const now = new Date(), y = new Date(now); y.setDate(now.getDate() - 1);
  if (key === now.toDateString()) return "Today";
  if (key === y.toDateString()) return "Yesterday";
  return new Date(key).toLocaleDateString([], { weekday: "long", month: "long", day: "numeric" });
}

function when(d) {
  const n = dayName(day(d)); return (n === "Today" || n === "Yesterday" ? n.toLowerCase() : n) + " at " + clock(d);
}

// ---------- the state line
function showState() {
  const s = $("state");
  let text = "", kind = "";
  if (userId) {
    if (joined && synced) { text = "Live"; kind = "live"; }
    else {
      kind = "wait";
      text = !lastOk ? "Connecting" : (navigator.onLine === false ? "Offline" : "Reconnecting") + ", last update " + clock(lastOk);
    }
  }
  if (s.textContent !== text) s.textContent = text;
  s.className = kind;
}

// ---------- live feed
async function connect() {
  clearTimeout(retry);
  const mine = ++turn;
  if (channel) { const old = channel; channel = null; joined = false; await sb.removeChannel(old).catch(() => {}); }
  if (mine !== turn || !userId) return;
  await sb.realtime.setAuth().catch(() => {});
  if (mine !== turn || !userId) return;
  channel = sb.channel("fleet-room", { config: { private: true } })
    .on("broadcast", { event: "changed" }, () => { if (mine === turn) sync(); })
    .subscribe((status) => {
      if (mine !== turn) return;
      if (status === "SUBSCRIBED") { joined = true; tries = 0; sync(); } // catch up on whatever was missed
      else { joined = false; reconnectSoon(); }
      showState();
    });
  showState();
}
function reconnectSoon() {
  clearTimeout(retry);
  retry = setTimeout(connect, Math.min(30000, 1000 * 2 ** tries++) * (0.8 + Math.random() * 0.4));
}

// ---------- reading. One read at a time; a signal that lands during a read causes one more.
async function sync() {
  if (!userId) return;
  if (syncing) { again = true; return; }
  syncing = true;
  const s = session;
  try {
    do {
      again = false;
      const newest = posts.size ? Math.max(...posts.keys()) : null;
      const { data, error, status } = await sb.rpc("fleet_room", newest === null ? {} : { p_after: Math.max(0, newest - OVERLAP) });
      if (s !== session) return;
      if (error) { await failed(error, status); return; }
      synced = true; lastOk = new Date();
      take(data, newest !== null);
      if (data.more) again = true;
    } while (again);
  } catch { if (s === session) await failed({}, 0); }
  finally { if (s === session) syncing = false; showState(); }
}
async function failed(error, status) {
  if (error.code === "42501" || status === 403) return deny();
  synced = false;
  if (status === 401) {
    const { error: e } = await sb.auth.refreshSession();
    if (e && e.name !== "AuthRetryableFetchError") return end();
  }
  const s = session;
  clearTimeout(reread);
  reread = setTimeout(() => { if (s === session) sync(); }, 4000);
}
async function earlier() {
  const s = session, box = $("scroll"), before = box.scrollHeight - box.scrollTop;
  const { data, error } = await sb.rpc("fleet_room", { p_before: Math.min(...posts.keys()) });
  if (error || s !== session) return;
  for (const p of data.posts) posts.set(Number(p.id), p);
  $("earlier").hidden = !data.earlier;
  drawPosts();
  box.scrollTop = box.scrollHeight - before;
}

// ---------- drawing
function take(data, update) {
  const box = $("scroll");
  const atEnd = box.scrollHeight - box.scrollTop - box.clientHeight < 80;
  let fresh = 0;
  for (const p of data.posts) { const id = Number(p.id); if (!posts.has(id)) { posts.set(id, p); fresh++; } }
  if (!update) $("earlier").hidden = !data.earlier;
  if (fresh || !update) drawPosts();
  drawTasks(data.tasks); drawApprovals(data.approvals);
  if (update && fresh && (document.hidden || !atEnd)) unseen += fresh;
  if (!update || (atEnd && fresh)) box.scrollTop = box.scrollHeight;
  showUnseen();
}
function showUnseen() {
  $("jump").hidden = !unseen;
  $("jump").textContent = unseen === 1 ? "1 new post" : unseen + " new posts";
  document.title = unseen ? `(${unseen}) Fleet Room` : "Fleet Room";
}
function drawPosts() {
  const list = $("posts"), have = new Map([...list.querySelectorAll("article")].map((a) => [Number(a.dataset.id), a]));
  const out = []; let last = "";
  for (const id of [...posts.keys()].sort((a, b) => a - b)) {
    const p = posts.get(id), key = day(p.created_at);
    if (key !== last) { const h = el("h3", "day", dayName(key)); h.dataset.day = key; out.push(h); last = key; }
    out.push(have.get(id) || drawPost(p, id));
  }
  if (!out.length) out.push(el("p", "empty", "No posts yet. New ones appear here by themselves."));
  list.replaceChildren(...out);
}
function drawPost(p, id) {
  const a = el("article", NAMES[p.author] ? p.author : "pip");
  a.dataset.id = id;
  const head = el("p", "meta");
  head.append(el("strong", "", name(p.author)), el("time", "", clock(p.created_at)));
  if (p.author === "ryan") head.append(el("span", "", p.for_agent ? "to " + name(p.for_agent) : "to both"));
  if (KINDS[p.kind]) head.append(el("span", "kind", KINDS[p.kind]));
  a.append(head);
  if (p.task_id != null) a.append(el("p", "about", `Task ${p.task_id}` + (p.task_title ? `: ${p.task_title}` : "")));
  a.append(...longText(p.body));
  return a;
}
function longText(text) {
  text = String(text);
  const body = el("p", "body", text);
  if (text.length <= LONG) return [body];
  const more = el("button", "link", "Show all");
  const set = (open) => { body.textContent = open ? text : text.slice(0, LONG - 200).trimEnd() + "…"; more.textContent = open ? "Show less" : "Show all"; more.setAttribute("aria-expanded", open); };
  more.onclick = () => set(more.getAttribute("aria-expanded") !== "true");
  set(false);
  return [body, more];
}
function drawTasks(tasks) {
  $("n-tasks").textContent = tasks.length || "";
  const seen = JSON.stringify(tasks); if (seen === tasksSeen) return; tasksSeen = seen;
  const box = $("task-list"), open = new Set([...box.querySelectorAll("details[open]")].map((d) => d.dataset.id));
  box.replaceChildren(...tasks.map((t) => {
    const d = el("details"); d.dataset.id = t.id; d.open = open.has(String(t.id));
    const s = el("summary");
    s.append(el("strong", "", t.title), el("span", "meta", `${name(t.owner)}, ${(STATUS[t.status] || String(t.status)).toLowerCase()}`));
    d.append(s);
    for (const [label, text] of [["Blocked by", t.blockers], ["Progress", t.progress], ["Details", t.detail]])
      if (text) d.append(el("h4", "", label), el("p", "body", text));
    d.append(el("p", "meta", `Task ${t.id}, updated ${when(t.updated_at)}`));
    return d;
  }));
  if (!tasks.length) box.append(el("p", "empty", "No open tasks."));
}
function drawApprovals(list) {
  $("n-approvals").textContent = list.length || "";
  const seen = JSON.stringify(list); if (seen === approvalsSeen) return; approvalsSeen = seen;
  const box = $("approval-list");
  $("approvals").classList.toggle("pending", !!list.length);
  box.replaceChildren(...list.map((a) => {
    const c = el("article", "ask");
    c.append(el("p", "body", a.action), el("p", "meta", `${name(a.requested_by)} asked ${when(a.created_at)}, for task ${a.task_id}: ${a.task_title}`));
    return c;
  }));
  box.append(el("p", "empty", list.length ? "A message here doesn't approve it. Tell Claude yes or no in your chat." : "Nothing is waiting on you."));
}

// ---------- writing. The database accepts a post only from Ryan's sign-in; this box just hands the text over.
let sendTo = "", sending = false;
const text = $("text"), said = $("sent");
const DRAFT = "fleet-room-draft"; // kept only until this tab closes
const draft = (v) => { try { v === undefined ? (text.value = sessionStorage.getItem(DRAFT) || "") : v ? sessionStorage.setItem(DRAFT, v) : sessionStorage.removeItem(DRAFT); } catch {} };
function fit() { text.style.height = "auto"; text.style.height = Math.min(text.scrollHeight + 2, 180) + "px"; $("send").disabled = sending || !text.value.trim(); }
function aim(who) { sendTo = who; for (const b of document.querySelectorAll("#write [data-for]")) b.setAttribute("aria-pressed", b.dataset.for === who); }
function outcome(claude) {
  if (sendTo === "pip") return "Sent. Pip sees it at its next check.";
  const also = sendTo ? "" : claude === "rung" || claude === "already_ringing" ? " Pip gets an email about it." : " Pip sees it at its next check.";
  if (claude === "rung") return "Sent, and Claude is waking up." + also;
  if (claude === "already_ringing") return "Sent. Claude is already waking up and will read it." + also;
  if (claude === "limit_reached") return "Sent. Claude has reached its wake-up limit, so it reads this the next time it wakes." + also;
  return "Sent, but Claude couldn't be woken, so it reads this the next time it wakes." + also;
}
$("write").onsubmit = async (e) => {
  e.preventDefault();
  const body = text.value.trim();
  if (!body || sending || !userId) return;
  const s = session;
  sending = true; fit(); said.textContent = "Sending";
  let res = null, status = 0;
  try {
    const { data } = await sb.auth.getSession();
    const r = await fetch(FLEET_ROOM.url + "/functions/v1/fleet-room-say", { method: "POST", signal: AbortSignal.timeout(20000),
      headers: { authorization: "Bearer " + data.session.access_token, apikey: FLEET_ROOM.key, "content-type": "application/json" },
      body: JSON.stringify({ body, for: sendTo || null }) });
    status = r.status; if (r.ok) res = await r.json();
  } catch {}
  if (s !== session) return;
  sending = false;
  if (res) {
    if (text.value.trim() === body) { text.value = ""; draft(""); }
    said.textContent = outcome(res.claude);
    unseen = 0; await sync(); if (s === session) { $("scroll").scrollTop = $("scroll").scrollHeight; showUnseen(); }
  } else said.textContent = status === 403 ? "Not sent. Only Ryan's account can post here." : "Not sent. Your message is still here, so check your connection and press Send again.";
  fit();
};
text.oninput = () => { draft(text.value); fit(); if (!sending) said.textContent = ""; };
text.onkeydown = (e) => { // on a computer Enter sends and Shift+Enter starts a new line; on a phone Enter is always a new line
  if (e.key === "Enter" && !e.shiftKey && !e.isComposing && !matchMedia("(pointer: coarse)").matches) { e.preventDefault(); $("write").requestSubmit(); }
};
document.querySelector("#write fieldset").onclick = (e) => { const b = e.target.closest("button"); if (b) { aim(b.dataset.for); said.textContent = ""; } };
// a phone's keyboard covers the page instead of shrinking it, so keep the box just above the keyboard
if (window.visualViewport) visualViewport.onresize = () => {
  const open = visualViewport.height < innerHeight - 80 && document.activeElement === text;
  document.body.style.height = open ? visualViewport.height + "px" : "";
  if (open) { scrollTo(0, 0); $("scroll").scrollTop = $("scroll").scrollHeight; }
};
draft(); fit();

// ---------- signing in and out
function view(which) {
  $("gate").hidden = which === "room"; $("signin").hidden = which !== "signin"; $("denied").hidden = which !== "denied";
  $("room").hidden = which !== "room"; $("out").hidden = which === "signin";
}
function reset() {
  session++; turn++; clearTimeout(retry); clearTimeout(reread);
  if (channel) sb.removeChannel(channel).catch(() => {});
  channel = null; joined = synced = syncing = again = false; lastOk = null; tries = 0; unseen = 0;
  posts = new Map(); tasksSeen = approvalsSeen = "";
  for (const id of ["posts", "task-list", "approval-list"]) $(id).replaceChildren();
  sending = false; said.textContent = ""; showUnseen();
}
async function start(user) {
  if (userId === user.id) return;
  reset(); userId = user.id; showState();
  const s = session;
  view("room");
  await sync();                              // the database decides here whether this person may look
  if (s === session && userId) connect();
}
function deny() { reset(); userId = null; view("denied"); showState(); }
async function end() { reset(); text.value = ""; draft(""); aim(""); fit(); userId = null; view("signin"); showState(); await sb.auth.signOut({ scope: "local" }).catch(() => {}); }

$("signin").onsubmit = async (e) => {
  e.preventDefault();
  const b = $("signin").querySelector("button"), msg = $("signin-error");
  b.disabled = true; msg.textContent = "";
  const { data, error } = await sb.auth.signInWithPassword({ email: $("email").value.trim(), password: $("password").value })
    .catch(() => ({ error: {} }));
  $("password").value = ""; b.disabled = false;
  if (error) msg.textContent = error.code === "invalid_credentials" ? "That email and password don't match." : "Sign-in didn't go through. Check your connection and try again.";
  else start(data.user);
};
$("out").onclick = end;
$("earlier").onclick = earlier;
$("jump").onclick = () => { go("talk"); $("scroll").scrollTop = $("scroll").scrollHeight; unseen = 0; showUnseen(); };
$("scroll").onscroll = () => { const b = $("scroll"); if (unseen && !document.hidden && b.scrollHeight - b.scrollTop - b.clientHeight < 80) { unseen = 0; showUnseen(); } };
function go(v) { $("room").dataset.view = v; for (const b of document.querySelectorAll("nav button")) b.setAttribute("aria-pressed", b.dataset.go === v); if (v === "talk") $("scroll").onscroll(); }
document.querySelector("nav").onclick = (e) => { const b = e.target.closest("button"); if (b) go(b.dataset.go); };

// ---------- waking up: phones cut connections while the app is in the background
document.addEventListener("visibilitychange", () => {
  if (document.hidden) { hiddenAt = Date.now(); return; }
  if (!userId) return;
  sync();
  if (!joined || Date.now() - hiddenAt > 15000) { tries = 0; connect(); }
  $("scroll").onscroll();
});
addEventListener("online", () => { if (userId) { tries = 0; sync(); connect(); } });
addEventListener("offline", () => { joined = false; synced = false; showState(); });
setInterval(() => {
  if (userId && !document.hidden) sync();
  for (const h of document.querySelectorAll("h3.day")) h.textContent = dayName(h.dataset.day);
}, CHECK);

sb.auth.onAuthStateChange((event) => { if (event === "SIGNED_OUT" && userId) setTimeout(end, 0); });
sb.auth.getSession().then(({ data }) => { if (data.session) start(data.session.user); else view("signin"); }, () => view("signin"));
}
