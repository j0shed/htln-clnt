"use strict";
// Hotline 2.0 Web Client. Plain JavaScript, no frameworks.
// Classic TRTP over WebSocket through a relay. Our server uses the relay
// at wss://hl.htln.fyi/trtp. Other servers are tried at
// wss://<address>/hub/ and, if they have no web relay, the client falls
// back to the proxy relay at wss://hl.htln.fyi/proxy/trtp, which dials
// that server's classic port for us. Only if the proxy also fails does
// the client say the server has no web relay to connect through.
// The proxy is an option the host turns on and off, off by default.
// See RELAY_PROXY_SPEC.md for the proxy design and its limits.
// Layout is Discord style: section list left, content middle, user list
// right, notifications bell top right. The feel is the original Hotline:
// red H mark, classic blue and grey, Tahoma type, Agreement modal after
// login, About dialog modeled on the classic About Hotline box.
// Protocol facts (proven by the Python listener and the relay test):
// - WebSocket binary frame payloads concatenate into one byte stream.
// - Hello is 12 bytes: TRTP + HOTL + version 1 + subversion 2.
//   Server replies TRTP + uint32 error, 0 is success.
// - Transaction header is 22 bytes, struct >BBHIIIIH. After the header,
//   read TotalSize minus 2 bytes of field data, NOT DataSize.
// - Login and password obfuscation is each byte as 255 minus the byte.
// - After login the server sends 354 and 109. Send 121 to agree.
// - Chat send is 105, chat arrives as 106, formatted as carriage
//   return, padded name, colon, message.
// - No password is ever stored anywhere. Nickname and icon may be
//   remembered in localStorage; that is fine.
// - There is no Tasks section anywhere. Connection and chat notices
//   (joined, left, reconnected, messages while away) live in the bell.
// - User icons come from the HLWiki community icon archive
//   (hlwiki.com/ik0ns), served here as icons/<id>.png with a searchable
//   index at ik0ns.csv. Most icons are the wide 267x18 format. The icon
//   picker shows each icon at 462px wide. In the
//   user list every icon draws at its natural size from the fixed icon
//   origin (row left edge, vertically centered) and the name draws at
//   the fixed name origin, 35px from the row left edge, so names line
//   up in a column. A zoom bubble at
//   the bottom right, next to the info button, toggles the user list
//   between 1x and 2x.
// - The Servers view shows bookmarks, recent servers, and the
//   Directory, which reads the public tracker listing from
//   https://hl.htln.fyi/api/trackers, which merges the main trackers.
//   The Directory is deduplicated by IP address, then by name, so
//   one server appears once even when several trackers list it.

var DEFAULT_SERVER = {
  name: "Hotline 2.0",
  address: "hl.htln.fyi",
  port: 5500,
  wsUrl: "wss://hl.htln.fyi/trtp",
  isDefault: true
};
// The default server's public IP. The tracker lists it by IP, so a
// server added from the Directory arrives as 129.146.246.38:5500.
// That is the same server as hl.htln.fyi:5500 and must use the same
// relay, not wss://129.146.246.38/hub/.
var DEFAULT_SERVER_IP = "129.146.246.38";
var DIRECTORY_URL = "https://hl.htln.fyi/api/trackers";
var ICON_PAGE_SIZE = 12;
var DEFAULT_ICON = 191;
var KEEPALIVE_MS = 60000;
var CONNECT_WATCHDOG_MS = 20000;
var CHAT_RE = /^\s*(.*?):\s(.*)$/s;
var SECTION_TITLES = {
  chat: ["Chat", "Talk with everyone on the server."],
  news: ["News", "Threaded news from the server."],
  board: ["Board", "The server message board."],
  files: ["Files", "Browse and download server files."],
  servers: ["Servers", "Bookmarks, recent servers, and the public directory."]
};

// Skins: body classes skin-modern, skin-classic, skin-kdx, skin-carracho.
// Modern is the current look and the default. Classic is the Hotline 1.x
// look. KDX follows the KDX screenshots: dark grey and black, red focused
// window, yellow selection, green chat on black. Carracho follows the
// modern Carracho client: near-black navy, orange accent.
var SKINS = ["modern", "classic", "kdx", "carracho"];

// Floating windows in windowed mode, in the order they cascade.
var WIN_DEFS = [
  { id: "chat", title: "Chat" },
  { id: "news", title: "News" },
  { id: "board", title: "Board" },
  { id: "files", title: "Files" },
  { id: "users", title: "Online Users" },
  { id: "servers", title: "Servers" }
];

var enc = new TextEncoder();
var dec = new TextDecoder("utf-8");
// Classic Hotline clients and old account nicknames speak MacRoman.
// The MacRoman decoder is the fallback when UTF-8 decoding leaves
// replacement characters behind (see decodeWire).
var macDec = null;
try { macDec = new TextDecoder("macintosh"); } catch (e) { macDec = null; }

var state = {
  ws: null,
  phase: "idle", // idle, hello, login, agreement, chat
  tid: 0,
  buf: new Uint8Array(0),
  nick: "",
  icon: DEFAULT_ICON,
  loginName: "",
  password: "", // memory only, never stored, cleared on disconnect
  isGuest: true,
  serverName: "Hotline 2.0",
  server: DEFAULT_SERVER,
  servers: [DEFAULT_SERVER], // known servers, saved in localStorage
  users: new Map(), // id -> {id, icon, name}
  myId: null,
  keepaliveTimer: null,
  retryTimer: null,
  watchdogTimer: null,
  retryDelay: 2000,
  wantConnect: false,
  changingIdentity: false, // true while the login modal is open to change nickname/icon mid-session
  agreed: false,
  section: "chat",
  notifs: [], // {time, kind, text}
  unread: 0,
  skin: "modern",
  view: "single", // single, windowed
  usersZoom: 1, // user list icon zoom, 1 to 2 (2 is 462px wide)
  chatIndex: [], // {id, speaker, text, el}, newest last, capped at 400
  chatMsgSeq: 0,
  newsItems: [], // loaded news, empty until news lands
  boardItems: [], // loaded board posts, empty until the board lands
  fileItems: [], // loaded files, empty until files land
  searchTimer: null,
  directory: null, // {updated, servers} from the tracker proxy
  directoryLoadedAt: 0,
  directoryLoading: false,
  directoryError: false, // true when the last directory fetch failed
  directoryDedup: null, // {raw, kept, servers} from dedupeDirectory, null until the first render
  recents: [], // servers connected to recently, most recent first, saved in localStorage
  bannerType: null, // "JPEG" or "GIFf" from tran 122 field 152, null when the server has no banner
  bannerTid: null, // tid of the in-flight tran 212 request, null when none
  bannerObjUrl: null, // blob URL of the downloaded banner, null when none
  bannerDataWs: null, // in-flight /htxf WebSocket, null when none
  bannerDataTimer: null, // timeout for the banner data download
  filePath: [], // current file tree location, [] is the server root
  fileCache: {}, // path key -> {entries, loading, error, expanded}
  fileExpanded: {}, // path key -> true when that folder is expanded in the tree
  fileSelected: null, // {name, path, size, folder, parts} selected file for preview
  fileTransfers: [], // active and finished transfers, newest first
  fileDb: null, // IndexedDB handle for partial downloads
  fileDbReady: false, // true once the IndexedDB open has settled
  canUpload: null, // null unknown, true/false from tran 354 access bits
  canUploadAnywhere: null, // null unknown, true/false from tran 354
  filePreviewObjUrl: null, // blob URL of the current preview, null when none
  fileListInFlight: null, // path key of the in-flight tran 200, null when none
  proxyAttempt: false, // true when the current connect attempt goes through the proxy relay
  connectUrl: null, // override URL for this connect attempt (the proxy URL on a retry), null means use server.wsUrl
  activeWsUrl: null, // control URL actually in use for this connection, used to derive the /htxf URL for the banner
  iconIndex: [], // parsed ik0ns.csv rows
  iconPage: 0,
  iconQuery: "",
  iconColor: ""
};

// Floating window bookkeeping, separate from connection state.
var winMgr = {
  wins: {}, // id -> fwin element
  topZ: 30,
  drag: null, // {fwin, dx, dy, layer}
  built: false
};

function $(id) { return document.getElementById(id); }
function escHtml(s) {
  return s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}
function nowTime() {
  var d = new Date();
  function p(n) { return (n < 10 ? "0" : "") + n; }
  return p(d.getHours()) + ":" + p(d.getMinutes());
}

// Names and chat text on the wire can be UTF-8 (browser clients) or
// MacRoman (classic clients and account nicknames set long ago). Syko's
// account nickname "°syko™" arrives as MacRoman bytes 0xA1 + "syko" +
// 0xAA, which UTF-8 decodes as a replacement character at each end.
// decodeWire tries UTF-8 first and, when the result carries any
// replacement character, re-decodes the raw bytes as MacRoman, so the
// ring and the TM come through instead of being stripped out.
function decodeWire(b) {
  var s = dec.decode(b);
  if (s.indexOf("\uFFFD") !== -1 && macDec) s = macDec.decode(b);
  return s;
}

// Send side: encode display text as MacRoman when every character fits
// in MacRoman, so classic clients and Navigator (which read MacRoman)
// show it correctly, and the web client reads it back through the
// decodeWire fallback. When a character is outside MacRoman (emoji and
// other Unicode), fall back to UTF-8 for the whole string, which the
// web client reads correctly and MacRoman-only clients cannot. The
// MacRoman table is built at runtime by decoding each high byte, so it
// always matches the decoder above. Login names and passwords keep
// UTF-8 (enc.encode) because the server hashes the obfuscated password
// bytes; only the display nickname and chat text use encodeWire.
var macEncodeMap = null;
function getMacEncodeMap() {
  if (macEncodeMap) return macEncodeMap;
  macEncodeMap = {};
  if (!macDec) return macEncodeMap;
  for (var b = 0x80; b <= 0xFF; b++) {
    var ch = macDec.decode(new Uint8Array([b]));
    if (ch && ch !== "\uFFFD" && !(ch in macEncodeMap)) macEncodeMap[ch] = b;
  }
  return macEncodeMap;
}

function encodeWire(s) {
  var map = getMacEncodeMap();
  var out = new Uint8Array(s.length);
  for (var i = 0; i < s.length; i++) {
    var code = s.charCodeAt(i);
    if (code < 0x80) { out[i] = code; continue; }
    var ch = s[i];
    if (ch in map) { out[i] = map[ch]; continue; }
    return enc.encode(s);
  }
  return out;
}

// Strip any replacement characters left at the ends (genuinely stray
// bytes) and trim, so the name shows clean.
function cleanName(s) {
  return s.replace(/^�+|�+$/g, "").trim();
}

function setStatusDot(mode, title) {
  var dot = $("statusDot");
  dot.className = "status-dot" + (mode ? " " + mode : "");
  dot.title = title || "";
}

function setServerDisplayName(name) {
  $("serverName").textContent = name;
  var head = $("sectionsHead");
  if (head) head.textContent = name;
}

// ---- notifications bell ----

function notify(kind, text) {
  state.notifs.unshift({ time: nowTime(), kind: kind, text: text });
  if (state.notifs.length > 50) state.notifs.length = 50;
  state.unread++;
  renderNotifs();
}

function renderNotifs() {
  var list = $("notifList");
  list.innerHTML = "";
  if (!state.notifs.length) {
    var empty = document.createElement("div");
    empty.className = "bell-empty";
    empty.textContent = "No notifications yet.";
    list.appendChild(empty);
  } else {
    state.notifs.forEach(function (n) {
      var row = document.createElement("div");
      row.className = "notif";
      var dot = document.createElement("span");
      dot.className = "dot " + n.kind;
      var text = document.createElement("span");
      text.className = "ntext";
      text.textContent = n.text;
      var time = document.createElement("span");
      time.className = "ntime";
      time.textContent = n.time;
      row.appendChild(dot);
      row.appendChild(text);
      row.appendChild(time);
      list.appendChild(row);
    });
  }
  var badge = $("bellBadge");
  badge.textContent = String(state.unread > 99 ? "99+" : state.unread);
  badge.classList.toggle("show", state.unread > 0);
}

function toggleBell() {
  var panel = $("bellPanel");
  var opening = !panel.classList.contains("show");
  closeMenu();
  closeSearch();
  panel.classList.toggle("show", opening);
  if (opening) {
    state.unread = 0;
    renderNotifs();
  }
}

function closeBell() {
  $("bellPanel").classList.remove("show");
}

// ---- hamburger menu: skins and view ----

function toggleMenu() {
  var panel = $("menuPanel");
  var opening = !panel.classList.contains("show");
  closeMenu();
  closeBell();
  closeSearch();
  if (opening) panel.classList.add("show");
}

function closeMenu() {
  $("menuPanel").classList.remove("show");
}

function updateMenuChecks() {
  document.querySelectorAll("#menuPanel .menu-item[data-skin]").forEach(function (el) {
    el.querySelector(".check").textContent = el.dataset.skin === state.skin ? "\u2713" : "";
  });
  document.querySelectorAll("#menuPanel .menu-item[data-view]").forEach(function (el) {
    el.querySelector(".check").textContent = el.dataset.view === state.view ? "\u2713" : "";
  });
}

function applySkin(name) {
  if (SKINS.indexOf(name) === -1) name = "modern";
  state.skin = name;
  document.body.classList.remove("skin-modern", "skin-classic", "skin-kdx", "skin-carracho");
  document.body.classList.add("skin-" + name);
  // KDX swaps the topbar mark for the orange bowtie. Carracho hides the
  // image and shows the orange CARRACHO wordmark, handled in CSS.
  var img = document.querySelector(".topbar img.hmark");
  if (img) img.src = name === "kdx" ? "kdx.png" : "h.png";
  try { localStorage.setItem("hl_skin", name); } catch (e) {}
  updateMenuChecks();
}

function loadSkin() {
  var saved = null;
  try { saved = localStorage.getItem("hl_skin"); } catch (e) {}
  applySkin(saved || "modern");
}

// ---- chat log ----

function iconForName(name) {
  var found = null;
  state.users.forEach(function (u) {
    if (u.name === name) found = u;
  });
  return found ? found.icon : null;
}

function addChatMessage(speaker, text) {
  var log = $("chatLog");
  var row = document.createElement("div");
  var mid = ++state.chatMsgSeq;
  row.dataset.mid = String(mid);
  row.className = "chatmsg" + (speaker === state.nick ? " own" : "");
  var icon = iconForName(speaker);
  if (icon !== null) {
    var img = document.createElement("img");
    img.className = "avatar";
    img.src = "icons/" + icon + ".png";
    img.alt = "";
    img.onerror = function () { img.style.visibility = "hidden"; };
    row.appendChild(img);
  } else {
    var fb = document.createElement("span");
    fb.className = "avatar-fallback";
    fb.innerHTML = '<svg width="14" height="14" viewBox="0 0 14 14" fill="none" stroke="currentColor" stroke-width="1.4"><circle cx="7" cy="4.5" r="2.2"/><path d="M2.5 12c.6-2.5 2.4-3.8 4.5-3.8s3.9 1.3 4.5 3.8"/></svg>';
    row.appendChild(fb);
  }
  var body = document.createElement("div");
  body.className = "chatmsg-body";
  var head = document.createElement("div");
  head.className = "chatmsg-head";
  var name = document.createElement("span");
  name.className = "name";
  name.textContent = speaker;
  var time = document.createElement("span");
  time.className = "time";
  time.textContent = nowTime();
  head.appendChild(name);
  head.appendChild(time);
  var msg = document.createElement("div");
  msg.className = "chatmsg-text";
  msg.textContent = text;
  body.appendChild(head);
  body.appendChild(msg);
  row.appendChild(body);
  log.appendChild(row);
  state.chatIndex.push({ id: mid, speaker: speaker, text: text, el: row });
  while (state.chatIndex.length > 400) state.chatIndex.shift();
  while (log.children.length > 400) log.removeChild(log.firstChild);
  log.scrollTop = log.scrollHeight;
}

function addSysLine(text, cls) {
  var log = $("chatLog");
  var div = document.createElement("div");
  div.className = cls || "sysline";
  div.textContent = text;
  log.appendChild(div);
  while (log.children.length > 400) log.removeChild(log.firstChild);
  log.scrollTop = log.scrollHeight;
}

function flashEl(el) {
  el.classList.add("flash");
  setTimeout(function () { el.classList.remove("flash"); }, 2500);
}

// ---- wire helpers ----

function obfuscate(bytes) {
  var out = new Uint8Array(bytes.length);
  for (var i = 0; i < bytes.length; i++) out[i] = 255 - bytes[i];
  return out;
}

function field(id, data) {
  var out = new Uint8Array(4 + data.length);
  var dv = new DataView(out.buffer);
  dv.setUint16(0, id);
  dv.setUint16(2, data.length);
  out.set(data, 4);
  return out;
}

function u16(n) {
  var out = new Uint8Array(2);
  new DataView(out.buffer).setUint16(0, n);
  return out;
}

function makeTran(type, fields) {
  state.tid = (state.tid + 1) >>> 0;
  if (state.tid === 0) state.tid = 1;
  var flen = 0;
  for (var i = 0; i < fields.length; i++) flen += fields[i].length;
  var total = flen + 2;
  var out = new Uint8Array(22 + flen);
  var dv = new DataView(out.buffer);
  dv.setUint8(0, 0); // flags
  dv.setUint8(1, 0); // isReply
  dv.setUint16(2, type);
  dv.setUint32(4, state.tid);
  dv.setUint32(8, 0); // error
  dv.setUint32(12, total);
  dv.setUint32(16, total); // dataSize, same as total for single part
  dv.setUint16(20, fields.length);
  var off = 22;
  for (var j = 0; j < fields.length; j++) {
    out.set(fields[j], off);
    off += fields[j].length;
  }
  return out;
}

function sendTran(type, fields) {
  if (!state.ws || state.ws.readyState !== WebSocket.OPEN) return false;
  state.ws.send(makeTran(type, fields));
  return true;
}

// Pending file replies, keyed by transaction id. The Files section
// sends tran 200, 202, and 203 and matches each reply by tid, so
// several file requests can be in flight at once. A callback that
// never hears back is called with null after its timeout.
var filePendingReplies = {};

function sendFileTran(type, fields, onReply, timeoutMs) {
  if (!state.ws || state.ws.readyState !== WebSocket.OPEN) return false;
  state.ws.send(makeTran(type, fields));
  var tidSent = state.tid;
  if (onReply) {
    var timer = setTimeout(function () {
      if (filePendingReplies[tidSent]) {
        delete filePendingReplies[tidSent];
        onReply(null);
      }
    }, timeoutMs || 30000);
    filePendingReplies[tidSent] = function (tran) {
      clearTimeout(timer);
      onReply(tran);
    };
  }
  return true;
}

function concatBuf(a, b) {
  var out = new Uint8Array(a.length + b.length);
  out.set(a, 0);
  out.set(b, a.length);
  return out;
}

// Parse one transaction from the front of state.buf.
// Returns null when more bytes are needed.
function parseOneTran() {
  if (state.buf.length < 22) return null;
  var dv = new DataView(state.buf.buffer, state.buf.byteOffset, state.buf.byteLength);
  var total = dv.getUint32(12);
  var count = dv.getUint16(20);
  var need = 22 + (total > 2 ? total - 2 : 0);
  if (state.buf.length < need) return null;
  var type = dv.getUint16(2);
  var isReply = dv.getUint8(1);
  var tid = dv.getUint32(4);
  var err = dv.getUint32(8);
  var fields = new Map();
  var off = 22;
  var end = 22 + (total > 2 ? total - 2 : 0);
  for (var i = 0; i < count; i++) {
    if (off + 4 > end) break;
    var fid = dv.getUint16(off);
    var fsize = dv.getUint16(off + 2);
    off += 4;
    if (off + fsize > end) break;
    var data = state.buf.slice(off, off + fsize);
    if (!fields.has(fid)) fields.set(fid, []);
    fields.get(fid).push(data);
    off += fsize;
  }
  state.buf = state.buf.slice(need);
  return { isReply: isReply, type: type, tid: tid, err: err, fields: fields };
}

function firstField(tran, id) {
  var list = tran.fields.get(id);
  return list && list.length ? list[0] : null;
}

function parseUserEntry(data) {
  if (data.length < 8) return null;
  var dv = new DataView(data.buffer, data.byteOffset, data.byteLength);
  var uid = dv.getUint16(0);
  var icon = dv.getUint16(2);
  var nlen = dv.getUint16(6);
  var name = cleanName(decodeWire(data.slice(8, 8 + nlen)));
  if (!name) return null;
  return { id: uid, icon: icon, name: name };
}

// ---- user list ----

// Icon draw origin and name draw origin (OpenLine 1.9, CMyUserListView
// ItemDraw in HotlineViews.cp: nIconIndent 10, nNameIndent 36, name left
// aligned and vertically centered). Every icon draws at its NATURAL size,
// anchored at the fixed icon origin (row left edge, vertically centered).
// The name draws at the fixed name origin NAME_X (35px from the row left
// edge), vertically centered, the same for every user regardless of icon
// size. A wide icon extends past the name origin, so the name lands on
// top of it (name on icon). A small icon does not reach the name origin,
// so the name sits to its right. Icon 7053 JoKKi proves the origins: its
// glowing art text spans icon x=34 to 65, 32px wide and 9px tall (rows 6
// to 14), so the name at 35px lands on the glow. The name is
// Geneva 9 bold, the classic Hotline user list font (OpenLine 1.9
// kDefaultFont, size 9, bold: Geneva on Mac, MS Shell Dlg on Windows),
// embedded as the Geneva 9.1 web font by Kelsey Higham, at 19px at 1x,
// scaling with the zoom. Measured in the embedded Geneva 9.1 bold,
// JoKKi is 30px wide with an 8px cap height at 19px, so it fits inside
// the 32px by 9px glow with a 1px margin on each side. At 21px it was
// 32px wide but 10px tall, overflowing the glow vertically, so the size
// was dropped to 19px to fit on top of the glow. At 20px it was 31px
// wide, only a half pixel of margin, and at 18px it was 29px wide,
// smaller than needed, so 19px is the largest size that fits
// comfortably. The embedded font's J overhangs 1px left of the text
// origin, so the name origin is 35px and the ink starts at 34px,
// spanning x=34 to 63, sitting on the glow span x=34 to 65. The name
// gets a slight outline (see index.html .uname) so it stays readable on
// any icon behind it.
// The name origin scales with the zoom too, so the overlap check is
// just natural width over NAME_X: both the icon width and the name
// origin scale by the same factor, so zoom cancels out.
var NAME_X = 35;

function iconSize(id) {
  for (var i = 0; i < state.iconIndex.length; i++) {
    if (state.iconIndex[i].id === id) {
      return { width: state.iconIndex[i].width, height: state.iconIndex[i].height };
    }
  }
  return null; // unknown until the image loads
}

function renderUsers() {
  var list = $("userList");
  list.innerHTML = "";
  var users = Array.from(state.users.values()).sort(function (a, b) {
    return a.name.toLowerCase().localeCompare(b.name.toLowerCase());
  });
  $("usersTitle").textContent = "Online Users (" + users.length + ")";
  if (!users.length) {
    var empty = document.createElement("div");
    empty.className = "users-empty";
    empty.textContent = "Nobody here yet.";
    list.appendChild(empty);
    return;
  }
  users.forEach(function (u) {
    var row = document.createElement("div");
    row.className = "user-row";
    row.title = "Icon " + u.icon;
    row.dataset.uid = String(u.id);
    row.dataset.icon = String(u.icon);
    var size = iconSize(u.icon);
    if (size) {
      row.style.setProperty("--iw", size.width + "px");
      row.style.setProperty("--ih", size.height + "px");
      if (size.width > NAME_X) row.classList.add("has-banner");
    }
    // One icon element for every user, at natural size from the fixed
    // icon origin. The name sits at the fixed name origin (row padding),
    // so it never moves with the icon width.
    var ic = document.createElement("img");
    ic.className = "user-icon";
    ic.alt = "";
    ic.onerror = function () { ic.style.visibility = "hidden"; };
    ic.onload = function () {
      if (!row.isConnected) return;
      if (row.dataset.icon !== String(u.icon)) return;
      if (ic.naturalWidth && ic.naturalHeight) {
        row.style.setProperty("--iw", ic.naturalWidth + "px");
        row.style.setProperty("--ih", ic.naturalHeight + "px");
        if (ic.naturalWidth > NAME_X) row.classList.add("has-banner");
        else row.classList.remove("has-banner");
      }
    };
    ic.src = "icons/" + u.icon + ".png";
    row.appendChild(ic);
    var name = document.createElement("span");
    name.className = "uname";
    name.textContent = u.name;
    row.appendChild(name);
    list.appendChild(row);
  });
}

// ---- user list zoom: binary 1x / 2x toggle ----
// The bottom right bubble toggles between 1x (285px pane, standard
// layout) and 2x (552px pane, icons at twice natural size). The zoom
// factor drives the pane width, the icon size, and the row height
// through the --zoom CSS variable on the users pane. The name-on-icon
// layout is untouched by zoom: the name stays at the fixed name origin
// on top of the wide icon at both levels.
var ZOOM_MIN = 1;
var ZOOM_MAX = 2;
var ZOOM_KEY = "hl_users_zoom";

function clampZoom(z) {
  z = parseFloat(z);
  if (isNaN(z)) z = ZOOM_MIN;
  return z >= 1.5 ? ZOOM_MAX : ZOOM_MIN;
}

function zoomLabel(z) {
  return z + "x";
}

function zoomLabel(z) {
  return (Math.round(z * 100) / 100) + "x";
}

// Floating users window width for a zoom level: 289px at 1x, 556px at
// 2x. That is the fitted pane width (285px at 1x, 552px at 2x) plus the
// 4px of floating window border.
function usersWinWidth(z) {
  return Math.round(289 + 267 * (z - 1));
}

function applyUsersZoom(z) {
  z = clampZoom(z);
  state.usersZoom = z;
  $("usersPane").style.setProperty("--zoom", String(z));
  var label = $("zoomFabLabel");
  if (label) label.textContent = zoomLabel(z);
  try { localStorage.setItem(ZOOM_KEY, String(z)); } catch (e) {}
  // In windowed mode the floating users window widens the same way.
  var fwin = winMgr.wins.users;
  if (fwin) {
    var layer = $("winLayer");
    var lw = (layer && layer.clientWidth) || window.innerWidth;
    var w = Math.min(usersWinWidth(z), lw - 32);
    fwin.style.width = Math.max(240, w) + "px";
    saveWinGeom();
  }
}

function loadUsersZoom() {
  var saved = null;
  try { saved = localStorage.getItem(ZOOM_KEY); } catch (e) {}
  if (saved === null) {
    // Migrate the old Standard / Wide 2x toggle: Wide 2x becomes 2x.
    try {
      var old = localStorage.getItem("hl_users_view");
      if (old === "wide2x") saved = "2";
      localStorage.removeItem("hl_users_view");
    } catch (e) {}
  }
  applyUsersZoom(saved === null ? ZOOM_MIN : parseFloat(saved));
}

// The bottom me panel is gone (it duplicated your own row in the user
// list). The only identity UI left in the users pane is the change
// nickname/icon button in the header, which only makes sense while
// logged in, so keep it disabled until then. Your own row in the user
// list already shows your icon and name.
function updateIdentityBtn() {
  var editBtn = $("changeIdentityBtn");
  if (editBtn) editBtn.disabled = !state.nick;
}

// Login preview: the selected icon with the nickname on top, at user
// list scale, so the user sees how they will look before connecting.
// Updates live from the nickname input and from state.icon.
function updateLoginPreview() {
  var row = $("loginPreviewRow");
  var icon = $("loginPreviewIcon");
  if (!row || !icon) return;
  var nick = $("nickInput").value.trim();
  $("loginPreviewName").textContent = nick || "Guest";
  var size = iconSize(state.icon);
  if (size) {
    row.style.setProperty("--iw", size.width + "px");
    row.style.setProperty("--ih", size.height + "px");
    row.classList.toggle("has-banner", size.width > NAME_X);
  }
  icon.onerror = function () { icon.style.visibility = "hidden"; };
  icon.onload = function () {
    if (!row.isConnected) return;
    icon.style.visibility = "";
    if (icon.naturalWidth && icon.naturalHeight) {
      row.style.setProperty("--iw", icon.naturalWidth + "px");
      row.style.setProperty("--ih", icon.naturalHeight + "px");
      row.classList.toggle("has-banner", icon.naturalWidth > NAME_X);
    }
  };
  icon.src = "icons/" + state.icon + ".png";
}

// ---- sections ----

function setActiveSection(name) {
  state.section = name;
  document.querySelectorAll(".section").forEach(function (b) {
    b.classList.toggle("active", b.dataset.section === name);
  });
  document.querySelectorAll(".bottomnav button").forEach(function (b) {
    b.classList.toggle("active", b.dataset.section === name);
  });
  var t = SECTION_TITLES[name];
  if (t) {
    $("contentTitle").textContent = t[0];
    $("contentDesc").textContent = t[1];
  }
}

function selectSection(name) {
  setActiveSection(name);
  ["chat", "news", "board", "files", "servers"].forEach(function (n) {
    $("view-" + n).classList.toggle("hidden", n !== name);
  });
  if (name === "chat") {
    var log = $("chatLog");
    log.scrollTop = log.scrollHeight;
    if (state.phase === "chat") $("msgInput").focus();
  }
}

// In windowed mode a section click opens that section's floating window
// instead of switching the docked view.
function onSectionClick(name) {
  if (name === "servers") fetchDirectory(false);
  if (name === "files") ensureFilesLoaded();
  if (state.view === "windowed") {
    setActiveSection(name);
    openWindow(name);
  } else {
    selectSection(name);
  }
}

// ---- universal search ----

function closeSearch() {
  $("searchPanel").classList.remove("show");
}

function scheduleSearch() {
  if (state.searchTimer) clearTimeout(state.searchTimer);
  state.searchTimer = setTimeout(runSearch, 150);
}

function runSearch() {
  var raw = $("searchInput").value.trim();
  var q = raw.toLowerCase();
  var panel = $("searchPanel");
  panel.innerHTML = "";
  if (!q) { panel.classList.remove("show"); return; }
  var groups = [];
  var chatHits = state.chatIndex.filter(function (m) {
    return m.speaker.toLowerCase().indexOf(q) !== -1 || m.text.toLowerCase().indexOf(q) !== -1;
  }).slice(-5).reverse();
  if (chatHits.length) groups.push({ kind: "Chat", items: chatHits });
  var userHits = Array.from(state.users.values()).filter(function (u) {
    return u.name.toLowerCase().indexOf(q) !== -1;
  }).slice(0, 5);
  if (userHits.length) groups.push({ kind: "Users", items: userHits });
  var serverHits = searchServers(q);
  if (serverHits.length) groups.push({ kind: "Servers", items: serverHits });
  // News, board, and files have no loaded content yet, so these stay
  // empty. They are searched the same way once those views load items.
  var newsHits = state.newsItems.filter(function (it) {
    return (it.title + " " + it.text).toLowerCase().indexOf(q) !== -1;
  }).slice(0, 5);
  if (newsHits.length) groups.push({ kind: "News", items: newsHits });
  var boardHits = state.boardItems.filter(function (it) {
    return (it.title + " " + it.text).toLowerCase().indexOf(q) !== -1;
  }).slice(0, 5);
  if (boardHits.length) groups.push({ kind: "Board", items: boardHits });
  var fileHits = state.fileItems.filter(function (it) {
    return it.name.toLowerCase().indexOf(q) !== -1;
  }).slice(0, 5);
  if (fileHits.length) groups.push({ kind: "Files", items: fileHits });

  if (!groups.length) {
    var empty = document.createElement("div");
    empty.className = "search-empty";
    empty.textContent = "No matches for \"" + raw + "\".";
    panel.appendChild(empty);
  } else {
    groups.forEach(function (g) {
      var head = document.createElement("div");
      head.className = "search-group-head";
      head.textContent = g.kind;
      panel.appendChild(head);
      g.items.forEach(function (it) {
        var b = document.createElement("button");
        b.type = "button";
        b.className = "search-result";
        if (g.kind === "Chat") {
          var nm = document.createElement("span");
          nm.className = "s-name";
          nm.textContent = it.speaker + ": ";
          var tx = document.createElement("span");
          tx.className = "s-text";
          tx.textContent = it.text.length > 90 ? it.text.slice(0, 90) + "..." : it.text;
          b.appendChild(nm);
          b.appendChild(tx);
          b.addEventListener("click", function () { jumpToChat(it.id); });
        } else if (g.kind === "Users") {
          var un = document.createElement("span");
          un.className = "s-name";
          un.textContent = it.name;
          var ui = document.createElement("span");
          ui.className = "s-text";
          ui.textContent = "  Icon " + it.icon;
          b.appendChild(un);
          b.appendChild(ui);
          b.addEventListener("click", function () { jumpToUser(it.id); });
        } else if (g.kind === "Servers") {
          var sn = document.createElement("span");
          sn.className = "s-name";
          sn.textContent = it.srv.name;
          var sa = document.createElement("span");
          sa.className = "s-text";
          sa.textContent = "  " + it.srv.address + ":" + it.srv.port;
          b.appendChild(sn);
          b.appendChild(sa);
          b.addEventListener("click", function () { jumpToServer(it); });
        } else {
          var tn = document.createElement("span");
          tn.className = "s-name";
          tn.textContent = it.title || it.name;
          b.appendChild(tn);
          b.addEventListener("click", function () { jumpToSection(g.kind.toLowerCase()); });
        }
        panel.appendChild(b);
      });
    });
  }
  panel.classList.add("show");
}

function jumpToSection(name) {
  closeSearch();
  onSectionClick(name);
}

function jumpToChat(mid) {
  closeSearch();
  if (state.view === "windowed") openWindow("chat");
  else selectSection("chat");
  var found = null;
  for (var i = 0; i < state.chatIndex.length; i++) {
    if (state.chatIndex[i].id === mid) { found = state.chatIndex[i]; break; }
  }
  if (found && found.el && found.el.isConnected) {
    found.el.scrollIntoView({ block: "center" });
    flashEl(found.el);
  }
}

function jumpToUser(uid) {
  closeSearch();
  if (state.view === "windowed") {
    openWindow("users");
  } else if (window.innerWidth <= 640) {
    $("usersPane").classList.add("open");
  }
  var row = document.querySelector('.user-row[data-uid="' + uid + '"]');
  if (row) {
    row.scrollIntoView({ block: "nearest" });
    flashEl(row);
  }
}

// Search the servers section: bookmarks first, then recents, then the
// deduplicated Directory. A server that appears in more than one
// group is returned once, as its bookmark or recent entry. Matches by
// name, address, and description. A selected result switches to that
// server; a Directory result connects without becoming a bookmark.
function searchServers(q) {
  // The Directory is only fetched when the Servers view opens, so a
  // search before that has nothing to fetch from. Kick off a fetch
  // now (it is a no-op while one is already running or the data is
  // fresh) so the next search has directory results too.
  fetchDirectory(false);
  var seen = {};
  var out = [];
  function consider(srv, isDir) {
    if (!serverMatches(srv, q)) return;
    var key = serverNormKey(srv);
    if (seen[key]) return;
    seen[key] = true;
    out.push({ srv: srv, isDir: isDir });
  }
  state.servers.forEach(function (s) { consider(s, false); });
  state.recents.forEach(function (s) { consider(s, false); });
  if (state.directory && state.directory.servers) {
    var deduped = state.directoryDedup ? state.directoryDedup.servers : dedupeDirectory(state.directory.servers).servers;
    deduped.forEach(function (s) { consider(s, true); });
  }
  return out.slice(0, 5);
}

function jumpToServer(hit) {
  closeSearch();
  var srv = hit.isDir ? serverFromDirectory(hit.srv) : hit.srv;
  switchServer(srv);
}

// ---- servers and multi-server support ----

function isDefaultHost(address) {
  return address === DEFAULT_SERVER.address || address === DEFAULT_SERVER_IP;
}

function wsUrlFor(address) {
  if (isDefaultHost(address)) return DEFAULT_SERVER.wsUrl;
  return "wss://" + address + "/hub/";
}

// The proxy relay URL for a server that has no web relay of its own.
// The proxy dials the server's classic port. The port parameter is
// always the server's classic port (5500); the proxy dials port plus
// 1 for transfers. The proxy is off by default, and when off it
// refuses the connection, so the client falls through to the notice.
function proxyUrlFor(server) {
  return "wss://hl.htln.fyi/proxy/trtp?host=" + encodeURIComponent(server.address) + "&port=" + server.port;
}

function serverKey(s) {
  return s.address + ":" + s.port;
}

function isCurrentServer(s) {
  return !!state.server && serverKey(s) === serverKey(state.server);
}

function loadServers() {
  var list = [DEFAULT_SERVER];
  try {
    var raw = localStorage.getItem("hl_servers");
    if (raw) {
      var saved = JSON.parse(raw);
      if (Array.isArray(saved) && saved.length) {
        var cleaned = saved.filter(function (s) {
          return s && s.address && s.port;
        }).map(function (s) {
          return {
            name: s.name || s.address,
            address: s.address,
            port: s.port,
            wsUrl: isDefaultHost(s.address) ? DEFAULT_SERVER.wsUrl : (s.wsUrl || wsUrlFor(s.address)),
            isDefault: !!s.isDefault
          };
        });
        if (cleaned.length) list = cleaned;
      }
    }
  } catch (e) {}
  var hasDefault = list.some(function (s) { return s.isDefault; });
  if (!hasDefault) list.unshift(DEFAULT_SERVER);
  state.servers = list;
  state.server = DEFAULT_SERVER;
}

function saveServers() {
  try { localStorage.setItem("hl_servers", JSON.stringify(state.servers)); } catch (e) {}
}

function addServer(name, address, port) {
  // The default server by IP is the default server. Do not make a
  // duplicate entry for it; return the default instead.
  if (isDefaultHost(address) && port === DEFAULT_SERVER.port) return DEFAULT_SERVER;
  var srv = {
    name: name || address,
    address: address,
    port: port,
    wsUrl: wsUrlFor(address),
    isDefault: false
  };
  var existing = null;
  state.servers.forEach(function (s) {
    if (serverKey(s) === serverKey(srv)) existing = s;
  });
  if (existing) return existing;
  state.servers.push(srv);
  saveServers();
  renderServers();
  return srv;
}

function serverFromDirectory(dirSrv) {
  // A Directory server is not a bookmark. Build the server object
  // (the default server by IP maps to the default server) without
  // saving it; connecting records it in Recents, and the star
  // bookmarks it. The old version added it to the saved servers
  // list, which made every Directory click a permanent bookmark.
  if (isDefaultHost(dirSrv.address) && dirSrv.port === DEFAULT_SERVER.port) return DEFAULT_SERVER;
  return {
    name: dirSrv.name || dirSrv.address,
    address: dirSrv.address,
    port: dirSrv.port,
    wsUrl: wsUrlFor(dirSrv.address),
    isDefault: false
  };
}

// Identity for dedup across groups: the default server by hostname
// and by IP is the same server, so it gets one key. Everything else
// is address and port, lowercased.
function serverNormKey(s) {
  if (isDefaultHost(s.address) && s.port === DEFAULT_SERVER.port) return "default";
  return (s.address || "").toLowerCase() + ":" + s.port;
}

// The Servers filter and the server search match by name, address,
// and description.
function serverMatches(srv, q) {
  if (!q) return true;
  return ((srv.name || "") + " " + (srv.address || "") + " " + (srv.description || "")).toLowerCase().indexOf(q) !== -1;
}

// ---- bookmarks ----
// The saved hl_servers list IS the bookmarks. A server is bookmarked
// when it is in that list. The default server is always bookmarked.

function isBookmarked(srv) {
  return state.servers.some(function (s) { return serverKey(s) === serverKey(srv); });
}

function toggleBookmark(srv) {
  if (srv.isDefault) return;
  if (isBookmarked(srv)) {
    // Unbookmarking does not disconnect. If the server was connected
    // to, it is already in Recents and shows up there instead.
    state.servers = state.servers.filter(function (s) {
      return serverKey(s) !== serverKey(srv);
    });
    saveServers();
  } else {
    state.servers.push({
      name: srv.name,
      address: srv.address,
      port: srv.port,
      wsUrl: srv.wsUrl || wsUrlFor(srv.address),
      isDefault: false
    });
    saveServers();
  }
  renderServers();
}

// ---- recent servers ----
// Servers connected to successfully, most recent first, capped at
// 10. A bookmarked server is not shown here; it lives in Bookmarks.

var RECENT_KEY = "hl_recent_servers";
var RECENT_MAX = 10;

function loadRecents() {
  var list = [];
  try {
    var raw = localStorage.getItem(RECENT_KEY);
    if (raw) {
      var saved = JSON.parse(raw);
      if (Array.isArray(saved)) {
        list = saved.filter(function (s) {
          return s && s.address && s.port;
        }).map(function (s) {
          return {
            name: s.name || s.address,
            address: s.address,
            port: s.port,
            wsUrl: isDefaultHost(s.address) ? DEFAULT_SERVER.wsUrl : (s.wsUrl || wsUrlFor(s.address)),
            isDefault: !!s.isDefault
          };
        });
      }
    }
  } catch (e) {}
  state.recents = list;
}

function saveRecents() {
  try { localStorage.setItem(RECENT_KEY, JSON.stringify(state.recents)); } catch (e) {}
}

function recordRecent(srv) {
  if (!srv || srv.isDefault) return;
  state.recents = state.recents.filter(function (s) {
    return serverKey(s) !== serverKey(srv);
  });
  state.recents.unshift({
    name: srv.name,
    address: srv.address,
    port: srv.port,
    wsUrl: srv.wsUrl,
    isDefault: false
  });
  if (state.recents.length > RECENT_MAX) state.recents.length = RECENT_MAX;
  saveRecents();
  renderServers();
}

function removeRecent(srv) {
  state.recents = state.recents.filter(function (s) {
    return serverKey(s) !== serverKey(srv);
  });
  saveRecents();
  renderServers();
}

// A server is already placed above the Directory when it is the
// default server, a bookmark, or a recent server.
function isPlacedAboveDirectory(srv) {
  if (isDefaultHost(srv.address) && srv.port === DEFAULT_SERVER.port) return true;
  if (isBookmarked(srv)) return true;
  return state.recents.some(function (r) { return serverKey(r) === serverKey(srv); });
}

// ---- directory dedup ----
// The tracker feed lists the same server more than once: once per
// tracker that knows it, or a tracker injecting the same server at
// many ports (on 2026-12-08 the feed listed "The Rusty Modem" 29
// times on one IP). The Directory shows each server once. Dedupe by
// IP first, then by name, keeping the best entry in each group:
// online first, then a user count present (a number; 0 still counts,
// higher is better), then a non-empty description. An entry with no
// user count, no description, and offline that duplicates another
// entry is a fake injected entry and drops, but a group of only such
// entries keeps its single best one, so a real server that is simply
// empty is not erased.

function dirScore(s) {
  var score = 0;
  if (s.online) score += 100000;
  if (typeof s.users === "number" && !isNaN(s.users)) score += 1000 + Math.min(Math.max(s.users, 0), 999);
  if (s.description && String(s.description).trim()) score += 10;
  return score;
}

function dedupeDirectory(servers) {
  var raw = servers.length;
  // Pass 1: group by IP address, ignoring port. A second entry on
  // the same IP is the same machine.
  var byIp = {};
  var ipOrder = [];
  servers.forEach(function (s, i) {
    var ip = (s.address || "").trim().toLowerCase();
    var key = ip ? "ip:" + ip : "unique:" + i;
    if (!byIp[key]) { byIp[key] = []; ipOrder.push(key); }
    byIp[key].push(s);
  });
  var kept = [];
  ipOrder.forEach(function (key) {
    var group = byIp[key];
    var best = group[0];
    for (var i = 1; i < group.length; i++) {
      if (dirScore(group[i]) > dirScore(best)) best = group[i];
    }
    kept.push(best);
  });
  // Pass 2: group by name, case-insensitive, and keep the best.
  var byName = {};
  var nameOrder = [];
  kept.forEach(function (s, i) {
    var nm = (s.name || "").trim().toLowerCase();
    var key = nm ? "name:" + nm : "unique:" + i;
    if (!byName[key]) { byName[key] = []; nameOrder.push(key); }
    byName[key].push(s);
  });
  var out = [];
  nameOrder.forEach(function (key) {
    var group = byName[key];
    var best = group[0];
    for (var i = 1; i < group.length; i++) {
      if (dirScore(group[i]) > dirScore(best)) best = group[i];
    }
    out.push(best);
  });
  return { raw: raw, kept: out.length, servers: out };
}

function removeServer(srv) {
  if (srv.isDefault) return;
  if (isCurrentServer(srv)) switchServer(DEFAULT_SERVER);
  state.servers = state.servers.filter(function (s) {
    return serverKey(s) !== serverKey(srv);
  });
  saveServers();
  renderServers();
}

function bookmarkStarBtn(srv) {
  var star = document.createElement("button");
  star.type = "button";
  var on = isBookmarked(srv);
  star.className = "server-bookmark" + (on ? " on" : "");
  star.textContent = on ? "\u2605" : "\u2606";
  if (srv.isDefault) {
    star.disabled = true;
    star.title = "The default server is always bookmarked";
  } else {
    star.title = on ? "Remove bookmark" : "Bookmark this server";
    star.setAttribute("aria-label", (on ? "Remove bookmark for " : "Bookmark ") + srv.name);
    star.addEventListener("click", function (e) {
      e.stopPropagation();
      toggleBookmark(srv);
    });
  }
  return star;
}

// A bookmark or recent row: star, name and address, Current badge,
// and a remove button (bookmarks use removeServer, recents use
// removeRecent). The default server has no remove button.
function buildServerRow(srv, removeFn) {
  var wrap = document.createElement("div");
  wrap.className = "server-row-wrap";
  wrap.appendChild(bookmarkStarBtn(srv));
  var row = document.createElement("button");
  row.type = "button";
  row.className = "server-row" + (isCurrentServer(srv) ? " current" : "");
  var info = document.createElement("span");
  info.className = "server-info";
  var name = document.createElement("span");
  name.className = "server-row-name";
  name.textContent = srv.name;
  if (isCurrentServer(srv)) {
    var badge = document.createElement("span");
    badge.className = "server-badge";
    badge.textContent = "Current";
    name.appendChild(badge);
  }
  var addr = document.createElement("span");
  addr.className = "server-row-addr";
  addr.textContent = srv.address + ":" + srv.port;
  info.appendChild(name);
  info.appendChild(addr);
  row.appendChild(info);
  row.addEventListener("click", function () { switchServer(srv); });
  wrap.appendChild(row);
  if (removeFn && !srv.isDefault) {
    var rem = document.createElement("button");
    rem.type = "button";
    rem.className = "server-remove";
    rem.textContent = "\u00d7";
    rem.title = "Remove this server";
    rem.setAttribute("aria-label", "Remove " + srv.name);
    rem.addEventListener("click", function (e) {
      e.stopPropagation();
      removeFn(srv);
    });
    wrap.appendChild(rem);
  }
  return wrap;
}

// A Directory row: star, name and address, user count, offline tag,
// Current badge, and description. Clicking connects without making
// a bookmark; the connect records it in Recents.
function buildDirRow(srv) {
  var wrap = document.createElement("div");
  wrap.className = "dir-row-wrap";
  wrap.appendChild(bookmarkStarBtn(srv));
  var row = document.createElement("button");
  row.type = "button";
  var isCur = state.server && srv.address === state.server.address && srv.port === state.server.port;
  row.className = "dir-row" + (isCur ? " current" : "") + (srv.online ? "" : " offline");
  var top = document.createElement("span");
  top.className = "dir-row-top";
  var name = document.createElement("span");
  name.className = "dir-row-name";
  name.textContent = srv.name || srv.address;
  var addr = document.createElement("span");
  addr.className = "dir-row-addr";
  addr.textContent = srv.address + ":" + srv.port;
  top.appendChild(name);
  top.appendChild(addr);
  if (!srv.online) {
    var off = document.createElement("span");
    off.className = "dir-offline-tag";
    off.textContent = "Offline";
    top.appendChild(off);
  }
  if (isCur) {
    var cur = document.createElement("span");
    cur.className = "server-badge";
    cur.textContent = "Current";
    top.appendChild(cur);
  }
  var users = document.createElement("span");
  users.className = "dir-users";
  users.textContent = (srv.users || 0) + " user" + ((srv.users || 0) === 1 ? "" : "s");
  top.appendChild(users);
  row.appendChild(top);
  if (srv.description) {
    var desc = document.createElement("span");
    desc.className = "dir-desc";
    desc.textContent = srv.description;
    row.appendChild(desc);
  }
  row.addEventListener("click", function () {
    switchServer(serverFromDirectory(srv));
  });
  wrap.appendChild(row);
  return wrap;
}

// The Servers view, three groups in order: Bookmarks, Recent
// servers, Directory. The filter box at the top of the view filters
// all three groups by name, address, and description.
function renderServers() {
  var q = $("dirFilter") ? $("dirFilter").value.trim().toLowerCase() : "";
  // Bookmarks: the saved hl_servers list.
  var bmList = $("bookmarkList");
  bmList.innerHTML = "";
  var bmShown = 0;
  state.servers.forEach(function (srv) {
    if (!serverMatches(srv, q)) return;
    bmShown++;
    bmList.appendChild(buildServerRow(srv, removeServer));
  });
  var bmEmpty = $("bookmarkEmpty");
  bmEmpty.style.display = bmShown ? "none" : "";
  bmEmpty.textContent = q ? "No bookmarked servers match that filter." : "No bookmarks yet. Star a server below to keep it here.";
  // Recent servers: most recent first, not bookmarked.
  var rcList = $("recentList");
  rcList.innerHTML = "";
  var rcShown = 0;
  state.recents.forEach(function (srv) {
    if (isBookmarked(srv)) return;
    if (!serverMatches(srv, q)) return;
    rcShown++;
    rcList.appendChild(buildServerRow(srv, removeRecent));
  });
  var rcEmpty = $("recentEmpty");
  rcEmpty.style.display = rcShown ? "none" : "";
  rcEmpty.textContent = q ? "No recent servers match that filter." : "No recent servers yet. Servers you connect to will show up here.";
  // Directory: deduplicated tracker feed, minus servers that already
  // have a home above.
  renderDirectoryGroup(q);
}

function renderDirectoryGroup(q) {
  var list = $("dirList");
  list.innerHTML = "";
  var note = $("dirDedupNote");
  if (!state.directory || !state.directory.servers) {
    var empty = document.createElement("div");
    empty.className = "dir-empty";
    empty.textContent = state.directoryLoading ? "Loading the directory..." : "No directory data yet.";
    list.appendChild(empty);
    if (note) note.textContent = "";
    return;
  }
  var deduped = dedupeDirectory(state.directory.servers);
  state.directoryDedup = deduped;
  var servers = deduped.servers.slice();
  servers.sort(function (a, b) {
    var ao = a.online ? 0 : 1, bo = b.online ? 0 : 1;
    if (ao !== bo) return ao - bo;
    var du = (b.users || 0) - (a.users || 0);
    if (du) return du;
    return (a.name || "").toLowerCase().localeCompare((b.name || "").toLowerCase());
  });
  servers = servers.filter(function (s) {
    return !isPlacedAboveDirectory(s);
  });
  if (q) {
    servers = servers.filter(function (s) { return serverMatches(s, q); });
  }
  if (state.directory.updated) {
    var d = new Date(state.directory.updated);
    $("dirUpdated").textContent = "Updated " + (isNaN(d.getTime()) ? state.directory.updated : d.toLocaleString());
  }
  if (note) note.textContent = "Directory: " + deduped.raw + " tracker entries, " + deduped.kept + " after dedup.";
  if (!servers.length) {
    var none = document.createElement("div");
    none.className = "dir-empty";
    none.textContent = q ? "No servers match that filter." : "No servers listed.";
    list.appendChild(none);
    return;
  }
  servers.forEach(function (srv) {
    list.appendChild(buildDirRow(srv));
  });
}

function handleAddServer() {
  var addrRaw = $("addServerAddr").value.trim();
  var nameRaw = $("addServerName").value.trim();
  var err = $("addServerErr");
  err.textContent = "";
  if (!addrRaw) { err.textContent = "Enter an address."; return; }
  var host = addrRaw, port = 5500;
  var colon = addrRaw.lastIndexOf(":");
  if (colon > 0) {
    host = addrRaw.slice(0, colon);
    var p = parseInt(addrRaw.slice(colon + 1), 10);
    if (!isNaN(p) && p > 0 && p <= 65535) port = p;
    else { err.textContent = "That port does not look right. Use host or host:port."; return; }
  }
  if (!host) { err.textContent = "Enter an address."; return; }
  var srv = addServer(nameRaw, host, port);
  $("addServerAddr").value = "";
  $("addServerName").value = "";
  switchServer(srv);
}

function showRelayNotice(server) {
  var tried = server.wsUrl;
  if (state.proxyAttempt) tried += " and the proxy relay at " + proxyUrlFor(server);
  var n = $("serverNotice");
  n.textContent = "Could not connect to " + server.name + " (" + server.address + ":" + server.port + "). This server has no web relay to connect through (tried " + tried + "). Pick " + DEFAULT_SERVER.name + " in the Servers list to keep chatting.";
  n.style.display = "block";
  addSysLine("Could not connect to " + server.name + ". No web relay at " + tried + ".");
  notify("conn", "Could not connect to " + server.name + ". No web relay.");
  onSectionClick("servers");
}

// ---- server banner (top of the middle column, above all sections), via the Hotline protocol ----
// The server announces its banner in reply to tran 121 (agreement
// accepted), with tran 122, field 152 holding the type code ("JPEG" or
// "GIFf"). The client asks for it with tran 212. The reply carries
// field 107 (ref num) and field 108 (transfer size). The banner bytes
// then arrive over a data connection to the relay /htxf endpoint, as
// raw image bytes, exactly transferSize long. Mobius writes the banner
// with no FILP wrapper (server.go, BannerDownload case). The FILP
// wrapper only applies to file downloads. No HTTP fetch of the banner
// is used anywhere.
// A failed load hides it quietly, never a broken image.
function htxfUrlFor(server) {
  // Derive the data URL from the control URL actually in use for
  // this connection, so a proxied connection downloads its banner
  // through the proxy too. The proxy form keeps its query string.
  var wsUrl = state.activeWsUrl || ((server && server.wsUrl) ? server.wsUrl : DEFAULT_SERVER.wsUrl);
  if (/\/proxy\/trtp\?/.test(wsUrl)) return wsUrl.replace(/\/proxy\/trtp\?/, "/proxy/htxf?");
  if (/\/trtp$/.test(wsUrl)) return wsUrl.replace(/\/trtp$/, "/htxf");
  if (/\/hub\/$/.test(wsUrl)) return wsUrl.replace(/\/hub\/$/, "/htxf");
  var addr = (server && server.address) ? server.address : DEFAULT_SERVER.address;
  return "wss://" + addr + "/htxf";
}

function clearBannerObjUrl() {
  if (state.bannerObjUrl) {
    try { URL.revokeObjectURL(state.bannerObjUrl); } catch (e) {}
    state.bannerObjUrl = null;
  }
}

function hideBanner() {
  var box = $("chatBanner"), img = $("chatBannerImg");
  if (img) img.removeAttribute("src");
  if (box) box.style.display = "none";
  clearBannerObjUrl();
}

function closeBannerData() {
  if (state.bannerDataTimer) { clearTimeout(state.bannerDataTimer); state.bannerDataTimer = null; }
  if (state.bannerDataWs) { try { state.bannerDataWs.close(); } catch (e) {} state.bannerDataWs = null; }
}

// Full banner clear: switching servers, or logging out.
function clearBanner() {
  state.bannerType = null;
  state.bannerTid = null;
  closeBannerData();
  hideBanner();
}

function requestBanner() {
  if (!state.bannerType || state.bannerTid !== null) return;
  if (!sendTran(212, [])) return;
  state.bannerTid = state.tid;
}

function handleBannerReply(tran) {
  if (tran.err !== 0) { hideBanner(); return; }
  var ref = firstField(tran, 107);
  var sz = firstField(tran, 108);
  if (!ref || ref.length !== 4 || !sz || sz.length !== 4) { hideBanner(); return; }
  var size = new DataView(sz.buffer, sz.byteOffset, 4).getUint32(0);
  if (!size || size > 262144) { hideBanner(); return; }
  downloadBanner(ref, size);
}

// The banner download is raw bytes, not a FILP object. Mobius writes
// exactly transferSize bytes of image data to the data connection for
// a banner download (server.go, BannerDownload case). The FILP wrapper
// only applies to file downloads. So the download is complete once
// size bytes have arrived.
function tryParseBanner(buf, size) {
  if (buf.length < size) return null;
  return buf.slice(0, size);
}

function showBannerBytes(bytes) {
  var box = $("chatBanner"), img = $("chatBannerImg");
  if (!box || !img) return;
  var mime = state.bannerType === "GIFf" ? "image/gif" : "image/jpeg";
  clearBannerObjUrl();
  var blob = new Blob([bytes], { type: mime });
  state.bannerObjUrl = URL.createObjectURL(blob);
  img.onerror = function () { hideBanner(); };
  img.onload = function () { box.style.display = ""; };
  img.src = state.bannerObjUrl;
}

function downloadBanner(refNum, size) {
  closeBannerData();
  var url = htxfUrlFor(state.server);
  var ws;
  try { ws = new WebSocket(url); } catch (e) { hideBanner(); return; }
  ws.binaryType = "arraybuffer";
  state.bannerDataWs = ws;
  var buf = new Uint8Array(0);
  var done = false;
  function finish(ok) {
    if (done) return;
    done = true;
    if (state.bannerDataTimer) { clearTimeout(state.bannerDataTimer); state.bannerDataTimer = null; }
    if (state.bannerDataWs === ws) state.bannerDataWs = null;
    try { ws.close(); } catch (e) {}
    if (!ok) hideBanner();
  }
  state.bannerDataTimer = setTimeout(function () { finish(false); }, 30000);
  ws.onopen = function () {
    // HTXF header: "HTXF" + ref num + transfer size + 4 zero bytes.
    var hdr = new Uint8Array(16);
    hdr.set(enc.encode("HTXF"), 0);
    hdr.set(refNum, 4);
    var dv = new DataView(hdr.buffer);
    dv.setUint32(8, size);
    try { ws.send(hdr); } catch (e) { finish(false); }
  };
  ws.onmessage = function (ev) {
    if (done) return;
    buf = concatBuf(buf, new Uint8Array(ev.data));
    var parsed = tryParseBanner(buf, size);
    if (parsed === null) return; // need more bytes
    showBannerBytes(parsed);
    finish(true);
  };
  ws.onerror = function () { finish(false); };
  ws.onclose = function () { finish(false); };
}

// ---- files: full directory support, tran 200 list, tran 202 download, tran 203 upload ----
// File list (tran 200) returns repeated field 200, FileNameWithInfo:
// type (4 bytes, "fldr" for folders), creator (4), file size (4,
// big-endian; for a folder it is the item count inside), reserved
// (4), name script (2), name size (2, big-endian), then the name.
// Download (tran 202) takes field 201 (name), field 202 (folder
// path), field 203 (resume data, optional), field 204 (transfer
// options, 2 means preview: raw bytes, no FILP wrapper). The reply
// carries field 107 (ref num), field 108 (transfer size), field 207
// (file size, which is the REMAINING bytes when resuming). The data
// connection then sends a FILP flattened file object (24-byte header,
// INFO fork, DATA fork header) followed by exactly the field 207
// bytes of file data. On a resumed download the DATA fork header
// still names the full file size, but only the remaining bytes are
// sent, so the byte count always comes from field 207, never from
// the DATA fork header (this matches the Go reference client).
// Upload (tran 203) takes field 201 (name), field 202 (folder path),
// field 108 (transfer size), field 204 (options, 2 asks the server
// for a resume offset when a partial .incomplete file exists). The
// reply carries field 107 (ref num) and, when resuming, field 203
// with the offset. The client then sends the FILP object and the
// remaining file bytes over /htxf.

var FILE_DB_NAME = "hl-files";
var FILE_DB_VERSION = 1;
var FILE_CHUNK_SIZE = 1048576; // 1 MiB chunks in IndexedDB
var FILE_PREVIEW_IMAGE_MAX = 16777216; // 16 MiB, biggest image to preview whole
var FILE_PREVIEW_TEXT_MAX = 524288; // 512 KiB, biggest text file to preview whole
var FILE_HASH_CHECK_MAX = 536870912; // 512 MiB, biggest file to SHA-256 check in browser
// Download auto-retry: a dropped /htxf data connection resumes itself
// instead of waiting for the user to press Resume. The relay shares
// the server's one new connection per 2 seconds per IP allowance, so
// a fresh /htxf dial right after a drop is often refused; each retry
// waits past that window. The budget resets on any forward progress,
// so only repeated drops with no new bytes stop the retries.
var DOWNLOAD_AUTO_RETRIES = 5;
var DOWNLOAD_RETRY_DELAYS_MS = [2500, 5000, 10000, 20000, 30000];
// The finish step (flush, read back, verify, save) must never hang
// silently at 100 percent: if it has not settled in this long, the
// transfer is marked interrupted and Resume re-runs the finish.
var FILE_FINISH_TIMEOUT_MS = 60000;

function filePathKey(path) {
  return (path || []).join("/");
}

function filePathLabel(path) {
  if (!path || !path.length) return "Files";
  return "Files / " + path.join(" / ");
}

// FilePath binary format (mobius hotline/files.go EncodeFilePath):
// 2-byte big-endian item count, then per item 2 zero bytes, 1 length
// byte, then the name bytes. Names are encoded with encodeWire, the
// same MacRoman-or-UTF-8 encoding the rest of the client uses, so a
// name round-trips through the server's decoder.
function encodeFilePath(items) {
  var parts = items.map(function (it) { return encodeWire(it); });
  var total = 2;
  parts.forEach(function (b) { total += 3 + b.length; });
  var out = new Uint8Array(total);
  var dv = new DataView(out.buffer);
  dv.setUint16(0, items.length);
  var off = 2;
  parts.forEach(function (b) {
    out[off++] = 0; out[off++] = 0; out[off++] = b.length;
    out.set(b, off); off += b.length;
  });
  return out;
}

// RFLT resume blob (mobius hotline/file_resume_data.go): "RFLT",
// version 1, 34 zero bytes, fork count 1, one fork entry "DATA" with
// the big-endian byte offset, then 8 zero bytes. 58 bytes total.
function buildRfltBlob(offset) {
  var out = new Uint8Array(58);
  out.set(enc.encode("RFLT"), 0);
  out[4] = 0; out[5] = 1;
  out[40] = 0; out[41] = 1;
  out.set(enc.encode("DATA"), 42);
  new DataView(out.buffer).setUint32(46, offset >>> 0);
  return out;
}

// FILP flattened file object for an upload (mobius hotline/
// transfer.go receiveFile): FILP header, INFO fork, DATA fork header,
// then the raw bytes. Fork count 2, no resource fork. The DATA fork
// size is the number of bytes this session will send (the remainder
// when resuming).
function buildFfo(name, size) {
  var nameB = encodeWire(name);
  var infoLen = 72 + nameB.length;
  var out = new Uint8Array(24 + 16 + infoLen + 16);
  var dv = new DataView(out.buffer);
  var off = 0;
  out.set(enc.encode("FILP"), off); off += 4;
  dv.setUint16(off, 1); off += 2;
  off += 16; // reserved
  dv.setUint16(off, 2); off += 2; // fork count
  out.set(enc.encode("INFO"), off); off += 4;
  off += 8; // compression and reserved
  dv.setUint32(off, infoLen); off += 4;
  out.set(enc.encode("MWIN"), off); off += 4;
  out.set(enc.encode("????"), off); off += 4;
  out.set(enc.encode("????"), off); off += 4;
  off += 4; // flags
  out.set([0, 0, 1, 0], off); off += 4; // platform flags
  off += 32; // reserved
  off += 8; // create date
  off += 8; // modify date
  off += 2; // name script
  dv.setUint16(off, nameB.length); off += 2;
  out.set(nameB, off); off += nameB.length;
  dv.setUint16(off, 0); off += 2; // comment size, no comment
  out.set(enc.encode("DATA"), off); off += 4;
  off += 8; // compression and reserved
  dv.setUint32(off, size >>> 0); off += 4;
  return out;
}

function parseFileListEntry(raw) {
  if (!raw || raw.length < 20) return null;
  var dv = new DataView(raw.buffer, raw.byteOffset, raw.byteLength);
  var type = dec.decode(raw.slice(0, 4));
  var size = dv.getUint32(8);
  var nameLen = dv.getUint16(18);
  if (20 + nameLen > raw.length) return null;
  var name = cleanName(decodeWire(raw.slice(20, 20 + nameLen)));
  if (!name) return null;
  return { name: name, type: type, size: size, folder: type === "fldr" };
}

// Parse the FILP prefix at the front of a transfer buffer. Returns
// null when more bytes are needed, or {dataSize, prefixLen}. The
// dataSize is the DATA fork header size, which on a resumed download
// names the FULL file size; the caller must still take its byte
// count from the tran 202 reply field 207.
function parseFilpPrefix(buf) {
  if (buf.length < 24) return null;
  var magic = String.fromCharCode(buf[0], buf[1], buf[2], buf[3]);
  if (magic !== "FILP") throw new Error("bad FILP magic: " + magic);
  if (buf.length < 40) return null;
  var dv = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  var infoSize = dv.getUint32(36);
  if (infoSize > 4194304) throw new Error("bad INFO fork size " + infoSize);
  var dataHdrOff = 40 + infoSize;
  if (buf.length < dataHdrOff + 16) return null;
  var dataMagic = String.fromCharCode(buf[dataHdrOff], buf[dataHdrOff + 1], buf[dataHdrOff + 2], buf[dataHdrOff + 3]);
  if (dataMagic !== "DATA") throw new Error("bad DATA fork header: " + dataMagic);
  var dataSize = dv.getUint32(dataHdrOff + 12);
  return { dataSize: dataSize, prefixLen: dataHdrOff + 16 };
}

function humanSize(n) {
  if (n === null || n === undefined || isNaN(n)) return "";
  if (n < 1024) return n + " B";
  if (n < 1048576) return (n / 1024).toFixed(1) + " KB";
  if (n < 1073741824) return (n / 1048576).toFixed(1) + " MB";
  return (n / 1073741824).toFixed(2) + " GB";
}

function fileExt(name) {
  var i = name.lastIndexOf(".");
  return i >= 0 ? name.slice(i + 1).toLowerCase() : "";
}

function fileKind(name, folder) {
  if (folder) return "folder";
  var ext = fileExt(name);
  if (["jpg", "jpeg", "png", "gif", "webp", "bmp"].indexOf(ext) !== -1) return "image";
  if (["mp3", "wav", "ogg", "flac", "m4a", "aac"].indexOf(ext) !== -1) return "audio";
  if (["mp4", "mov", "webm", "mkv", "avi"].indexOf(ext) !== -1) return "video";
  if (["txt", "md", "json", "log", "csv", "html", "css", "js", "xml"].indexOf(ext) !== -1) return "text";
  return "file";
}

function fileMime(name) {
  var ext = fileExt(name);
  var map = { jpg: "image/jpeg", jpeg: "image/jpeg", png: "image/png", gif: "image/gif", webp: "image/webp", bmp: "image/bmp", mp3: "audio/mpeg", wav: "audio/wav", ogg: "audio/ogg", flac: "audio/flac", m4a: "audio/mp4", aac: "audio/aac", mp4: "video/mp4", mov: "video/quicktime", webm: "video/webm", mkv: "video/x-matroska", avi: "video/x-msvideo", txt: "text/plain", md: "text/markdown", json: "application/json", log: "text/plain", csv: "text/csv", html: "text/html", css: "text/css", js: "text/javascript", xml: "text/xml" };
  return map[ext] || "application/octet-stream";
}

// ---- IndexedDB: partial downloads survive a page reload ----
// Two stores: dlmeta (keyPath "key") holds one record per download
// with its size, how many bytes are saved, and its chunk count;
// dlchunks (keyPath ["key", "idx"]) holds the 1 MiB data chunks.
function fileDbOpen() {
  return new Promise(function (resolve) {
    if (state.fileDbReady) { resolve(state.fileDb); return; }
    var req;
    try {
      req = indexedDB.open(FILE_DB_NAME, FILE_DB_VERSION);
    } catch (e) { state.fileDbReady = true; resolve(null); return; }
    req.onupgradeneeded = function () {
      var db = req.result;
      if (!db.objectStoreNames.contains("dlmeta")) db.createObjectStore("dlmeta", { keyPath: "key" });
      if (!db.objectStoreNames.contains("dlchunks")) db.createObjectStore("dlchunks", { keyPath: ["key", "idx"] });
    };
    req.onsuccess = function () {
      state.fileDb = req.result;
      state.fileDbReady = true;
      resolve(state.fileDb);
    };
    req.onerror = function () {
      state.fileDbReady = true;
      resolve(null);
    };
    req.onblocked = function () {
      // Another tab holds an old version of the database: fail fast
      // instead of hanging the finish step on an open that never
      // settles. The caller surfaces this as an interrupted transfer
      // the user can resume.
      state.fileDbReady = true;
      resolve(null);
    };
  });
}

function fileDbTx(storeNames, mode, fn) {
  return fileDbOpen().then(function (db) {
    if (!db) return Promise.reject(new Error("IndexedDB is not available"));
    return new Promise(function (resolve, reject) {
      var tx = db.transaction(storeNames, mode);
      var out;
      try { out = fn(tx); } catch (e) { reject(e); return; }
      tx.oncomplete = function () { resolve(out); };
      tx.onerror = function () { reject(tx.error || new Error("IndexedDB transaction failed")); };
    });
  });
}

function fileDlKey(server, path, name) {
  return serverKey(server) + "|" + (path || []).join("/") + "/" + name;
}

function fileDbPutMeta(meta) {
  return fileDbTx(["dlmeta"], "readwrite", function (tx) {
    tx.objectStore("dlmeta").put(meta);
  });
}

function fileDbGetMeta(key) {
  return fileDbTx(["dlmeta"], "readonly", function (tx) {
    return new Promise(function (resolve) {
      var req = tx.objectStore("dlmeta").get(key);
      req.onsuccess = function () { resolve(req.result || null); };
      req.onerror = function () { resolve(null); };
    });
  }).catch(function () { return null; });
}

function fileDbListMetas() {
  return fileDbTx(["dlmeta"], "readonly", function (tx) {
    return new Promise(function (resolve) {
      var out = [];
      var req = tx.objectStore("dlmeta").openCursor();
      req.onsuccess = function () {
        var cur = req.result;
        if (!cur) { resolve(out); return; }
        out.push(cur.value);
        cur.continue();
      };
      req.onerror = function () { resolve(out); };
    });
  }).catch(function () { return []; });
}

function fileDbPutChunk(key, idx, data) {
  return fileDbTx(["dlchunks"], "readwrite", function (tx) {
    tx.objectStore("dlchunks").put({ key: key, idx: idx, data: data });
  });
}

function fileDbReadChunks(key, count) {
  return fileDbTx(["dlchunks"], "readonly", function (tx) {
    var store = tx.objectStore("dlchunks");
    var parts = [];
    var chain = Promise.resolve();
    for (var i = 0; i < count; i++) {
      (function (idx) {
        chain = chain.then(function () {
          return new Promise(function (resolve) {
            var req = store.get([key, idx]);
            req.onsuccess = function () {
              if (req.result) parts[idx] = req.result.data;
              resolve();
            };
            req.onerror = function () { resolve(); };
          });
        });
      })(i);
    }
    return chain.then(function () { return parts; });
  });
}

function fileDbDeleteDownload(key) {
  return fileDbTx(["dlmeta", "dlchunks"], "readwrite", function (tx) {
    tx.objectStore("dlmeta").delete(key);
    var range = IDBKeyRange.bound([key, 0], [key, 1000000]);
    var req = tx.objectStore("dlchunks").openCursor(range);
    req.onsuccess = function () {
      var cur = req.result;
      if (!cur) return;
      cur.delete();
      cur.continue();
    };
  }).catch(function () {});
}

// ---- file list, tree, and split-file grouping ----
// A folder list is fetched lazily, when the folder is first shown
// or expanded. The cache keeps what the server sent, so collapsing
// and re-expanding a folder does not refetch it. Refresh refetches
// the current folder tree from the root down.
function fetchFileList(path, onDone) {
  var key = filePathKey(path);
  var cached = state.fileCache[key];
  if (cached && cached.entries && !cached.error) {
    if (onDone) onDone(cached.entries);
    return;
  }
  if (state.fileListInFlight === key) return;
  state.fileListInFlight = key;
  state.fileCache[key] = { entries: cached ? cached.entries : null, loading: true, error: null };
  renderFiles();
  var fields = [];
  if (path.length) fields.push(field(202, encodeFilePath(path)));
  var sent = sendFileTran(200, fields, function (tran) {
    state.fileListInFlight = null;
    if (!tran) {
      state.fileCache[key] = { entries: null, loading: false, error: "The server did not answer the file list request." };
      renderFiles();
      if (onDone) onDone(null);
      return;
    }
    if (tran.err !== 0) {
      var msg = firstField(tran, 100);
      state.fileCache[key] = { entries: null, loading: false, error: msg ? cleanName(decodeWire(msg)) : "The server refused the file list (error " + tran.err + ")." };
      renderFiles();
      if (onDone) onDone(null);
      return;
    }
    var raws = tran.fields.get(200) || [];
    var entries = [];
    raws.forEach(function (raw) {
      var e = parseFileListEntry(raw);
      if (e) entries.push(e);
    });
    entries.sort(function (a, b) {
      if (a.folder !== b.folder) return a.folder ? -1 : 1;
      return a.name.toLowerCase().localeCompare(b.name.toLowerCase());
    });
    // Keep the raw listing (including hash sidecars) for hash checks;
    // the display entries hide sidecars and group split files.
    state.fileCache[key] = { entries: entries, rawEntries: entries, loading: false, error: null };
    groupSplitFiles(entries, path, function (grouped) {
      state.fileCache[key].entries = grouped;
      rebuildFileSearchIndex();
      renderFiles();
      if (onDone) onDone(grouped);
    });
  });
  if (!sent) {
    state.fileListInFlight = null;
    state.fileCache[key] = { entries: null, loading: false, error: "Not connected to a server." };
    renderFiles();
    if (onDone) onDone(null);
  }
}

// A big file over 4 GiB cannot travel as one Hotline file, so it is
// split into 3.5 GB parts with a "<name>.parts.json" manifest next to
// them holding the full size, the joined SHA-256, and each part's
// name, size, and SHA-256. The tree shows that as ONE file (name,
// total size, part count). The manifest and the part files are
// hidden, and so are "<name>.sha256" hash sidecars (the downloader
// fetches a sidecar by itself when it needs one). A manifest that
// cannot be fetched or parsed is left alone, so the parts stay listed
// as ordinary files (same fallback as the Go reference client).
function groupSplitFiles(entries, path, onDone) {
  var manifests = entries.filter(function (e) {
    return !e.folder && e.name.toLowerCase().endsWith(".parts.json");
  });
  function finish(hidden, folded) {
    var out = entries.filter(function (e) {
      if (hidden[e.name]) return false;
      if (!e.folder && e.name.toLowerCase().endsWith(".sha256")) return false;
      return true;
    });
    folded.forEach(function (f) { out.push(f); });
    out.sort(function (a, b) {
      if (a.folder !== b.folder) return a.folder ? -1 : 1;
      return a.name.toLowerCase().localeCompare(b.name.toLowerCase());
    });
    onDone(out);
  }
  if (!manifests.length) { finish({}, []); return; }
  var pending = manifests.length;
  var hidden = {};
  var folded = [];
  manifests.forEach(function (man) {
    fetchSmallFile(man.name, path, 1048576, function (data) {
      pending--;
      if (data) {
        try {
          var m = JSON.parse(dec.decode(data));
          var base = man.name.slice(0, -".parts.json".length);
          var ok = m && m.name === base && m.size > 0 && Array.isArray(m.parts) && m.parts.length &&
            typeof m.sha256 === "string" && m.sha256.length === 64 &&
            m.parts.every(function (p) { return p.name && p.size > 0 && typeof p.sha256 === "string" && p.sha256.length === 64; });
          if (ok) {
            hidden[man.name] = true;
            m.parts.forEach(function (p) { hidden[p.name] = true; });
            folded.push({ name: base, type: "file", size: m.size, folder: false, parts: m });
          }
        } catch (e) {}
      }
      if (pending === 0) finish(hidden, folded);
    });
  });
}

// Download a small file straight into memory, for manifests and
// hash sidecars. No IndexedDB, no browser save, no transfer row.
function fetchSmallFile(name, path, maxSize, onDone) {
  var fields = [field(201, encodeWire(name))];
  if (path.length) fields.push(field(202, encodeFilePath(path)));
  var sent = sendFileTran(202, fields, function (tran) {
    if (!tran || tran.err !== 0) { onDone(null); return; }
    var ref = firstField(tran, 107);
    var sz = firstField(tran, 108);
    var fs = firstField(tran, 207);
    if (!ref || !sz || !fs) { onDone(null); return; }
    var transSize = new DataView(sz.buffer, sz.byteOffset, 4).getUint32(0);
    var fileSize = new DataView(fs.buffer, fs.byteOffset, 4).getUint32(0);
    if (!fileSize || fileSize > maxSize) { onDone(null); return; }
    var chunks = [];
    var total = 0;
    runFileDataDownload({ refNum: ref, transSize: transSize, fileSize: fileSize },
      function (bytes) { chunks.push(bytes); total += bytes.length; },
      function () {
        var out = new Uint8Array(total);
        var off = 0;
        chunks.forEach(function (c) { out.set(c, off); off += c.length; });
        onDone(out);
      },
      function () { onDone(null); },
      null);
  });
  if (!sent) onDone(null);
}

// ---- file tree rendering ----
function fileRowIcon(entry) {
  if (entry.folder) return "M1.5 3.5h4l1.5 2h5.5v6h-11v-8z";
  if (entry.parts) return "M3 2.5h8v9H3z M4.5 5h5 M4.5 7.5h5 M4.5 10h3";
  return "M3.5 2h5l2.5 2.5v7h-7.5v-9.5z M8.5 2v2.5H11";
}

function renderFiles() {
  var list = $("fileList");
  if (!list) return;
  updateFilePathBar();
  updateUploadBtn();
  var rootKey = filePathKey([]);
  var root = state.fileCache[rootKey];
  list.innerHTML = "";
  if (state.phase !== "chat") {
    var off = document.createElement("div");
    off.className = "dir-empty";
    off.textContent = "Connect to a server to browse its files.";
    list.appendChild(off);
    return;
  }
  if (!root || (!root.entries && !root.error)) {
    var loading = document.createElement("div");
    loading.className = "dir-empty";
    loading.textContent = root && root.loading ? "Loading the file list..." : "No files loaded yet.";
    list.appendChild(loading);
    return;
  }
  if (root.error) {
    var err = document.createElement("div");
    err.className = "dir-empty";
    err.textContent = root.error;
    list.appendChild(err);
    return;
  }
  renderFileTree(list, [], 0);
  renderTransfers();
}

function renderFileTree(container, path, depth) {
  var key = filePathKey(path);
  var cached = state.fileCache[key];
  if (!cached || !cached.entries) return;
  var counts = { folders: 0, files: 0 };
  cached.entries.forEach(function (e) { if (e.folder) counts.folders++; else counts.files++; });
  cached.entries.forEach(function (entry) {
    var row = buildFileRow(entry, path, depth);
    container.appendChild(row);
    if (entry.folder && state.fileExpanded[filePathKey(path.concat([entry.name]))]) {
      var sub = document.createElement("div");
      sub.className = "file-children";
      container.appendChild(sub);
      var childKey = filePathKey(path.concat([entry.name]));
      var child = state.fileCache[childKey];
      if (!child || (!child.entries && !child.error)) {
        var ld = document.createElement("div");
        ld.className = "dir-empty";
        ld.textContent = "Loading...";
        sub.appendChild(ld);
      } else if (child.error) {
        var ce = document.createElement("div");
        ce.className = "dir-empty";
        ce.textContent = child.error;
        sub.appendChild(ce);
      } else {
        renderFileTree(sub, path.concat([entry.name]), depth + 1);
      }
    }
  });
  if (depth === 0) {
    var note = $("fileNote");
    if (note) {
      var total = cached.entries.length;
      note.style.display = "";
      note.textContent = total + " item" + (total === 1 ? "" : "s") + " in the root folder, " + counts.folders + " folder" + (counts.folders === 1 ? "" : "s") + ", " + counts.files + " file" + (counts.files === 1 ? "" : "s") + ".";
    }
  }
}

function buildFileRow(entry, path, depth) {
  var wrap = document.createElement("div");
  wrap.className = "file-row-wrap";
  wrap.style.marginLeft = (depth * 18) + "px";
  var row = document.createElement("div");
  row.className = "file-row" + (entry.folder ? " folder" : "") + (state.fileSelected && state.fileSelected.name === entry.name && filePathKey(state.fileSelected.path) === filePathKey(path) ? " selected" : "");
  row.setAttribute("role", "button");
  row.setAttribute("data-file-key", filePathKey(path) + "/" + entry.name);
  row.tabIndex = 0;
  if (entry.folder) {
    var childKey = filePathKey(path.concat([entry.name]));
    var open = !!state.fileExpanded[childKey];
    var tog = document.createElement("button");
    tog.type = "button";
    tog.className = "file-toggle";
    tog.textContent = open ? "▾" : "▸";
    tog.title = open ? "Collapse folder" : "Expand folder";
    tog.setAttribute("aria-label", (open ? "Collapse " : "Expand ") + entry.name);
    tog.addEventListener("click", function (e) {
      e.stopPropagation();
      toggleFolder(entry, path);
    });
    row.appendChild(tog);
  } else {
    var sp = document.createElement("span");
    sp.className = "file-toggle file-toggle-spacer";
    row.appendChild(sp);
  }
  var ic = document.createElement("span");
  ic.className = "file-icon";
  ic.innerHTML = "<svg width=\"14\" height=\"14\" viewBox=\"0 0 14 14\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.4\" stroke-linejoin=\"round\"><path d=\"" + fileRowIcon(entry) + "\"/></svg>";
  row.appendChild(ic);
  var nm = document.createElement("span");
  nm.className = "file-name";
  nm.textContent = entry.name;
  row.appendChild(nm);
  var meta = document.createElement("span");
  meta.className = "file-meta";
  if (entry.folder) {
    meta.textContent = entry.size + " item" + (entry.size === 1 ? "" : "s");
  } else if (entry.parts) {
    meta.textContent = humanSize(entry.size) + " · " + entry.parts.parts.length + " parts";
  } else {
    meta.textContent = humanSize(entry.size);
  }
  row.appendChild(meta);
  if (!entry.folder) {
    var dl = document.createElement("button");
    dl.type = "button";
    dl.className = "file-dl-btn";
    dl.textContent = "Download";
    dl.title = "Download " + entry.name;
    dl.setAttribute("aria-label", "Download " + entry.name);
    dl.addEventListener("click", function (e) {
      e.stopPropagation();
      startFileDownload(entry, path);
    });
    row.appendChild(dl);
  }
  function activate() {
    if (entry.folder) toggleFolder(entry, path);
    else selectFile(entry, path);
  }
  row.addEventListener("click", activate);
  row.addEventListener("keydown", function (e) {
    if (e.key === "Enter" || e.key === " ") { e.preventDefault(); activate(); }
  });
  wrap.appendChild(row);
  return wrap;
}

function toggleFolder(entry, path) {
  var childPath = path.concat([entry.name]);
  var key = filePathKey(childPath);
  if (state.fileExpanded[key]) {
    delete state.fileExpanded[key];
    renderFiles();
    return;
  }
  state.fileExpanded[key] = true;
  var child = state.fileCache[key];
  if (!child || !child.entries) fetchFileList(childPath);
  renderFiles();
}

function updateFilePathBar() {
  var bar = $("filePathBar");
  if (!bar) return;
  var sel = state.fileSelected;
  bar.textContent = sel ? filePathLabel(sel.path.concat(sel.folder ? [sel.name] : [])) : filePathLabel(state.filePath);
}

function updateUploadBtn() {
  var btn = $("fileUploadBtn");
  if (!btn) return;
  var note = $("fileUploadNote");
  var allowed = uploadAllowedHere();
  btn.disabled = state.phase !== "chat" || !allowed.ok;
  if (note) {
    note.textContent = allowed.ok ? "" : allowed.reason;
    note.style.display = allowed.ok ? "none" : "";
  }
}

// Uploads go to the current folder, which for this server is the
// root unless a folder is selected. Mobius refuses an upload when
// the account lacks UploadFile, and without UploadAnywhere it only
// allows folders whose name contains "upload" or "drop box" (the
// check is on the last path item). The button follows the same
// rules; the server is still the authority and its refusal is shown
// when an upload is attempted.
function uploadTargetPath() {
  var sel = state.fileSelected;
  if (sel && sel.folder) return sel.path.concat([sel.name]);
  if (sel) return sel.path;
  return state.filePath;
}

function uploadAllowedHere() {
  if (state.phase !== "chat") return { ok: false, reason: "Connect to a server to upload files." };
  if (state.canUpload === false) return { ok: false, reason: "Upload is not allowed for this account." };
  if (state.canUploadAnywhere) return { ok: true, reason: "" };
  var target = uploadTargetPath();
  if (!target.length) return { ok: false, reason: "This account can only upload into the Uploads folder." };
  var last = target[target.length - 1].toLowerCase();
  if (last.indexOf("upload") !== -1 || last.indexOf("drop box") !== -1) return { ok: true, reason: "" };
  return { ok: false, reason: "This account can only upload into the Uploads folder." };
}

// ---- preview ----
function clearFilePreview() {
  if (state.filePreviewObjUrl) {
    try { URL.revokeObjectURL(state.filePreviewObjUrl); } catch (e) {}
    state.filePreviewObjUrl = null;
  }
  var pane = $("filePreview");
  if (pane) pane.style.display = "none";
  var body = $("filePreviewBody");
  if (body) body.innerHTML = "";
}

function selectFile(entry, path) {
  state.fileSelected = { name: entry.name, path: path.slice(), size: entry.size, folder: false, parts: entry.parts || null, type: entry.type };
  renderFiles();
  previewSelected();
  var row = document.querySelector("[data-file-key=\"" + CSS.escape(filePathKey(path) + "/" + entry.name) + "\"]");
  if (row) row.scrollIntoView({ block: "nearest" });
}

function previewSelected() {
  var pane = $("filePreview");
  var title = $("filePreviewTitle");
  var body = $("filePreviewBody");
  if (!pane || !body) return;
  clearFilePreview();
  var sel = state.fileSelected;
  if (!sel) { pane.style.display = "none"; return; }
  pane.style.display = "";
  title.textContent = sel.name + " (" + humanSize(sel.size) + ")";
  if (sel.parts) {
    var info = document.createElement("div");
    info.className = "file-preview-meta";
    var lines = ["Split file, " + sel.parts.parts.length + " parts, " + humanSize(sel.size) + " joined."];
    sel.parts.parts.forEach(function (p, i) {
      lines.push("Part " + (i + 1) + ": " + p.name + " (" + humanSize(p.size) + ")");
    });
    lines.push("Joined SHA-256: " + sel.parts.sha256);
    info.textContent = lines.join("\n");
    body.appendChild(info);
    var dl = document.createElement("button");
    dl.type = "button";
    dl.className = "btn primary";
    dl.textContent = "Download joined file";
    dl.addEventListener("click", function () { startFileDownload(sel, sel.path); });
    body.appendChild(dl);
    return;
  }
  var kind = fileKind(sel.name, false);
  if (kind === "image" && sel.size <= FILE_PREVIEW_IMAGE_MAX) {
    var loading = document.createElement("div");
    loading.className = "dir-empty";
    loading.textContent = "Loading preview...";
    body.appendChild(loading);
    previewFileBytes(sel, sel.path, function (bytes, err) {
      body.innerHTML = "";
      if (err || !bytes) {
        var e = document.createElement("div");
        e.className = "dir-empty";
        e.textContent = err ? err.message : "The preview could not be loaded.";
        body.appendChild(e);
        return;
      }
      var blob = new Blob([bytes], { type: fileMime(sel.name) });
      state.filePreviewObjUrl = URL.createObjectURL(blob);
      var img = document.createElement("img");
      img.className = "file-preview-img";
      img.alt = sel.name;
      img.src = state.filePreviewObjUrl;
      body.appendChild(img);
    });
    return;
  }
  if (kind === "text" && sel.size <= FILE_PREVIEW_TEXT_MAX) {
    var tloading = document.createElement("div");
    tloading.className = "dir-empty";
    tloading.textContent = "Loading preview...";
    body.appendChild(tloading);
    previewFileBytes(sel, sel.path, function (bytes, err) {
      body.innerHTML = "";
      if (err || !bytes) {
        var e2 = document.createElement("div");
        e2.className = "dir-empty";
        e2.textContent = err ? err.message : "The preview could not be loaded.";
        body.appendChild(e2);
        return;
      }
      var text = decodeWire(bytes.slice(0, 65536));
      var pre = document.createElement("pre");
      pre.className = "file-preview-text";
      pre.textContent = text + (bytes.length > 65536 ? "\n... (first 64 KB shown)" : "");
      body.appendChild(pre);
    });
    return;
  }
  var meta = document.createElement("div");
  meta.className = "file-preview-meta";
  var mlines = [sel.name, humanSize(sel.size) + ", " + kind + "."];
  if (kind === "image" || kind === "text") mlines.push("Too large to preview whole. Download it to view it.");
  if (kind === "audio" || kind === "video") mlines.push("Download it to play it in the browser.");
  meta.textContent = mlines.join("\n");
  body.appendChild(meta);
  var dl2 = document.createElement("button");
  dl2.type = "button";
  dl2.className = "btn primary";
  dl2.textContent = "Download";
  dl2.addEventListener("click", function () { startFileDownload(sel, sel.path); });
  body.appendChild(dl2);
}

// Preview a file with the server's preview mode: tran 202 with
// field 204 set to 2. Mobius skips the FILP wrapper and sends the
// raw file bytes directly, so the preview downloads only this file
// and nothing else. The caller must check the size first; preview
// mode still sends the whole file.
function previewFileBytes(entry, path, onDone) {
  var fields = [field(201, encodeWire(entry.name)), field(204, new Uint8Array([0, 2]))];
  if (path.length) fields.push(field(202, encodeFilePath(path)));
  var sent = sendFileTran(202, fields, function (tran) {
    if (!tran) { onDone(null, new Error("The server did not answer the preview request.")); return; }
    if (tran.err !== 0) {
      var msg = firstField(tran, 100);
      onDone(null, new Error(msg ? cleanName(decodeWire(msg)) : "The server refused the preview (error " + tran.err + ")."));
      return;
    }
    var ref = firstField(tran, 107);
    var sz = firstField(tran, 108);
    if (!ref || !sz) { onDone(null, new Error("The preview reply was missing its transfer reference.")); return; }
    var transSize = new DataView(sz.buffer, sz.byteOffset, 4).getUint32(0);
    runFilePreviewDownload({ refNum: ref, transSize: transSize }, onDone);
  });
  if (!sent) onDone(null, new Error("Not connected to a server."));
}

// Raw-byte preview download: no FILP wrapper, exactly transSize
// bytes arrive on the data connection.
function runFilePreviewDownload(opts, onDone) {
  var url = htxfUrlFor(state.server);
  var ws;
  try { ws = new WebSocket(url); } catch (e) { onDone(null, new Error("Could not open the data connection.")); return; }
  ws.binaryType = "arraybuffer";
  var buf = new Uint8Array(0);
  var done = false;
  var timer = setTimeout(function () { finish(new Error("The preview timed out.")); }, 60000);
  function finish(err, bytes) {
    if (done) return;
    done = true;
    clearTimeout(timer);
    try { ws.close(); } catch (e) {}
    if (err) onDone(null, err);
    else onDone(bytes, null);
  }
  ws.onopen = function () {
    var hdr = new Uint8Array(16);
    hdr.set(enc.encode("HTXF"), 0);
    hdr.set(opts.refNum, 4);
    new DataView(hdr.buffer).setUint32(8, opts.transSize);
    try { ws.send(hdr); } catch (e) { finish(new Error("Could not send the transfer header.")); }
  };
  ws.onmessage = function (ev) {
    if (done) return;
    buf = concatBuf(buf, new Uint8Array(ev.data));
    if (buf.length >= opts.transSize) finish(null, buf.slice(0, opts.transSize));
  };
  ws.onerror = function () { finish(new Error("The preview connection failed.")); };
  ws.onclose = function () {
    if (!done) finish(new Error("The preview connection closed early."));
  };
}

// ---- download core: FILP transfer over /htxf ----
// Open the data connection, send the HTXF header, skip the FILP
// prefix, then deliver exactly opts.fileSize bytes of file data
// through onData. The FILP DATA fork header names the FULL file
// size on a resumed download, so the byte count always comes from
// the tran 202 reply field 207. The idle timer resets on every
// frame, so a long download is not cut off for being slow. Returns
// a handle with cancel().
function runFileDataDownload(opts, onData, onDone, onError, onProgress) {
  var url = htxfUrlFor(state.server);
  var ws;
  try { ws = new WebSocket(url); } catch (e) { onError(new Error("Could not open the data connection.")); return { cancel: function () {} }; }
  ws.binaryType = "arraybuffer";
  var head = new Uint8Array(0);
  var prefix = null;
  var received = 0;
  var done = false;
  var idleTimer = null;
  function armIdle() {
    if (idleTimer) clearTimeout(idleTimer);
    idleTimer = setTimeout(function () { finish(new Error("The data connection timed out.")); }, 90000);
  }
  function finish(err) {
    if (done) return;
    done = true;
    if (idleTimer) clearTimeout(idleTimer);
    try { ws.close(); } catch (e) {}
    if (err) onError(err);
    else onDone();
  }
  armIdle();
  ws.onopen = function () {
    var hdr = new Uint8Array(16);
    hdr.set(enc.encode("HTXF"), 0);
    hdr.set(opts.refNum, 4);
    new DataView(hdr.buffer).setUint32(8, opts.transSize);
    try { ws.send(hdr); } catch (e) { finish(new Error("Could not send the transfer header.")); }
  };
  ws.onmessage = function (ev) {
    if (done) return;
    armIdle();
    var frame = new Uint8Array(ev.data);
    if (!prefix) {
      head = concatBuf(head, frame);
      try {
        prefix = parseFilpPrefix(head);
      } catch (e) { finish(e); return; }
      if (!prefix) return;
      frame = head.slice(prefix.prefixLen);
      head = new Uint8Array(0);
    }
    if (!frame.length) return;
    var want = opts.fileSize - received;
    var take = Math.min(frame.length, want);
    if (take > 0) {
      onData(frame.slice(0, take));
      received += take;
      if (onProgress) onProgress(received, opts.fileSize);
    }
    if (received >= opts.fileSize) finish(null);
  };
  ws.onerror = function () { finish(new Error("The data connection failed.")); };
  ws.onclose = function () {
    if (!done) finish(new Error(received > 0 ? "The connection closed after " + humanSize(received) + " of " + humanSize(opts.fileSize) + "." : "The data connection closed before any bytes arrived."));
  };
  return { cancel: function () { finish(new Error("Cancelled.")); } };
}

// ---- download manager: real protocol resume through IndexedDB ----
// Downloads go to IndexedDB in 1 MiB chunks, so a page reload or a
// dropped connection keeps what arrived. A resume is real protocol
// resume: the tran 202 request carries field 203 with an RFLT blob
// naming the byte offset, and Mobius skips that many bytes of the
// DATA fork. The server sends only the remaining bytes, and field
// 207 in the reply names that remaining count.
function newTransferId() {
  return "t" + Date.now().toString(36) + Math.random().toString(36).slice(2, 8);
}

function findTransfer(id) {
  for (var i = 0; i < state.fileTransfers.length; i++) {
    if (state.fileTransfers[i].id === id) return state.fileTransfers[i];
  }
  return null;
}

function transferKey(t) {
  return fileDlKey(state.server, t.path, t.name);
}

function startFileDownload(entry, path) {
  if (state.phase !== "chat") return;
  var existing = null;
  for (var i = 0; i < state.fileTransfers.length; i++) {
    var t0 = state.fileTransfers[i];
    if (t0.kind === "download" && t0.name === entry.name && filePathKey(t0.path) === filePathKey(path) && (t0.status === "active" || t0.status === "interrupted")) existing = t0;
  }
  if (existing) {
    if (existing.status === "interrupted") resumeFileDownload(existing.id);
    return;
  }
  var t = {
    id: newTransferId(),
    kind: "download",
    name: entry.name,
    path: path.slice(),
    size: entry.size,
    received: 0,
    status: "active",
    error: null,
    parts: entry.parts || null,
    partIndex: 0,
    partReceived: 0,
    speed: 0,
    speedAt: Date.now(),
    speedBytes: 0,
    startedAt: Date.now(),
    handle: null,
    file: null,
    chunkBuf: [],
    chunkLen: 0,
    chunkIdx: 0,
    persistedTotal: 0,
    persistedPart: 0,
    persistChain: Promise.resolve(),
    verifyNote: null
  };
  state.fileTransfers.push(t);
  renderTransfers();
  if (t.parts) downloadNextPart(t);
  else downloadFileBody(t, 0);
}

// A dropped /htxf data connection resumes itself instead of waiting
// for the user to press Resume. The saved bytes are flushed first, so
// the retry resumes from the exact byte count. After the retry budget
// is spent, or if the user cancelled, the transfer is left interrupted
// with the error, and the user can resume it by hand.
function handleDownloadDrop(t, err) {
  var tries = t.autoRetries || 0;
  if (t.cancelled || tries >= DOWNLOAD_AUTO_RETRIES) {
    interruptTransfer(t, err.message);
    return;
  }
  t.autoRetries = tries + 1;
  t.status = "interrupted";
  t.error = "Connection dropped, retrying (" + t.autoRetries + " of " + DOWNLOAD_AUTO_RETRIES + ")...";
  t.handle = null;
  flushDownloadChunks(t).then(function () { renderTransfers(); }, function () { renderTransfers(); });
  var delay = DOWNLOAD_RETRY_DELAYS_MS[Math.min(tries, DOWNLOAD_RETRY_DELAYS_MS.length - 1)];
  setTimeout(function () {
    var cur = findTransfer(t.id);
    if (!cur || cur.cancelled || cur.status !== "interrupted") return;
    resumeFileDownload(cur.id, true);
  }, delay);
}

// isAuto is true when the drop handler calls this to retry by itself;
// a manual resume is a fresh start, so it clears the cancelled flag
// and the auto-retry budget.
function resumeFileDownload(id, isAuto) {
  var t = findTransfer(id);
  if (!t || t.kind !== "download" || t.status !== "interrupted") return;
  if (!isAuto) {
    t.cancelled = false;
    t.autoRetries = 0;
  }
  t.status = "active";
  t.error = null;
  t.chunkBuf = [];
  t.chunkLen = 0;
  t.persistChain = Promise.resolve();
  t.persistedTotal = 0;
  t.persistedPart = 0;
  t.speedAt = Date.now();
  t.speedBytes = 0;
  renderTransfers();
  if (t.parts) {
    downloadNextPart(t);
    return;
  }
  fileDbGetMeta(transferKey(t)).then(function (meta) {
    var offset = meta && meta.received > 0 ? meta.received : 0;
    t.received = offset;
    t.persistedTotal = offset;
    t.persistedPart = offset;
    t.chunkIdx = meta ? meta.chunks : 0;
    downloadFileBody(t, offset);
  });
}

// Start (or resume) the body download for one ordinary file, or for
// one part of a split file. offset is the byte count already saved
// in IndexedDB. On a fresh start the old chunks are cleared first.
function downloadFileBody(t, offset) {
  if (offset === 0) {
    fileDbDeleteDownload(transferKey(t)).then(function () {
      requestFileBody(t, 0);
    });
  } else {
    requestFileBody(t, offset);
  }
}

function requestFileBody(t, offset) {
  var name = t.parts ? t.parts.parts[t.partIndex].name : t.name;
  var total = t.parts ? t.parts.parts[t.partIndex].size : t.size;
  var fields = [field(201, encodeWire(name))];
  if (t.path.length) fields.push(field(202, encodeFilePath(t.path)));
  if (offset > 0) fields.push(field(203, buildRfltBlob(offset)));
  var sent = sendFileTran(202, fields, function (tran) {
    if (t.status !== "active") return;
    if (!tran) { failTransfer(t, "The server did not answer the download request."); return; }
    if (tran.err !== 0) {
      var msg = firstField(tran, 100);
      failTransfer(t, msg ? cleanName(decodeWire(msg)) : "The server refused the download (error " + tran.err + ").");
      return;
    }
    var ref = firstField(tran, 107);
    var sz = firstField(tran, 108);
    var fs = firstField(tran, 207);
    if (!ref || !sz || !fs) { failTransfer(t, "The download reply was missing its transfer reference."); return; }
    var transSize = new DataView(sz.buffer, sz.byteOffset, 4).getUint32(0);
    var remaining = new DataView(fs.buffer, fs.byteOffset, 4).getUint32(0);
    if (remaining === 0) {
      // Nothing left to send: the saved bytes already cover the file.
      if (t.parts) finishPart(t);
      else completeFileDownload(t);
      return;
    }
    if (t.parts) t.partTotal = total;
    t.handle = runFileDataDownload(
      { refNum: ref, transSize: transSize, fileSize: remaining },
      function (bytes) { writeDownloadChunk(t, bytes); },
      function () {
        if (t.parts) finishPart(t);
        else completeFileDownload(t);
      },
      function (err) { handleDownloadDrop(t, err); },
      function (received, totalSize) {
        if (t.parts) {
          t.partReceived = offset + received;
          var completed = t.parts.parts.slice(0, t.partIndex).reduce(function (s, p) { return s + p.size; }, 0);
          t.received = completed + t.partReceived;
        } else {
          t.received = offset + received;
        }
        // Forward progress resets the auto-retry budget: only repeated
        // drops with no new bytes stop the retries.
        t.autoRetries = 0;
        var now = Date.now();
        if (now - t.speedAt >= 1000) {
          t.speed = (t.received - t.speedBytes) / ((now - t.speedAt) / 1000);
          t.speedAt = now;
          t.speedBytes = t.received;
        }
        renderTransfers();
      }
    );
  });
  if (!sent) failTransfer(t, "Not connected to a server.");
}

// Buffer incoming bytes into 1 MiB chunks in IndexedDB. The meta
// record is updated after each chunk write, and only ever names
// bytes that are actually persisted, so the saved byte count is
// always exact after a crash or reload. Chunk puts are serialized
// through t.persistChain so they land in order and the meta never
// names a chunk that has not finished writing yet.
function writeDownloadChunk(t, bytes) {
  t.chunkBuf.push(bytes);
  t.chunkLen += bytes.length;
  while (t.chunkLen >= FILE_CHUNK_SIZE) {
    var merged = new Uint8Array(FILE_CHUNK_SIZE);
    var off = 0;
    var remaining = FILE_CHUNK_SIZE;
    while (remaining > 0 && t.chunkBuf.length) {
      var first = t.chunkBuf[0];
      var take = Math.min(first.length, remaining);
      merged.set(first.slice(0, take), off);
      off += take;
      remaining -= take;
      if (take === first.length) t.chunkBuf.shift();
      else t.chunkBuf[0] = first.slice(take);
    }
    t.chunkLen -= FILE_CHUNK_SIZE;
    var idx = t.chunkIdx;
    t.chunkIdx++;
    t.persistedTotal += FILE_CHUNK_SIZE;
    t.persistedPart += FILE_CHUNK_SIZE;
    var key = transferKey(t);
    var total = t.persistedTotal;
    var part = t.persistedPart;
    var chunks = t.chunkIdx;
    var partIndex = t.parts ? t.partIndex : 0;
    var name = t.name;
    var path = t.path;
    var size = t.size;
    var parts = t.parts || null;
    t.persistChain = t.persistChain.then(function () {
      return fileDbPutChunk(key, idx, merged);
    }).then(function () {
      return fileDbPutMeta({
        key: key,
        name: name,
        path: path,
        size: size,
        received: total,
        partReceived: part,
        chunks: chunks,
        partIndex: partIndex,
        parts: parts,
        updated: Date.now()
      });
    }).catch(function () {});
  }
}

function flushDownloadChunks(t) {
  var pending = t.chunkBuf;
  t.chunkBuf = [];
  var bytes = new Uint8Array(0);
  if (pending.length) {
    bytes = concatBuf.apply(null, pending);
    t.chunkLen = 0;
  }
  if (!bytes.length) return t.persistChain;
  var idx = t.chunkIdx;
  t.chunkIdx++;
  t.persistedTotal += bytes.length;
  t.persistedPart += bytes.length;
  var key = transferKey(t);
  var total = t.persistedTotal;
  var part = t.persistedPart;
  var chunks = t.chunkIdx;
  var partIndex = t.parts ? t.partIndex : 0;
  var name = t.name;
  var path = t.path;
  var size = t.size;
  var parts = t.parts || null;
  t.persistChain = t.persistChain.then(function () {
    return fileDbPutChunk(key, idx, bytes);
  }).then(function () {
    return fileDbPutMeta({
      key: key,
      name: name,
      path: path,
      size: size,
      received: total,
      partReceived: part,
      chunks: chunks,
      partIndex: partIndex,
      parts: parts,
      updated: Date.now()
    });
  }).catch(function () {});
  return t.persistChain;
}

// One part of a split file finished. Move to the next part, or join
// all parts and save the logical file when the last part is done.
// Chunk indices run continuously across the whole logical file, so
// a later part never overwrites an earlier part's chunks.
function downloadNextPart(t) {
  if (t.partIndex >= t.parts.parts.length) { completeFileDownload(t); return; }
  fileDbGetMeta(transferKey(t)).then(function (meta) {
    var offset = 0;
    if (meta && meta.partIndex === t.partIndex) offset = meta.partReceived || 0;
    t.partReceived = offset;
    t.persistedPart = offset;
    t.persistedTotal = meta ? meta.received : 0;
    t.chunkIdx = meta ? meta.chunks : 0;
    t.received = t.parts.parts.slice(0, t.partIndex).reduce(function (s, p) { return s + p.size; }, 0) + offset;
    requestFileBody(t, offset);
  });
}

function finishPart(t) {
  flushDownloadChunks(t).then(function () {
    var part = t.parts.parts[t.partIndex];
    t.received = t.parts.parts.slice(0, t.partIndex + 1).reduce(function (s, p) { return s + p.size; }, 0);
    t.partReceived = part.size;
    t.persistedPart = 0;
    t.partIndex++;
    renderTransfers();
    downloadNextPart(t);
  });
}

function interruptTransfer(t, message) {
  if (t.status === "done") return;
  t.status = "interrupted";
  t.error = message;
  t.handle = null;
  if (t.kind === "download") {
    flushDownloadChunks(t).then(function () {
      renderTransfers();
    });
  } else {
    renderTransfers();
  }
}

function failTransfer(t, message) {
  t.status = "failed";
  t.error = message;
  t.handle = null;
  renderTransfers();
}

function cancelFileTransfer(id) {
  var t = findTransfer(id);
  if (!t) return;
  // Mark the cancel before the handle fires its error callback, so
  // the drop handler does not auto-retry a transfer the user stopped.
  t.cancelled = true;
  if (t.handle) { t.handle.cancel(); t.handle = null; }
  if (t.kind === "upload") {
    t.status = "interrupted";
    t.error = "Cancelled. The server kept the partial file; resume to continue it.";
  } else {
    interruptTransfer(t, "Cancelled.");
  }
  renderTransfers();
}

// Assemble the saved chunks into a Blob, verify its SHA-256 when a
// hash is known and the file is small enough to check in the
// browser, then hand it to the browser save dialog. A split file
// joins its parts in order into one Blob with the logical name.
function completeFileDownload(t) {
  // The finish step must never hang silently at 100 percent. Bound
  // the whole chain, and surface any failure as an interrupted
  // transfer: the bytes are already saved, so Resume re-runs the
  // finish from the exact byte count instead of re-downloading.
  var finished = false;
  var timer = setTimeout(function () {
    if (finished || t.status !== "active") return;
    finished = true;
    t.status = "interrupted";
    t.error = "The finish step timed out. The downloaded bytes are kept; use Resume to retry.";
    renderTransfers();
  }, FILE_FINISH_TIMEOUT_MS);
  function finishDone() { finished = true; clearTimeout(timer); }
  flushDownloadChunks(t).then(function () {
    return fileDbGetMeta(transferKey(t));
  }).then(function (meta) {
    if (!meta || meta.received < t.size) {
      // The saved bytes do not cover the file. Leave it interrupted
      // so the user can resume it instead of saving a short file.
      finishDone();
      t.status = "interrupted";
      t.error = "Only " + humanSize(meta ? meta.received : 0) + " of " + humanSize(t.size) + " arrived. Resume to finish it.";
      renderTransfers();
      return;
    }
    if (t.size > FILE_HASH_CHECK_MAX) {
      // Too large to hash or hold as one Blob in the browser. Stream
      // the saved chunks straight to disk instead, and say plainly
      // that the hash check was skipped.
      finishDone();
      t.verifyNote = "SHA-256 check skipped: the file is over " + humanSize(FILE_HASH_CHECK_MAX) + ".";
      saveTransferFromDb(t, meta);
      return;
    }
    return fileDbReadChunks(transferKey(t), meta.chunks).then(function (parts) {
      var missing = parts.some(function (p) { return !p; });
      if (missing) {
        finishDone();
        t.status = "interrupted";
        t.error = "A saved chunk is missing. Resume to re-fetch it.";
        renderTransfers();
        return;
      }
      var blob = new Blob(parts, { type: fileMime(t.name) });
      return verifyDownloadHash(t, blob).then(function (note) {
        finishDone();
        if (t.status === "failed") return;
        t.verifyNote = note;
        t.status = "done";
        t.error = null;
        renderTransfers();
        saveDownloadedBlob(t, blob);
      });
    });
  }).catch(function (e) {
    if (finished) return;
    finishDone();
    if (t.status === "done") return;
    t.status = "interrupted";
    t.error = "Could not finish the download (" + (e && e.message ? e.message : "unknown error") + "). The downloaded bytes are kept; use Resume to retry.";
    renderTransfers();
  });
}

// Save a finished download from its IndexedDB chunks. Large files
// stream chunk by chunk to disk through the File System Access API
// where the browser supports it, so a multi-GB download never has
// to sit in memory as one Blob. Smaller files use the plain anchor
// download. The Save again button calls this too.
function saveTransferFromDb(t, meta) {
  if (t.size > FILE_HASH_CHECK_MAX && window.showSaveFilePicker) {
    window.showSaveFilePicker({ suggestedName: t.name }).then(function (handle) {
      return handle.createWritable();
    }).then(function (writable) {
      var idx = 0;
      function writeBatch() {
        var batch = [];
        var chain = Promise.resolve();
        for (var i = 0; i < 32 && idx < meta.chunks; i++) {
          (function (chunkIdx) {
            chain = chain.then(function () {
              return fileDbTx(["dlchunks"], "readonly", function (tx) {
                return new Promise(function (resolve) {
                  var req = tx.objectStore("dlchunks").get([transferKey(t), chunkIdx]);
                  req.onsuccess = function () { batch.push(req.result ? req.result.data : null); resolve(); };
                  req.onerror = function () { batch.push(null); resolve(); };
                });
              });
            });
          })(idx);
          idx++;
        }
        return chain.then(function () {
          if (batch.some(function (b) { return !b; })) throw new Error("A saved chunk is missing.");
          return writable.write(new Blob(batch));
        }).then(function () {
          if (idx < meta.chunks) return writeBatch();
          return writable.close();
        });
      }
      return writeBatch().then(function () {
        t.status = "done";
        t.error = null;
        renderTransfers();
      }).catch(function (e) {
        try { writable.abort(); } catch (err) {}
        t.status = "interrupted";
        t.error = e.message || "Could not save the file.";
        renderTransfers();
      });
    }).catch(function (e) {
      if (e && e.name === "AbortError") {
        t.status = "interrupted";
        t.error = "Save cancelled. The downloaded bytes are kept; use Save again to retry.";
        renderTransfers();
        return;
      }
      saveTransferBlob(t, meta);
    });
    return;
  }
  saveTransferBlob(t, meta);
}

function saveTransferBlob(t, meta) {
  fileDbReadChunks(transferKey(t), meta.chunks).then(function (parts) {
    var missing = parts.some(function (p) { return !p; });
    if (missing) {
      t.status = "interrupted";
      t.error = "A saved chunk is missing. Resume to re-fetch it.";
      renderTransfers();
      return;
    }
    var blob = new Blob(parts, { type: fileMime(t.name) });
    t.status = "done";
    t.error = null;
    renderTransfers();
    saveDownloadedBlob(t, blob);
  });
}

// Check the downloaded bytes against the known hash when one
// exists and the file is small enough to hash in the browser. For
// an ordinary file the hash comes from its "<name>.sha256" sidecar
// in the folder listing; for a split file it is the manifest hash.
// Returns a note string, or null when no check was possible.
function verifyDownloadHash(t, blob) {
  var expected = null;
  if (t.parts && t.parts.sha256) expected = t.parts.sha256;
  if (!expected) {
    var key = filePathKey(t.path);
    var cached = state.fileCache[key];
    var sidecar = cached && cached.rawEntries ? cached.rawEntries.find(function (e) { return !e.folder && e.name === t.name + ".sha256"; }) : null;
    if (!sidecar) return Promise.resolve(null);
    return new Promise(function (resolve) {
      fetchSmallFile(t.name + ".sha256", t.path, 256, function (data) {
        if (!data) { resolve(null); return; }
        var text = dec.decode(data).trim().split(/\s+/)[0];
        resolve(/^[0-9a-f]{64}$/i.test(text) ? text.toLowerCase() : null);
      });
    }).then(function (hash) { return checkHash(blob, t, hash); });
  }
  return checkHash(blob, t, expected);
}

function checkHash(blob, t, expected) {
  if (!expected) return Promise.resolve(null);
  if (t.size > FILE_HASH_CHECK_MAX) return Promise.resolve("SHA-256 check skipped: the file is over " + humanSize(FILE_HASH_CHECK_MAX) + ".");
  return crypto.subtle.digest("SHA-256", blob).then(function (digest) {
    var actual = Array.from(new Uint8Array(digest)).map(function (b) { return ("0" + b.toString(16)).slice(-2); }).join("");
    if (actual === expected.toLowerCase()) return "SHA-256 verified.";
    t.status = "failed";
    t.error = "SHA-256 mismatch: the downloaded bytes do not match the server's hash. The file was not saved.";
    renderTransfers();
    return null;
  }).catch(function () {
    return "SHA-256 check failed in the browser.";
  });
}

function saveDownloadedBlob(t, blob) {
  // Large files go straight to disk through the File System Access
  // API where the browser supports it, so a multi-GB download does
  // not need to sit in memory twice. Smaller files and other
  // browsers use the plain anchor download.
  if (blob.size > FILE_HASH_CHECK_MAX && window.showSaveFilePicker) {
    window.showSaveFilePicker({ suggestedName: t.name }).then(function (handle) {
      return handle.createWritable().then(function (w) {
        return w.write(blob).then(function () { return w.close(); });
      });
    }).catch(function (e) {
      if (e && e.name !== "AbortError") saveBlobAnchor(t, blob);
    });
    return;
  }
  saveBlobAnchor(t, blob);
}

function saveBlobAnchor(t, blob) {
  var url = URL.createObjectURL(blob);
  var a = document.createElement("a");
  a.href = url;
  a.download = t.name;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(function () { URL.revokeObjectURL(url); }, 60000);
}

// ---- upload manager: tran 203 over /htxf ----
// Uploads go to the folder that is currently open. The request
// always sets field 204 to 2, so when the server already holds a
// partial .incomplete file it answers with field 203 carrying the
// offset, and this session sends only the remaining bytes. A fresh
// upload gets no field 203 and sends from 0. The server is the
// source of truth for the offset, so a cancelled upload resumes
// from where the server actually got to. Upload resume works within
// the page session only, because the File object cannot be kept
// across a reload; a reloaded page must pick the file again.
function startFileUpload(file, targetPath) {
  if (state.phase !== "chat") return;
  var t = {
    id: newTransferId(),
    kind: "upload",
    name: file.name,
    path: targetPath.slice(),
    size: file.size,
    received: 0,
    status: "active",
    error: null,
    parts: null,
    speed: 0,
    speedAt: Date.now(),
    speedBytes: 0,
    startedAt: Date.now(),
    handle: null,
    file: file,
    verifyNote: null
  };
  state.fileTransfers.push(t);
  renderTransfers();
  var fields = [field(201, encodeWire(file.name)), field(108, new Uint8Array([(file.size >>> 24) & 255, (file.size >>> 16) & 255, (file.size >>> 8) & 255, file.size & 255])), field(204, new Uint8Array([0, 2]))];
  if (targetPath.length) fields.push(field(202, encodeFilePath(targetPath)));
  var sent = sendFileTran(203, fields, function (tran) {
    if (t.status !== "active") return;
    if (!tran) { failTransfer(t, "The server did not answer the upload request."); return; }
    if (tran.err !== 0) {
      var msg = firstField(tran, 100);
      failTransfer(t, msg ? cleanName(decodeWire(msg)) : "The server refused the upload (error " + tran.err + ").");
      return;
    }
    var ref = firstField(tran, 107);
    if (!ref) { failTransfer(t, "The upload reply was missing its transfer reference."); return; }
    var offset = 0;
    var resume = firstField(tran, 203);
    if (resume && resume.length >= 4) offset = new DataView(resume.buffer, resume.byteOffset, 4).getUint32(0);
    t.received = offset;
    runFileUploadData(t, ref, offset);
  });
  if (!sent) failTransfer(t, "Not connected to a server.");
}

function resumeFileUpload(id) {
  var t = findTransfer(id);
  if (!t || t.kind !== "upload" || t.status !== "interrupted" || !t.file) return;
  t.status = "active";
  t.error = null;
  t.speedAt = Date.now();
  t.speedBytes = t.received;
  renderTransfers();
  var fields = [field(201, encodeWire(t.name)), field(108, new Uint8Array([(t.size >>> 24) & 255, (t.size >>> 16) & 255, (t.size >>> 8) & 255, t.size & 255])), field(204, new Uint8Array([0, 2]))];
  if (t.path.length) fields.push(field(202, encodeFilePath(t.path)));
  var sent = sendFileTran(203, fields, function (tran) {
    if (t.status !== "active") return;
    if (!tran || tran.err !== 0) {
      var msg = tran ? firstField(tran, 100) : null;
      failTransfer(t, msg ? cleanName(decodeWire(msg)) : "The server did not answer the upload resume.");
      return;
    }
    var ref = firstField(tran, 107);
    if (!ref) { failTransfer(t, "The upload reply was missing its transfer reference."); return; }
    var offset = 0;
    var resume = firstField(tran, 203);
    if (resume && resume.length >= 4) offset = new DataView(resume.buffer, resume.byteOffset, 4).getUint32(0);
    t.received = offset;
    runFileUploadData(t, ref, offset);
  });
  if (!sent) failTransfer(t, "Not connected to a server.");
}

function runFileUploadData(t, refNum, offset) {
  var remaining = t.size - offset;
  var url = htxfUrlFor(state.server);
  var ws;
  try { ws = new WebSocket(url); } catch (e) { failTransfer(t, "Could not open the data connection."); return; }
  ws.binaryType = "arraybuffer";
  var cancelled = false;
  t.handle = { cancel: function () { cancelled = true; try { ws.close(); } catch (e) {} } };
  var idleTimer = null;
  function armIdle() {
    if (idleTimer) clearTimeout(idleTimer);
    idleTimer = setTimeout(function () {
      if (t.status === "active") interruptTransfer(t, "The upload connection timed out.");
      try { ws.close(); } catch (e) {}
    }, 90000);
  }
  ws.onopen = function () {
    armIdle();
    var hdr = new Uint8Array(16);
    hdr.set(enc.encode("HTXF"), 0);
    hdr.set(refNum, 4);
    new DataView(hdr.buffer).setUint32(8, remaining);
    try {
      ws.send(hdr);
      ws.send(buildFfo(t.name, remaining));
    } catch (e) {
      failTransfer(t, "Could not send the upload header.");
      return;
    }
    sendUploadChunks(t, ws, offset, remaining, cancelled, function (err) {
      if (idleTimer) clearTimeout(idleTimer);
      if (err) {
        if (t.status === "active") interruptTransfer(t, err.message);
        return;
      }
      // Give the server a moment to rename the .incomplete file,
      // then mark the upload done and refresh the folder list.
      setTimeout(function () {
        if (t.status !== "active") return;
        t.status = "done";
        t.error = null;
        t.handle = null;
        renderTransfers();
        var key = filePathKey(t.path);
        delete state.fileCache[key];
        fetchFileList(t.path);
      }, 500);
    });
  };
  ws.onerror = function () {
    if (t.status === "active") interruptTransfer(t, "The upload connection failed.");
  };
  ws.onclose = function () {
    if (t.status === "active" && t.received < t.size) interruptTransfer(t, "The upload connection closed early.");
  };
}

function sendUploadChunks(t, ws, offset, remaining, cancelled, onDone) {
  var CHUNK = 262144; // 256 KiB per send
  var sent = 0;
  function step() {
    if (t.status !== "active") { onDone(new Error("Cancelled.")); return; }
    if (sent >= remaining) { onDone(null); return; }
    var take = Math.min(CHUNK, remaining - sent);
    var slice = t.file.slice(offset + sent, offset + sent + take);
    slice.arrayBuffer().then(function (buf) {
      if (t.status !== "active") { onDone(new Error("Cancelled.")); return; }
      try { ws.send(buf); } catch (e) { onDone(new Error("Could not send upload data.")); return; }
      sent += take;
      t.received = offset + sent;
      var now = Date.now();
      if (now - t.speedAt >= 1000) {
        t.speed = (t.received - t.speedBytes) / ((now - t.speedAt) / 1000);
        t.speedAt = now;
        t.speedBytes = t.received;
      }
      renderTransfers();
      step();
    }).catch(function () { onDone(new Error("Could not read the file.")); });
  }
  step();
}

// ---- transfers list ----
function renderTransfers() {
  var box = $("fileTransfers");
  if (!box) return;
  var head = $("fileTransfersHead");
  if (head) head.style.display = state.fileTransfers.length ? "" : "none";
  box.innerHTML = "";
  state.fileTransfers.forEach(function (t) {
    var row = document.createElement("div");
    row.className = "file-transfer " + t.status;
    var top = document.createElement("div");
    top.className = "file-transfer-top";
    var nm = document.createElement("span");
    nm.className = "file-transfer-name";
    nm.textContent = (t.kind === "upload" ? "Upload: " : "Download: ") + t.name;
    top.appendChild(nm);
    var st = document.createElement("span");
    st.className = "file-transfer-status";
    var pct = t.size > 0 ? Math.floor((t.received / t.size) * 100) : 0;
    if (t.status === "done") st.textContent = "Done";
    else if (t.status === "failed") st.textContent = "Failed";
    else if (t.status === "interrupted") st.textContent = "Interrupted at " + pct + "%";
    else st.textContent = pct + "%";
    top.appendChild(st);
    row.appendChild(top);
    var bar = document.createElement("div");
    bar.className = "file-transfer-bar";
    var fill = document.createElement("div");
    fill.className = "file-transfer-fill";
    fill.style.width = pct + "%";
    bar.appendChild(fill);
    row.appendChild(bar);
    var detail = document.createElement("div");
    detail.className = "file-transfer-detail";
    var d = humanSize(t.received) + " of " + humanSize(t.size);
    if (t.status === "active" && t.speed > 0) d += " · " + humanSize(Math.round(t.speed)) + "/s";
    if (t.error) d += " · " + t.error;
    if (t.verifyNote) d += " · " + t.verifyNote;
    detail.textContent = d;
    row.appendChild(detail);
    var actions = document.createElement("div");
    actions.className = "file-transfer-actions";
    if (t.status === "active") {
      var cancelBtn = document.createElement("button");
      cancelBtn.type = "button";
      cancelBtn.className = "btn small";
      cancelBtn.textContent = "Cancel";
      cancelBtn.addEventListener("click", function () { cancelFileTransfer(t.id); });
      actions.appendChild(cancelBtn);
    }
    if (t.status === "interrupted") {
      var resumeBtn = document.createElement("button");
      resumeBtn.type = "button";
      resumeBtn.className = "btn small primary";
      resumeBtn.textContent = "Resume";
      resumeBtn.addEventListener("click", function () {
        if (t.kind === "upload") resumeFileUpload(t.id);
        else resumeFileDownload(t.id);
      });
      actions.appendChild(resumeBtn);
    }
    if (t.status === "done" && t.kind === "download") {
      var againBtn = document.createElement("button");
      againBtn.type = "button";
      againBtn.className = "btn small";
      againBtn.textContent = "Save again";
      againBtn.addEventListener("click", function () {
        fileDbGetMeta(transferKey(t)).then(function (meta) {
          if (!meta) return;
          saveTransferFromDb(t, meta);
        });
      });
      actions.appendChild(againBtn);
    }
    var clearBtn = document.createElement("button");
    clearBtn.type = "button";
    clearBtn.className = "btn small";
    clearBtn.textContent = "Clear";
    clearBtn.addEventListener("click", function () {
      if (t.status === "active") cancelFileTransfer(t.id);
      state.fileTransfers = state.fileTransfers.filter(function (x) { return x.id !== t.id; });
      if (t.kind === "download") fileDbDeleteDownload(transferKey(t));
      renderTransfers();
    });
    actions.appendChild(clearBtn);
    row.appendChild(actions);
    box.appendChild(row);
  });
  if (!state.fileTransfers.length) {
    var none = document.createElement("div");
    none.className = "dir-empty";
    none.textContent = "No transfers yet.";
    box.appendChild(none);
  }
}

// ---- lifecycle: server switch, first open, search index ----
function clearFiles() {
  state.fileTransfers.forEach(function (t) {
    if (t.handle) { try { t.handle.cancel(); } catch (e) {} t.handle = null; }
  });
  state.fileTransfers = [];
  state.fileCache = {};
  state.filePath = [];
  state.fileExpanded = {};
  state.fileSelected = null;
  state.fileListInFlight = null;
  state.fileItems = [];
  Object.keys(filePendingReplies).forEach(function (tid) { delete filePendingReplies[tid]; });
  clearFilePreview();
  state.fileRestored = false;
  renderFiles();
}

function ensureFilesLoaded() {
  if (state.phase !== "chat") return;
  if (!state.fileCache[filePathKey([])]) fetchFileList([]);
  if (!state.fileRestored) {
    state.fileRestored = true;
    fileDbListMetas().then(function (metas) {
      metas.forEach(function (meta) {
        if (meta.received <= 0 || meta.received >= meta.size) return;
        var exists = state.fileTransfers.some(function (t) { return t.kind === "download" && t.name === meta.name && filePathKey(t.path) === filePathKey(meta.path); });
        if (exists) return;
        state.fileTransfers.push({
          id: newTransferId(),
          kind: "download",
          name: meta.name,
          path: meta.path || [],
          size: meta.size,
          received: meta.received,
          status: "interrupted",
          error: "Interrupted by a page reload. Resume to finish it.",
          parts: meta.parts || null,
          partIndex: meta.partIndex || 0,
          partReceived: meta.received,
          speed: 0,
          speedAt: Date.now(),
          speedBytes: meta.received,
          startedAt: meta.updated || Date.now(),
          handle: null,
          file: null,
          chunkBuf: [],
          chunkLen: 0,
          chunkIdx: meta.chunks || 0,
          persistedTotal: meta.received || 0,
          persistedPart: meta.partReceived || 0,
          persistChain: Promise.resolve(),
          verifyNote: null
        });
      });
      if (state.fileTransfers.length) renderTransfers();
    });
  }
}

function rebuildFileSearchIndex() {
  state.fileItems = [];
  Object.keys(state.fileCache).forEach(function (key) {
    var cached = state.fileCache[key];
    if (!cached || !cached.entries) return;
    var path = key ? key.split("/") : [];
    cached.entries.forEach(function (e) {
      if (e.folder) return;
      state.fileItems.push({ name: e.name, title: e.name, path: path, size: e.size, parts: e.parts || null, type: "file" });
    });
  });
}

// Jump to a file from the universal search: open the Files section,
// expand the folders on the way down, then select the file.
function jumpToFile(item) {
  closeSearch();
  onSectionClick("files");
  var path = item.path || [];
  function expandStep(i, done) {
    if (i >= path.length) { done(); return; }
    var sub = path.slice(0, i + 1);
    var key = filePathKey(sub);
    state.fileExpanded[key] = true;
    var cached = state.fileCache[key];
    if (cached && cached.entries) expandStep(i + 1, done);
    else fetchFileList(sub, function () { expandStep(i + 1, done); });
  }
  expandStep(0, function () {
    var entry = null;
    var cached = state.fileCache[filePathKey(path)];
    if (cached && cached.entries) {
      entry = cached.entries.find(function (e) { return e.name === item.name; }) || null;
    }
    if (!entry) entry = { name: item.name, size: item.size || 0, folder: false, parts: item.parts || null, type: "file" };
    selectFile(entry, path);
  });
}

function switchServer(server) {
  if (isCurrentServer(server) && state.phase === "chat") return;
  state.wantConnect = false;
  state.proxyAttempt = false;
  state.connectUrl = null;
  state.activeWsUrl = null;
  clearTimers();
  closeSocket();
  state.phase = "idle";
  state.password = "";
  state.users.clear();
  state.myId = null;
  state.chatIndex = [];
  var log = $("chatLog");
  if (log) log.innerHTML = "";
  renderUsers();
  setChatEnabled(false);
  setStatusDot("", "Disconnected");
  state.server = server;
  setServerDisplayName(server.name);
  clearBanner();
  clearFiles();
  var notice = $("serverNotice");
  if (notice) notice.style.display = "none";
  renderServers();
  addSysLine("Switched to " + server.name + " (" + server.address + ":" + server.port + ").");
  if (state.isGuest && state.nick) {
    hideLogin();
    state.wantConnect = true;
    state.retryDelay = 2000;
    connect();
  } else {
    showLogin();
  }
  onSectionClick("chat");
}

// ---- directory (tracker) feed, shown as the Directory group inside
// the Servers view ----

function fetchDirectory(force) {
  var now = Date.now();
  if (!force && state.directory && now - state.directoryLoadedAt < 300000) {
    renderServers();
    return;
  }
  if (state.directoryLoading && !force) return;
  state.directoryLoading = true;
  state.directoryError = false;
  $("dirError").style.display = "none";
  renderServers(); // shows "Loading the directory..." in the Directory group
  fetch(DIRECTORY_URL, { cache: "no-store" })
    .then(function (r) {
      if (!r.ok) throw new Error("HTTP " + r.status);
      return r.json();
    })
    .then(function (data) {
      state.directoryLoading = false;
      state.directory = data;
      state.directoryLoadedAt = Date.now();
      renderServers();
    })
    .catch(function () {
      state.directoryLoading = false;
      state.directoryError = true;
      $("dirErrorText").textContent = "Could not load the directory. Check your connection and try again.";
      $("dirError").style.display = "flex";
      renderServers();
    });
}

// ---- floating windows, windowed/breakout mode ----

function winContentNode(id) {
  return id === "users" ? $("usersPane") : $("view-" + id);
}

function buildWindows() {
  if (winMgr.built) return;
  var layer = $("winLayer");
  WIN_DEFS.forEach(function (def) {
    var fwin = document.createElement("div");
    fwin.className = "fwin";
    fwin.dataset.win = def.id;
    var title = document.createElement("div");
    title.className = "fwin-title";
    var name = document.createElement("span");
    name.className = "fwin-name";
    name.textContent = def.title;
    var close = document.createElement("button");
    close.className = "fwin-close";
    close.type = "button";
    close.title = "Close window";
    close.textContent = "\u00d7";
    close.addEventListener("click", function (e) {
      e.stopPropagation();
      fwin.classList.add("hidden-win");
    });
    title.appendChild(name);
    title.appendChild(close);
    var body = document.createElement("div");
    body.className = "fwin-body";
    fwin.appendChild(title);
    fwin.appendChild(body);
    fwin.addEventListener("pointerdown", function () { focusWindow(fwin); });
    // A CSS resize ends with a pointerup, so this also persists a resize.
    fwin.addEventListener("pointerup", function () { saveWinGeom(); });
    makeDraggable(fwin, title);
    layer.appendChild(fwin);
    winMgr.wins[def.id] = fwin;
  });
  winMgr.built = true;
}

function dockIntoWindows() {
  WIN_DEFS.forEach(function (def) {
    var body = winMgr.wins[def.id].querySelector(".fwin-body");
    body.appendChild(winContentNode(def.id));
  });
}

function dockBack() {
  var main = document.querySelector("main.content");
  ["chat", "news", "board", "files", "servers"].forEach(function (id) {
    main.appendChild($("view-" + id));
  });
  document.querySelector(".body").appendChild($("usersPane"));
}

function focusWindow(fwin) {
  winMgr.topZ++;
  fwin.style.zIndex = winMgr.topZ;
  document.querySelectorAll(".fwin").forEach(function (w) {
    w.classList.remove("focused");
  });
  fwin.classList.add("focused");
}

function openWindow(id) {
  var fwin = winMgr.wins[id];
  if (!fwin) return;
  fwin.classList.remove("hidden-win");
  focusWindow(fwin);
  if (id === "chat") {
    var log = $("chatLog");
    log.scrollTop = log.scrollHeight;
    if (state.phase === "chat") $("msgInput").focus();
  }
}

function defaultWinGeom(id, index, layerW, layerH) {
  if (layerW <= 640) {
    return {
      x: 8,
      y: 8 + index * 28,
      w: layerW - 16,
      h: Math.round(layerH * 0.62)
    };
  }
  var w = id === "users" ? usersWinWidth(state.usersZoom) : 560;
  var h = id === "users" ? 430 : 420;
  return {
    x: 16 + index * 52,
    y: 16 + index * 44,
    w: Math.min(w, layerW - 32),
    h: Math.min(h, layerH - 32)
  };
}

function clampGeom(g, layerW, layerH) {
  var w = Math.max(240, Math.min(g.w || 400, layerW - 16));
  var h = Math.max(160, Math.min(g.h || 300, layerH - 16));
  var x = Math.max(-(w - 60), Math.min(g.x || 0, layerW - 60));
  var y = Math.max(0, Math.min(g.y || 0, layerH - 40));
  return { x: x, y: y, w: w, h: h };
}

function saveWinGeom() {
  var out = {};
  WIN_DEFS.forEach(function (def) {
    var fwin = winMgr.wins[def.id];
    if (!fwin) return;
    out[def.id] = {
      x: parseInt(fwin.style.left, 10) || 0,
      y: parseInt(fwin.style.top, 10) || 0,
      // Prefer the explicit style size: offsetWidth reads 0 while the
      // window layer is hidden in single window mode, which used to
      // save a 0 width and restore the window at the 400px fallback.
      w: parseInt(fwin.style.width, 10) || fwin.offsetWidth,
      h: parseInt(fwin.style.height, 10) || fwin.offsetHeight
    };
  });
  try { localStorage.setItem("hl_winpos", JSON.stringify(out)); } catch (e) {}
}

function loadWinGeom() {
  try {
    var raw = localStorage.getItem("hl_winpos");
    if (!raw) return {};
    var obj = JSON.parse(raw);
    return obj && typeof obj === "object" ? obj : {};
  } catch (e) { return {}; }
}

function makeDraggable(fwin, title) {
  title.addEventListener("pointerdown", function (e) {
    if (e.target.closest(".fwin-close")) return;
    focusWindow(fwin);
    var r = fwin.getBoundingClientRect();
    var layer = $("winLayer").getBoundingClientRect();
    winMgr.drag = {
      fwin: fwin,
      dx: e.clientX - r.left,
      dy: e.clientY - r.top,
      layer: layer
    };
    try { title.setPointerCapture(e.pointerId); } catch (err) {}
    e.preventDefault();
  });
  title.addEventListener("pointermove", function (e) {
    if (!winMgr.drag || winMgr.drag.fwin !== fwin) return;
    var layer = winMgr.drag.layer;
    var x = e.clientX - layer.left - winMgr.drag.dx;
    var y = e.clientY - layer.top - winMgr.drag.dy;
    x = Math.max(-(fwin.offsetWidth - 60), Math.min(x, layer.width - 60));
    y = Math.max(0, Math.min(y, layer.height - 40));
    fwin.style.left = x + "px";
    fwin.style.top = y + "px";
  });
  function endDrag() {
    if (!winMgr.drag || winMgr.drag.fwin !== fwin) return;
    winMgr.drag = null;
    saveWinGeom();
  }
  title.addEventListener("pointerup", endDrag);
  title.addEventListener("pointercancel", endDrag);
}

function enterWindowed() {
  buildWindows();
  dockIntoWindows();
  var layer = $("winLayer");
  var lw = layer.clientWidth || window.innerWidth;
  var lh = layer.clientHeight || window.innerHeight;
  var saved = loadWinGeom();
  WIN_DEFS.forEach(function (def, i) {
    var fwin = winMgr.wins[def.id];
    fwin.classList.remove("hidden-win");
    // Migrate a saved users window width left over from the old wide
    // pane defaults (370px at 1x, 520px at 2x), from the old 232px
    // fitted widths (254px at 1x, 486px at 2x), or from a save made
    // while the window layer was hidden (0) to the new fitted width.
    var savedGeom = saved[def.id];
    if (def.id === "users" && savedGeom && (savedGeom.w === 370 || savedGeom.w === 520 || savedGeom.w === 254 || savedGeom.w === 486 || savedGeom.w === 0)) savedGeom = null;
    var g = clampGeom(savedGeom || defaultWinGeom(def.id, i, lw, lh), lw, lh);
    fwin.style.left = g.x + "px";
    fwin.style.top = g.y + "px";
    fwin.style.width = g.w + "px";
    fwin.style.height = g.h + "px";
  });
  $("usersPane").classList.remove("open");
  openWindow(state.section);
}

function exitWindowed() {
  dockBack();
  selectSection(state.section);
}

function applyView(mode) {
  if (mode !== "windowed") mode = "single";
  var changed = state.view !== mode;
  state.view = mode;
  document.body.classList.toggle("view-windowed", mode === "windowed");
  if (changed) {
    if (mode === "windowed") enterWindowed();
    else exitWindowed();
  }
  try { localStorage.setItem("hl_view", mode); } catch (e) {}
  updateMenuChecks();
}

function loadView() {
  var saved = null;
  try { saved = localStorage.getItem("hl_view"); } catch (e) {}
  applyView(saved || "single");
}

function breakout() {
  applyView("windowed");
  openWindow(state.section);
  closeMenu();
}

// ---- connection ----

function clearTimers() {
  if (state.keepaliveTimer) { clearInterval(state.keepaliveTimer); state.keepaliveTimer = null; }
  if (state.retryTimer) { clearTimeout(state.retryTimer); state.retryTimer = null; }
  if (state.watchdogTimer) { clearTimeout(state.watchdogTimer); state.watchdogTimer = null; }
}

function stopKeepalive() {
  if (state.keepaliveTimer) { clearInterval(state.keepaliveTimer); state.keepaliveTimer = null; }
}

function setChatEnabled(on) {
  $("msgInput").disabled = !on;
  $("sendBtn").disabled = !on;
  if (on && state.section === "chat") $("msgInput").focus();
}

function connect() {
  clearTimers();
  state.buf = new Uint8Array(0);
  state.phase = "hello";
  state.agreed = false;
  // Fresh login re-announces the banner with tran 122. Keep the
  // current banner image until the new one arrives or fails.
  state.bannerType = null;
  state.bannerTid = null;
  closeBannerData();
  setStatusDot("busy", "Connecting...");
  // The connect URL is the server's own relay URL, unless this is a
  // proxy retry after that relay failed. The active URL is kept so
  // the banner download can derive its /htxf URL from it.
  var url = state.connectUrl || ((state.server && state.server.wsUrl) ? state.server.wsUrl : DEFAULT_SERVER.wsUrl);
  state.activeWsUrl = url;
  var ws;
  try {
    ws = new WebSocket(url);
  } catch (e) {
    connectFailed("Could not open the socket.");
    return;
  }
  ws.binaryType = "arraybuffer";
  state.ws = ws;
  // Watchdog: if the hello or login never completes, close the socket so
  // the close handler can report it. A server with no web relay lands
  // here and gets the relay notice instead of a retry loop.
  state.watchdogTimer = setTimeout(function () {
    if ((state.phase === "hello" || state.phase === "login") && state.ws === ws) {
      try { ws.close(); } catch (e) {}
    }
  }, CONNECT_WATCHDOG_MS);
  ws.onopen = function () {
    var hello = new Uint8Array(12);
    hello.set(enc.encode("TRTPHOTL"), 0);
    var dv = new DataView(hello.buffer);
    dv.setUint16(8, 1);
    dv.setUint16(10, 2);
    ws.send(hello);
  };
  ws.onmessage = function (ev) {
    var data = new Uint8Array(ev.data);
    state.buf = concatBuf(state.buf, data);
    drainBuffer();
  };
  ws.onerror = function () {
    // The close handler reports it; browsers give no detail here.
  };
  ws.onclose = function () {
    if (state.ws !== ws) return; // an old socket, already replaced
    if (state.watchdogTimer) { clearTimeout(state.watchdogTimer); state.watchdogTimer = null; }
    var wasChat = state.phase === "chat";
    var wasWant = state.wantConnect;
    state.phase = "idle";
    setChatEnabled(false);
    stopKeepalive();
    setStatusDot("", "Disconnected");
    if (!wasWant) return;
    if (wasChat) {
      notify("conn", "Connection lost. Retrying...");
      scheduleRetry("Connection lost.");
    } else if (state.server && !state.server.isDefault) {
      // A server we tried that never got past login has no usable
      // relay of its own. Try the proxy relay once before giving
      // up. If the proxy was already tried (or is off and refused),
      // show the relay notice.
      if (!state.proxyAttempt) {
        state.proxyAttempt = true;
        state.connectUrl = proxyUrlFor(state.server);
        state.retryDelay = 2000;
        connect();
        return;
      }
      state.wantConnect = false;
      showRelayNotice(state.server);
    } else {
      connectFailed("Connection closed before login finished.");
    }
  };
}

function drainBuffer() {
  // Hello reply first: 8 bytes, TRTP + uint32 error.
  if (state.phase === "hello") {
    if (state.buf.length < 8) return;
    var head = dec.decode(state.buf.slice(0, 4));
    var dv = new DataView(state.buf.buffer, state.buf.byteOffset, 8);
    var err = dv.getUint32(4);
    state.buf = state.buf.slice(8);
    if (head !== "TRTP" || err !== 0) {
      connectFailed("Server refused the hello.");
      closeSocket();
      return;
    }
    state.phase = "login";
    sendLogin();
  }
  // Then transactions.
  while (true) {
    var tran = parseOneTran();
    if (!tran) return;
    handleTran(tran);
    if (state.phase === "idle") return;
  }
}

function sendLogin() {
  var login = state.isGuest ? "guest" : state.loginName;
  var pass = state.isGuest ? "" : state.password;
  sendTran(107, [
    field(102, encodeWire(state.nick)),
    field(104, u16(state.icon)),
    field(105, obfuscate(enc.encode(login))),
    field(106, obfuscate(enc.encode(pass)))
  ]);
}

function handleTran(tran) {
  // User list entries ride on any transaction, including the login reply.
  var entries = tran.fields.get(300);
  if (entries) {
    for (var i = 0; i < entries.length; i++) {
      var u = parseUserEntry(entries[i]);
      if (u) {
        if (u.name === state.nick && state.myId === null) state.myId = u.id;
        state.users.set(u.id, u);
      }
    }
    renderUsers();
  }

  if (tran.type === 0 && tran.isReply) {
    // A file reply (list, download, upload) is matched by its tid.
    var fileCb = filePendingReplies[tran.tid];
    if (fileCb) {
      delete filePendingReplies[tran.tid];
      fileCb(tran);
      return;
    }
    if (state.bannerTid !== null && tran.tid === state.bannerTid) {
      state.bannerTid = null;
      handleBannerReply(tran);
      return;
    }
    if (state.phase === "login") {
      if (tran.err !== 0) {
        var msg = firstField(tran, 100);
        loginFailed(msg ? cleanName(decodeWire(msg)) : "Login failed, error " + tran.err + ".");
        return;
      }
      var nameField = firstField(tran, 162);
      if (nameField) {
        state.serverName = cleanName(decodeWire(nameField));
        setServerDisplayName(state.serverName);
      }
    }
    return;
  }

  if (tran.type === 354) {
    // User access bits. Field 110 is an 8-byte bitmap: bit i sits
    // at byte i/8, mask 1 << (7 - i%8). UploadFile is bit 1,
    // UploadAnywhere is bit 25. The server is still the authority
    // on every upload; these bits only decide whether the Upload
    // button is offered.
    var bits = firstField(tran, 110);
    if (bits && bits.length >= 8) {
      var hasBit = function (n) {
        return (bits[Math.floor(n / 8)] & (1 << (7 - (n % 8)))) !== 0;
      };
      state.canUpload = hasBit(1);
      state.canUploadAnywhere = hasBit(25);
      updateUploadBtn();
    }
    return;
  }

  if (tran.type === 109) { // agreement
    var text = firstField(tran, 101);
    showAgreement(text ? dec.decode(text) : "");
    return;
  }

  if (tran.type === 122) { // server banner announcement
    // The server sends this in reply to tran 121 (agreement accepted),
    // so it arrives after agree() runs. Ask for the banner now.
    var bt = firstField(tran, 152);
    if (bt && bt.length) {
      try { state.bannerType = dec.decode(bt); } catch (e) { state.bannerType = null; }
    }
    requestBanner();
    return;
  }

  if (tran.type === 301) { // user joined or changed
    if (!entries) {
      var nameF = firstField(tran, 102);
      var idF = firstField(tran, 103);
      var iconF = firstField(tran, 104);
      if (nameF && idF && idF.length >= 2) {
        var dv = new DataView(idF.buffer, idF.byteOffset, idF.byteLength);
        var icon = iconF && iconF.length >= 2 ?
          new DataView(iconF.buffer, iconF.byteOffset, iconF.byteLength).getUint16(0) : 0;
        var joined = { id: dv.getUint16(0), icon: icon, name: cleanName(decodeWire(nameF)) };
        var isNew = !state.users.has(joined.id);
        state.users.set(joined.id, joined);
        renderUsers();
        if (isNew && state.phase === "chat") notify("join", joined.name + " joined.");
      }
    } else if (state.phase === "chat") {
      for (var k = 0; k < entries.length; k++) {
        var ju = parseUserEntry(entries[k]);
        if (ju) notify("join", ju.name + " joined.");
      }
    }
    return;
  }

  if (tran.type === 302) { // user left
    var idF2 = firstField(tran, 103);
    if (idF2 && idF2.length >= 2) {
      var dv2 = new DataView(idF2.buffer, idF2.byteOffset, idF2.byteLength);
      var uid = dv2.getUint16(0);
      var gone = state.users.get(uid);
      state.users.delete(uid);
      renderUsers();
      if (gone && state.phase === "chat") notify("leave", gone.name + " left.");
    }
    return;
  }

  if (tran.type === 106) { // chat message
    var data = firstField(tran, 101);
    if (!data) return;
    var line = decodeWire(data).trim();
    if (!line) return;
    var m = CHAT_RE.exec(line);
    var speaker, text;
    if (m) { speaker = cleanName(m[1].trim()); text = m[2].trim(); }
    else { speaker = ""; text = line; }
    if (speaker) {
      addChatMessage(speaker, text);
      if (state.section !== "chat" || document.hidden) {
        notify("chat", speaker + ": " + text);
      }
    } else {
      addSysLine(text);
    }
    return;
  }

  if (tran.type === 104) { // server message, or a private message
    var sdata = firstField(tran, 101);
    if (!sdata) return;
    var stext = decodeWire(sdata).trim();
    if (!stext) return;
    var sender = firstField(tran, 102);
    if (sender && sender.length) addSysLine(cleanName(decodeWire(sender)) + ": " + stext, "srvline");
    else addSysLine(stext, "srvline");
    return;
  }
}

function showAgreement(text) {
  if (state.watchdogTimer) { clearTimeout(state.watchdogTimer); state.watchdogTimer = null; }
  state.phase = "agreement";
  $("agreeText").textContent = text;
  $("agreeModal").classList.add("show");
  setStatusDot("busy", "Agreement");
}

function agree() {
  $("agreeModal").classList.remove("show");
  sendTran(121, [field(102, encodeWire(state.nick)), field(104, u16(state.icon))]);
  state.phase = "chat";
  state.agreed = true;
  state.retryDelay = 2000;
  setChatEnabled(true);
  setStatusDot("on", "Connected as " + state.nick);
  updateIdentityBtn();
  recordRecent(state.server); // a successful connect makes it a recent server
  notify("conn", "Connected as " + state.nick + " on " + state.serverName + ".");
  addSysLine("You joined " + state.serverName + " as " + state.nick + ".");
  sendTran(300, []);
  requestBanner();
  renderFiles();
  state.keepaliveTimer = setInterval(function () {
    sendTran(500, []);
  }, KEEPALIVE_MS);
}

function disagree() {
  $("agreeModal").classList.remove("show");
  state.wantConnect = false;
  closeSocket();
  state.phase = "idle";
  setChatEnabled(false);
  setStatusDot("", "Disconnected");
  showLogin();
}

function closeSocket() {
  if (state.ws) {
    try { state.ws.close(); } catch (e) {}
    state.ws = null;
  }
}

function connectFailed(msg) {
  notify("conn", msg + " Retrying...");
  scheduleRetry(msg);
}

function scheduleRetry(msg) {
  if (!state.wantConnect) return;
  var delay = state.retryDelay;
  state.retryDelay = Math.min(state.retryDelay * 2, 30000);
  setStatusDot("busy", msg + " Next try in " + Math.round(delay / 1000) + "s. The server allows one new connection every 2 seconds.");
  clearTimeout(state.retryTimer);
  state.retryTimer = setTimeout(function () {
    if (state.wantConnect) connect();
  }, delay);
}

function loginFailed(msg) {
  state.wantConnect = false;
  closeSocket();
  state.phase = "idle";
  state.password = "";
  setChatEnabled(false);
  setStatusDot("", "Login failed");
  $("loginErr").textContent = msg;
  showLogin();
}

function disconnect(showLoginAfter) {
  state.wantConnect = false;
  state.changingIdentity = false;
  state.proxyAttempt = false;
  state.connectUrl = null;
  state.activeWsUrl = null;
  clearTimers();
  stopKeepalive();
  closeSocket();
  clearBanner();
  clearFiles();
  state.phase = "idle";
  state.password = "";
  state.users.clear();
  state.myId = null;
  state.nick = "";
  renderUsers();
  updateIdentityBtn();
  setChatEnabled(false);
  setStatusDot("", "Disconnected");
  notify("conn", "Disconnected.");
  if (showLoginAfter !== false) showLogin();
}

function showLogin() {
  var srv = state.server || DEFAULT_SERVER;
  if (state.changingIdentity) {
    $("loginNote").textContent = "Change your nickname and icon. Connecting will disconnect your current session and reconnect you with the new identity.";
  } else {
    $("loginNote").textContent = "Log in to " + srv.name + " (" + srv.address + ":" + srv.port + "). Guest login is open, no account needed to visit. Your password is never stored anywhere.";
  }
  $("loginModal").classList.add("show");
  updateLoginPreview();
  $("nickInput").focus();
}

function hideLogin() {
  $("loginModal").classList.remove("show");
  $("loginErr").textContent = "";
}

function startConnect() {
  var nick = $("nickInput").value.trim();
  if (!nick) nick = "Guest";
  // Changing identity mid-session: drop the current connection first,
  // then connect with the new nickname and icon. disconnect(false)
  // closes the socket without reopening the login modal.
  if (state.changingIdentity) {
    state.changingIdentity = false;
    if (state.phase !== "idle") disconnect(false);
  }
  state.nick = nick;
  var mode = document.querySelector('input[name="loginMode"]:checked');
  state.isGuest = !mode || mode.value === "guest";
  if (state.isGuest) {
    state.loginName = "guest";
    state.password = "";
  } else {
    state.loginName = $("loginInput").value.trim();
    state.password = $("passInput").value;
    if (!state.loginName) {
      $("loginErr").textContent = "Enter your login name.";
      return;
    }
  }
  try {
    localStorage.setItem("hl_nick", nick);
    localStorage.setItem("hl_icon", String(state.icon));
  } catch (e) {}
  state.wantConnect = true;
  state.retryDelay = 2000;
  state.users.clear();
  state.myId = null;
  renderUsers();
  updateIdentityBtn();
  hideLogin();
  connect();
}

function sendChat() {
  var input = $("msgInput");
  var text = input.value;
  if (!text.trim()) return;
  if (state.phase !== "chat") return;
  if (sendTran(105, [field(101, encodeWire(text))])) {
    input.value = "";
    input.focus();
  }
}

// ---- login form: icon picker over the full HLWiki archive ----

function parseCsvLine(line) {
  var out = [];
  var cur = "";
  var inQ = false;
  for (var i = 0; i < line.length; i++) {
    var c = line[i];
    if (inQ) {
      if (c === '"') {
        if (line[i + 1] === '"') { cur += '"'; i++; }
        else inQ = false;
      } else cur += c;
    } else if (c === '"') {
      inQ = true;
    } else if (c === ',') {
      out.push(cur);
      cur = "";
    } else cur += c;
  }
  out.push(cur);
  return out;
}

function loadIconIndex() {
  fetch("ik0ns.csv", { cache: "no-store" })
    .then(function (r) {
      if (!r.ok) throw new Error("HTTP " + r.status);
      return r.text();
    })
    .then(function (text) {
      var lines = text.split(/\r?\n/);
      if (!lines.length) throw new Error("empty index");
      var header = parseCsvLine(lines[0]);
      var idx = {};
      header.forEach(function (h, i) { idx[h.trim()] = i; });
      var list = [];
      for (var i = 1; i < lines.length; i++) {
        if (!lines[i].trim()) continue;
        var cols = parseCsvLine(lines[i]);
        var id = parseInt(cols[idx.id], 10);
        if (isNaN(id) || id < 0) continue; // negative ids are not usable Hotline icons
        list.push({
          id: id,
          text: cols[idx.text] || "",
          tags: cols[idx.tags] || "",
          colors: cols[idx.colors] || "",
          width: parseInt(cols[idx.width], 10) || 16,
          height: parseInt(cols[idx.height], 10) || 16
        });
      }
      state.iconIndex = list;
      buildColorOptions();
      var found = false;
      for (var k = 0; k < list.length; k++) {
        if (list[k].id === state.icon) { found = true; break; }
      }
      if (!found) state.icon = DEFAULT_ICON;
      state.iconPage = 0;
      renderIconPage();
      renderUsers(); // the icon sizes are known now, so banner rows settle
      updateIdentityBtn();
    })
    .catch(function () {
      var grid = $("iconGrid");
      grid.innerHTML = "";
      var err = document.createElement("div");
      err.className = "note";
      err.style.padding = "8px";
      err.textContent = "Could not load the icon list. You can still connect with the default icon.";
      grid.appendChild(err);
      $("iconPageInfo").textContent = "";
      $("iconCount").textContent = "";
    });
}

function buildColorOptions() {
  var counts = {};
  state.iconIndex.forEach(function (ic) {
    ic.colors.split(";").forEach(function (c) {
      c = c.trim().toLowerCase();
      if (c) counts[c] = (counts[c] || 0) + 1;
    });
  });
  var top = Object.keys(counts).sort(function (a, b) {
    return counts[b] - counts[a];
  }).slice(0, 12);
  var sel = $("iconColor");
  while (sel.options.length > 1) sel.remove(1);
  top.forEach(function (c) {
    var o = document.createElement("option");
    o.value = c;
    o.textContent = c.charAt(0).toUpperCase() + c.slice(1);
    sel.appendChild(o);
  });
}

function iconFiltered() {
  var q = state.iconQuery.trim().toLowerCase();
  var color = state.iconColor;
  return state.iconIndex.filter(function (ic) {
    if (color) {
      var has = false;
      ic.colors.split(";").forEach(function (c) {
        if (c.trim().toLowerCase() === color) has = true;
      });
      if (!has) return false;
    }
    if (!q) return true;
    if (String(ic.id).indexOf(q) !== -1) return true;
    if (ic.text.toLowerCase().indexOf(q) !== -1) return true;
    if (ic.tags.toLowerCase().indexOf(q) !== -1) return true;
    return false;
  });
}

function renderIconPage() {
  var grid = $("iconGrid");
  grid.innerHTML = "";
  var filtered = iconFiltered();
  var pages = Math.max(1, Math.ceil(filtered.length / ICON_PAGE_SIZE));
  if (state.iconPage >= pages) state.iconPage = pages - 1;
  if (state.iconPage < 0) state.iconPage = 0;
  var start = state.iconPage * ICON_PAGE_SIZE;
  var slice = filtered.slice(start, start + ICON_PAGE_SIZE);
  if (!slice.length) {
    var none = document.createElement("div");
    none.className = "note";
    none.style.padding = "8px";
    none.textContent = "No icons match that search.";
    grid.appendChild(none);
  }
  slice.forEach(function (ic) {
    var b = document.createElement("button");
    b.type = "button";
    b.className = "icon-pick" + (ic.id === state.icon ? " sel" : "");
    b.title = "Icon " + ic.id + (ic.text ? " - " + ic.text : "");
    b.dataset.icon = String(ic.id);
    var img = document.createElement("img");
    img.src = "icons/" + ic.id + ".png";
    img.alt = "Icon " + ic.id;
    img.loading = "lazy";
    img.onerror = function () { img.style.visibility = "hidden"; };
    var label = document.createElement("span");
    label.className = "iid";
    label.textContent = String(ic.id);
    b.appendChild(img);
    b.appendChild(label);
    b.addEventListener("click", function () {
      state.icon = ic.id;
      grid.querySelectorAll(".icon-pick").forEach(function (el) {
        el.classList.toggle("sel", el.dataset.icon === String(ic.id));
      });
      updateIdentityBtn();
      updateLoginPreview();
    });
    grid.appendChild(b);
  });
  $("iconPageInfo").textContent = filtered.length ?
    ("Showing " + (start + 1) + "-" + Math.min(start + ICON_PAGE_SIZE, filtered.length) + " of " + filtered.length) :
    "";
  $("iconCount").textContent = state.iconIndex.length ?
    (state.iconIndex.length.toLocaleString() + " icons in the archive.") : "";
  $("iconPrevBtn").disabled = state.iconPage <= 0;
  $("iconNextBtn").disabled = state.iconPage >= pages - 1;
}

function initIconPicker() {
  var saved = null;
  try { saved = localStorage.getItem("hl_icon"); } catch (e) {}
  if (saved) {
    var n = parseInt(saved, 10);
    if (!isNaN(n) && n >= 0 && n <= 65535) state.icon = n;
  }
  var searchTimer = null;
  $("iconSearch").addEventListener("input", function () {
    if (searchTimer) clearTimeout(searchTimer);
    searchTimer = setTimeout(function () {
      state.iconQuery = $("iconSearch").value;
      state.iconPage = 0;
      renderIconPage();
    }, 150);
  });
  $("iconColor").addEventListener("change", function () {
    state.iconColor = $("iconColor").value;
    state.iconPage = 0;
    renderIconPage();
  });
  $("iconPrevBtn").addEventListener("click", function () {
    if (state.iconPage > 0) { state.iconPage--; renderIconPage(); }
  });
  $("iconNextBtn").addEventListener("click", function () {
    state.iconPage++;
    renderIconPage();
  });
  loadIconIndex();
}

function initLoginForm() {
  try {
    var nick = localStorage.getItem("hl_nick");
    if (nick) $("nickInput").value = nick;
  } catch (e) {}
  document.querySelectorAll('input[name="loginMode"]').forEach(function (r) {
    r.addEventListener("change", function () {
      $("accountFields").style.display =
        document.querySelector('input[name="loginMode"]:checked').value === "account" ? "block" : "none";
    });
  });
  $("connectBtn").addEventListener("click", startConnect);
  $("nickInput").addEventListener("input", updateLoginPreview);
  $("nickInput").addEventListener("keydown", function (e) {
    if (e.key === "Enter") startConnect();
  });
  $("passInput").addEventListener("keydown", function (e) {
    if (e.key === "Enter") startConnect();
  });
  $("loginInput").addEventListener("keydown", function (e) {
    if (e.key === "Enter") startConnect();
  });
}

// ---- wire up the window ----

function init() {
  initIconPicker();
  initLoginForm();
  loadServers();
  loadRecents();
  renderServers();
  renderUsers();
  renderNotifs();
  updateIdentityBtn();
  updateLoginPreview();
  setServerDisplayName(DEFAULT_SERVER.name);
  loadSkin();
  loadView();
  loadUsersZoom();
  selectSection("chat");

  document.querySelectorAll(".section").forEach(function (b) {
    b.addEventListener("click", function () {
      if (b.dataset.section === "users") {
        if (state.view === "windowed") openWindow("users");
        return;
      }
      onSectionClick(b.dataset.section);
    });
  });
  document.querySelectorAll(".bottomnav button").forEach(function (b) {
    b.addEventListener("click", function () { onSectionClick(b.dataset.section); });
  });

  $("sendBtn").addEventListener("click", sendChat);
  $("msgInput").addEventListener("keydown", function (e) {
    if (e.key === "Enter") sendChat();
  });

  $("searchInput").addEventListener("input", scheduleSearch);
  $("searchInput").addEventListener("keydown", function (e) {
    if (e.key === "Escape") {
      $("searchInput").value = "";
      closeSearch();
    }
  });
  $("searchInput").addEventListener("focus", function () {
    if ($("searchInput").value.trim()) scheduleSearch();
  });

  // The Servers filter box filters all three groups: bookmarks,
  // recents, and the Directory.
  $("dirFilter").addEventListener("input", function () {
    renderServers();
  });
  $("dirRetryBtn").addEventListener("click", function () {
    fetchDirectory(true);
  });

  $("addServerBtn").addEventListener("click", handleAddServer);
  $("addServerAddr").addEventListener("keydown", function (e) {
    if (e.key === "Enter") handleAddServer();
  });

  $("bellBtn").addEventListener("click", function (e) {
    e.stopPropagation();
    toggleBell();
  });
  $("menuBtn").addEventListener("click", function (e) {
    e.stopPropagation();
    toggleMenu();
  });
  document.querySelectorAll("#menuPanel .menu-item[data-skin]").forEach(function (el) {
    el.addEventListener("click", function () {
      applySkin(el.dataset.skin);
      closeMenu();
    });
  });
  document.querySelectorAll("#menuPanel .menu-item[data-view]").forEach(function (el) {
    el.addEventListener("click", function () {
      applyView(el.dataset.view);
      closeMenu();
    });
  });
  document.querySelectorAll("#menuPanel .menu-item[data-win]").forEach(function (el) {
    el.addEventListener("click", function () {
      var id = el.dataset.win;
      if (state.view !== "windowed") applyView("windowed");
      if (id === "servers") fetchDirectory(false);
      openWindow(id);
      closeMenu();
    });
  });
  $("breakoutBtn").addEventListener("click", breakout);
  document.addEventListener("click", function (e) {
    var panel = $("bellPanel");
    if (panel.classList.contains("show") && !panel.contains(e.target)) {
      panel.classList.remove("show");
    }
    var menu = $("menuPanel");
    if (menu.classList.contains("show") && !menu.contains(e.target) &&
        e.target !== $("menuBtn") && !$("menuBtn").contains(e.target)) {
      menu.classList.remove("show");
    }
    var sp = $("searchPanel");
    if (sp.classList.contains("show") && !sp.contains(e.target) &&
        e.target !== $("searchInput")) {
      sp.classList.remove("show");
    }
    if ($("usersPane").classList.contains("open") &&
        !$("usersPane").contains(e.target) && e.target !== $("usersToggle") &&
        !$("usersToggle").contains(e.target)) {
      $("usersPane").classList.remove("open");
    }
  });
  document.addEventListener("keydown", function (e) {
    if (e.key === "Escape") {
      $("bellPanel").classList.remove("show");
      $("menuPanel").classList.remove("show");
      $("searchPanel").classList.remove("show");
      $("aboutModal").classList.remove("show");
      $("usersPane").classList.remove("open");
    }
  });
  $("bellClearBtn").addEventListener("click", function () {
    state.notifs = [];
    state.unread = 0;
    renderNotifs();
  });

  $("aboutFab").addEventListener("click", function () {
    $("aboutModal").classList.add("show");
  });
  $("aboutOkBtn").addEventListener("click", function () {
    $("aboutModal").classList.remove("show");
  });

  // Change nickname/icon while logged in: reopen the login modal
  // pre-filled with the current nickname and icon. Connect then drops
  // the old session and reconnects with the new identity (see
  // startConnect). The guest/account radio is untouched.
  $("changeIdentityBtn").addEventListener("click", function () {
    if (!state.nick) return;
    state.changingIdentity = true;
    $("nickInput").value = state.nick;
    // Jump the grid to the page holding the current icon, if it is in
    // the current filter, so the selection is visible.
    var filtered = iconFiltered();
    for (var i = 0; i < filtered.length; i++) {
      if (filtered[i].id === state.icon) {
        state.iconPage = Math.floor(i / ICON_PAGE_SIZE);
        break;
      }
    }
    renderIconPage();
    showLogin();
  });

  $("disconnectBtn").addEventListener("click", function () {
    if (state.phase !== "idle") disconnect();
  });
  $("disconnectTopBtn").addEventListener("click", function () {
    if (state.phase !== "idle") disconnect();
  });

  $("usersToggle").addEventListener("click", function (e) {
    e.stopPropagation();
    if (state.view === "windowed") {
      openWindow("users");
    } else {
      $("usersPane").classList.toggle("open");
    }
  });

  $("zoomFab").addEventListener("click", function (e) {
    e.stopPropagation();
    applyUsersZoom(state.usersZoom >= ZOOM_MAX ? ZOOM_MIN : ZOOM_MAX);
  });

  $("agreeBtn").addEventListener("click", agree);
  $("disagreeBtn").addEventListener("click", disagree);

  // Files section: upload picker, refresh, and drag-and-drop.
  var upBtn = $("fileUploadBtn");
  var upInput = $("fileUploadInput");
  if (upBtn && upInput) {
    upBtn.addEventListener("click", function () { upInput.click(); });
    upInput.addEventListener("change", function () {
      var files = upInput.files;
      for (var i = 0; i < files.length; i++) startFileUpload(files[i], uploadTargetPath());
      upInput.value = "";
    });
  }
  var refreshBtn = $("fileRefreshBtn");
  if (refreshBtn) {
    refreshBtn.addEventListener("click", function () {
      if (state.phase !== "chat") return;
      state.fileCache = {};
      fetchFileList([]);
    });
  }
  var previewCloseBtn = $("filePreviewCloseBtn");
  if (previewCloseBtn) {
    previewCloseBtn.addEventListener("click", function () {
      state.fileSelected = null;
      clearFilePreview();
      renderFiles();
    });
  }
  var list = $("fileList");
  if (list) {
    ["dragenter", "dragover"].forEach(function (ev) {
      list.addEventListener(ev, function (e) {
        e.preventDefault();
        list.classList.add("file-drop");
      });
    });
    ["dragleave", "drop"].forEach(function (ev) {
      list.addEventListener(ev, function (e) {
        e.preventDefault();
        list.classList.remove("file-drop");
      });
    });
    list.addEventListener("drop", function (e) {
      var files = e.dataTransfer && e.dataTransfer.files;
      if (!files || !files.length) return;
      if (state.phase !== "chat") return;
      if (!uploadAllowedHere().ok) return;
      for (var i = 0; i < files.length; i++) startFileUpload(files[i], uploadTargetPath());
    });
  }

  addSysLine("Welcome to Hotline 2.0. Log in to start chatting.");
  showLogin();
}

document.addEventListener("DOMContentLoaded", init);
