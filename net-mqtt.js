/* 水果寶物大作戰（GitHub 版）連線層
 *
 * 作品版把房間存在 Claude 作品的共用資料庫；GitHub Pages 只能放網頁、沒有資料庫，
 * 所以改用免費的公開 MQTT 伺服器當中繼站：不用註冊、不用帳號，手機打開網址就能連。
 *
 * - 同時連三台（EMQX、HiveMQ、Eclipse）：寫資料每台都送，收到哪一台的都算，其中一台掛了照樣能玩。
 *   Eclipse 走 443 埠（和一般網頁一樣），只開放網頁埠的 Wi-Fi 也連得上；大家至少都會連上這一台。
 * - 每份資料（房間、每個人的動作紀錄）是一個主題的「保留訊息」，新的蓋掉舊的；
 *   後進來的人一訂閱，伺服器就把最新那份給他。每份都帶版本號，晚到的舊資料不會蓋掉新的。
 * - 在線名單：每人每 5 秒報一次「我還在」，16 秒沒報算不在（切到別的畫面放寬到 150 秒）。
 * - 給遊戲的用法和作品版一樣（db.doc／db.collection／room.join），遊戲規則不用改。
 *
 * 公開伺服器上的訊息別人也收得到，所以只傳名字和棋步。
 * 連線元件（vendor/mqtt.min.js）等到第一次用連線才下載，只玩單人不會載。
 */
(function () {
  'use strict';

  const ROOT = 'fruitbattle-tw-7c4e/v5/';
  const DOC = ROOT + 'd/';
  const PRES = ROOT + 'p/';
  const BROKERS = (Array.isArray(window.FB_BROKERS) && window.FB_BROKERS.length) ? window.FB_BROKERS : [
    { name: 'EMQX', url: 'wss://broker.emqx.io:8084/mqtt' },
    { name: 'HiveMQ', url: 'wss://broker.hivemq.com:8884/mqtt' },
    { name: 'Eclipse', url: 'wss://mqtt.eclipseprojects.io:443/mqtt' },
  ];
  const LIB = window.FB_MQTT_LIB || 'vendor/mqtt.min.js';
  const T = Object.assign({
    grace: 700,           // 訂閱確認後，再等多久收保留訊息
    missWait: 3000,       // 訂閱好了還是沒有這份資料：再多等一下才當作沒有
    linger: 4000,         // 不再訂閱的資料多留幾秒，馬上又訂閱時不會短暫變成「沒有」
    hb: 5000,             // 在線心跳
    ttl: 16000,           // 多久沒心跳算不在
    ttlHidden: 150000,    // 切到別的畫面：放寬
    joinWait: 1200,       // 進房時等大家回報在線
    opTimeout: 10000,     // 讀取多久沒回應算連不上
    writeTimeout: 12000,  // 寫入多久沒有伺服器收到算失敗（資料還是會在連上後補送）
    refresh: 120000,      // 自己寫過的資料多久重送一次（伺服器重開會掉資料）
    keep: 90 * 60e3,      // 寫過 90 分鐘內的才重送
    resend: 1500,         // 連上後隔多久補送自己的資料
  }, window.FB_NET_TIMING || {});

  const now = () => Date.now();
  const sleep = ms => new Promise(r => setTimeout(r, ms));
  const dec = new TextDecoder();
  const clone = v => (v === undefined ? undefined : JSON.parse(JSON.stringify(v)));
  const fail = code => Object.assign(new Error(code), { code });
  function rid(n) {
    const a = new Uint8Array(n);
    try { crypto.getRandomValues(a); } catch (e) { for (let i = 0; i < n; i++) a[i] = Math.floor(Math.random() * 256); }
    return Array.from(a, b => 'abcdefghijkmnpqrstuvwxyz23456789'[b & 31]).join('');
  }
  const box = get => ({
    get(k) { try { return get().getItem(k); } catch (e) { return null; } },
    set(k, v) { try { get().setItem(k, v); } catch (e) { /* 無痕視窗等情況存不了就算了 */ } },
  });
  const LS = box(() => localStorage), SS = box(() => sessionStorage);
  // 主題比對（+ 一層、# 之後全部）
  function match(filter, topic) {
    const f = filter.split('/'), t = topic.split('/');
    for (let i = 0; i < f.length; i++) {
      if (f[i] === '#') return true;
      if (i >= t.length || (f[i] !== '+' && f[i] !== t[i])) return false;
    }
    return f.length === t.length;
  }

  /* ---------- 玩家代號：同一個瀏覽器記住；同時開第二個分頁（或複製分頁）就換一個 ---------- */
  let uid = '';
  async function pickUid() {
    const ok = s => /^[a-z0-9]{8,24}$/.test(s || '');
    let base = LS.get('fruitbattle.uid');
    if (!ok(base)) { base = 'u' + rid(11); LS.set('fruitbattle.uid', base); }
    let cand = SS.get('fruitbattle.tabuid');
    if (!ok(cand)) cand = base;
    if (typeof BroadcastChannel === 'function') {
      const bc = new BroadcastChannel('fruitbattle-tabs');
      const nonce = rid(8);
      const taken = await new Promise(res => {
        const on = e => { const m = e.data || {}; if (m.a === 'mine' && m.uid === cand && m.nonce === nonce) { clearTimeout(t); bc.removeEventListener('message', on); res(true); } };
        const t = setTimeout(() => { bc.removeEventListener('message', on); res(false); }, 250);
        bc.addEventListener('message', on);
        bc.postMessage({ q: 'who', uid: cand, nonce });
      });
      if (taken) cand = 'u' + rid(11);
      bc.addEventListener('message', e => { const m = e.data || {}; if (m.q === 'who' && m.uid === uid) bc.postMessage({ a: 'mine', uid, nonce: m.nonce }); });
    }
    SS.set('fruitbattle.tabuid', cand);
    return cand;
  }

  /* ---------- 連線元件：第一次要連線時才下載 ---------- */
  let libJob = null, libFailed = false;
  function loadLib() {
    if (window.mqtt) return Promise.resolve();
    if (libJob) return libJob;
    libJob = new Promise((resolve, reject) => {
      const s = document.createElement('script');
      s.src = LIB;
      s.async = true;
      s.onload = () => (window.mqtt ? resolve() : reject(fail('nolib')));
      s.onerror = () => reject(fail('nolib'));
      document.head.appendChild(s);
    }).then(() => { libFailed = false; emitStatus(); }, e => { libJob = null; libFailed = true; emitStatus(); throw e; });
    return libJob;
  }

  /* ---------- 兩台伺服器的連線 ---------- */
  const conns = BROKERS.map(b => ({ name: b.name, url: b.url, client: null, up: false, upAt: 0 }));
  let started = false, starting = null, anyUpSince = 0, downSince = now();
  const statusCbs = new Set();
  function status() {
    const up = conns.filter(c => c.up).length;
    return { started, libFailed, up, total: conns.length, stableMs: up ? now() - anyUpSince : 0, downMs: up ? 0 : now() - downSince, names: conns.filter(c => c.up).map(c => c.name) };
  }
  function emitStatus() { const s = status(); statusCbs.forEach(cb => { try { cb(s); } catch (e) { console.error(e); } }); }

  function ensureStarted() {
    if (started) return Promise.resolve();
    if (starting) return starting;
    starting = loadLib().then(() => {
      if (started) return;
      started = true;
      downSince = now();
      conns.forEach(connect);
      // 沒連上、也沒在重試的連線叫它重連（每 10 秒看一次；切回畫面、網路恢復時馬上看）
      const wake = () => conns.forEach(c => {
        const cl = c.client;
        if (cl && !cl.connected && !cl.reconnecting && !cl.reconnectTimer && !cl.disconnecting) { try { cl.reconnect(); } catch (e) { /* 等下一次 */ } }
      });
      setInterval(wake, 10000);
      document.addEventListener('visibilitychange', () => { if (!document.hidden) { back(); wake(); } });
      window.addEventListener('online', wake);
      // 關掉分頁：先說再見，之後就不再報在線（瀏覽器關分頁時還會補一個「切到背景」，不能讓它蓋掉再見）
      window.addEventListener('pagehide', () => { groups.forEach(g => sendHb(g, { bye: 1 })); leaving = true; });
      window.addEventListener('pageshow', e => { if (e.persisted) back(); });
      setInterval(refreshOwn, T.refresh);
      emitStatus();
    }).finally(() => { starting = null; });
    return starting;
  }
  function connect(c) {
    let cl;
    try {
      cl = window.mqtt.connect(c.url, {
        protocolVersion: 4, clean: true, keepalive: 25, reconnectPeriod: 3000, connectTimeout: 10000,
        clientId: 'fb' + uid.slice(1, 9) + rid(6), resubscribe: false, queueQoSZero: false,
        reconnectOnConnackError: true,   // 伺服器一時拒絕（忙線等）也要繼續重試
      });
    } catch (e) { console.warn(c.name, e); return; }
    c.client = cl;
    cl.on('connect', () => onUp(c));
    cl.on('close', () => onDown(c));
    cl.on('offline', () => onDown(c));
    cl.on('error', e => console.warn(`[${c.name}]`, e && e.message));
    cl.on('message', (topic, payload) => onMessage(topic, payload));
  }
  function onUp(c) {
    const wasNone = !conns.some(x => x.up);
    c.up = true; c.upAt = now();
    if (wasNone) {
      anyUpSince = now();
      // 自己剛才整個斷線：在線名單從現在重新算，免得一連上就把大家當成不在
      groups.forEach(g => g.peers.forEach(p => { if (!p.gone) p.at = now(); }));
    }
    subs.forEach((s, filter) => subscribeOn(c, filter, s));
    groups.forEach(g => sendHb(g, { ask: 1 }, c));
    // 斷線前沒送到的舊資料會先補送，自己的最新資料晚一點再送一次，伺服器上留的就是最新的
    setTimeout(() => { if (c.up) own.forEach((rec, path) => publishOn(c, path, rec)); }, T.resend);
    emitStatus();
  }
  function onDown(c) {
    if (!c.up) return;
    c.up = false;
    if (!conns.some(x => x.up)) downSince = now();
    emitStatus();
  }
  function onMessage(topic, payload) {
    if (topic.startsWith(DOC)) onDoc(topic.slice(DOC.length), payload);
    else if (topic.startsWith(PRES)) onPres(topic.slice(PRES.length), payload);
  }

  /* ---------- 訂閱 ---------- */
  const subs = new Map();   // 主題 → { refs, settled, waiters, timer }
  function addSub(filter) {
    let s = subs.get(filter);
    if (!s) {
      s = { refs: 0, settled: false, waiters: [], timer: 0 };
      subs.set(filter, s);
      conns.forEach(c => { if (c.up) subscribeOn(c, filter, s); });
      ensureStarted().catch(() => {});
    }
    s.refs++;
    return s;
  }
  function subscribeOn(c, filter, s) {
    try {
      c.client.subscribe(filter, { qos: 1 }, err => {
        if (err || s.settled || s.timer || subs.get(filter) !== s) return;
        s.timer = setTimeout(() => { s.timer = 0; s.settled = true; s.waiters.splice(0).forEach(f => f()); }, T.grace);
      });
    } catch (e) { /* 連線剛斷，連回來會再訂閱 */ }
  }
  function settled(s) { return s.settled ? Promise.resolve() : new Promise(r => s.waiters.push(r)); }
  async function settledOrFail(s) {
    let t = 0;
    try { await Promise.race([settled(s), new Promise((_, rej) => { t = setTimeout(() => rej(fail('unavailable')), T.opTimeout); })]); }
    finally { clearTimeout(t); }
  }
  function dropSub(filter, s) {
    if (--s.refs > 0) return;
    subs.delete(filter);
    clearTimeout(s.timer);
    conns.forEach(c => { if (c.up) { try { c.client.unsubscribe(filter); } catch (e) { /* 略過 */ } } });
    setTimeout(() => purge(filter), T.linger);
  }
  const coveredBy = topic => { for (const [f, s] of subs) if (match(f, topic)) return s; return null; };
  // 沒有訂閱蓋到的資料就丟掉，下次要用時重新跟伺服器拿最新的
  function purge(filter) {
    for (const path of [...cache.keys()]) {
      const t = DOC + path;
      if (match(filter, t) && !coveredBy(t)) cache.delete(path);
    }
  }

  /* ---------- 資料 ---------- */
  const cache = new Map();   // 路徑 → { v 版本, d 內容（undefined = 刪掉了）}
  const own = new Map();     // 自己寫過的：路徑 → { v, d, at }
  const verOf = path => Math.max(cache.has(path) ? cache.get(path).v : 0, own.has(path) ? own.get(path).v : 0);
  function best(path) {
    const a = cache.get(path), b = own.get(path);
    if (b && (!a || b.v >= a.v)) return b.d;
    return a ? a.d : undefined;
  }
  function onDoc(path, payload) {
    const e = cache.get(path);
    if (!payload || !payload.length) {   // 被刪掉了：版本留著，另一台送來的舊版不會再冒出來
      if (e && e.d !== undefined) { cache.set(path, { v: e.v, d: undefined }); dirty(path); }
      return;
    }
    let m;
    try { m = JSON.parse(dec.decode(payload)); } catch (err) { return; }
    if (!m || typeof m._v !== 'number' || !isFinite(m._v) || !('d' in m)) return;
    if (e && m._v <= e.v) return;
    cache.set(path, { v: m._v, d: m.d });
    dirty(path);
  }

  // 有變動就通知正在看這份資料的人（同一輪的變動合併成一次）
  const listeners = new Set();
  const dirtySet = new Set();
  let flushT = 0;
  function dirty(path) { dirtySet.add(path); if (!flushT) flushT = setTimeout(flush, 0); }
  function flush() {
    flushT = 0;
    const paths = [...dirtySet];
    dirtySet.clear();
    for (const L of [...listeners]) if (L.live && paths.some(L.matches)) L.fire();
  }

  function publishOn(c, path, rec) {
    try {
      c.client.publish(DOC + path, JSON.stringify({ _v: rec.v, d: rec.d }), { qos: 1, retain: true }, e => { if (!e) acked(path, rec.v); });
    } catch (e) { /* 連回來會補送 */ }
  }
  const ackWait = new Map();   // 路徑 → [{ v, resolve, t }]
  function acked(path, v) {
    const list = ackWait.get(path);
    if (!list) return;
    for (const w of [...list]) if (w.v <= v) { clearTimeout(w.t); w.resolve(); list.splice(list.indexOf(w), 1); }
    if (!list.length) ackWait.delete(path);
  }
  function writeDoc(path, data) {
    const v = Math.max(now() * 1000, verOf(path) + 1);
    const rec = { v, d: clone(data), at: now() };
    own.set(path, rec);
    cache.set(path, { v, d: rec.d });
    dirty(path);
    ensureStarted().catch(() => {});
    return new Promise((resolve, reject) => {
      const w = { v, resolve, t: 0 };
      w.t = setTimeout(() => {
        const list = ackWait.get(path);
        if (list && list.includes(w)) { list.splice(list.indexOf(w), 1); if (!list.length) ackWait.delete(path); }
        reject(fail('unavailable'));
      }, T.writeTimeout);
      if (!ackWait.has(path)) ackWait.set(path, []);
      ackWait.get(path).push(w);
      conns.forEach(c => { if (c.up) publishOn(c, path, rec); });
    });
  }
  function deleteDoc(path) {
    const v = verOf(path);
    own.delete(path);
    cache.set(path, { v, d: undefined });
    dirty(path);
    return new Promise(resolve => {
      const t = setTimeout(resolve, 5000);
      let any = false;
      conns.forEach(c => {
        if (!c.up) return;
        any = true;
        try { c.client.publish(DOC + path, '', { qos: 1, retain: true }, () => { clearTimeout(t); resolve(); }); } catch (e) { /* 略過 */ }
      });
      if (!any) { clearTimeout(t); resolve(); }
    });
  }
  function refreshOwn() {
    const t = now();
    own.forEach((rec, path) => { if (t - rec.at > T.keep) own.delete(path); });
    conns.forEach(c => { if (c.up) own.forEach((rec, path) => publishOn(c, path, rec)); });
  }
  // 離開房間後，那個房間裡自己寫過的資料不用再重送
  function release(prefix) {
    for (const path of [...own.keys()]) if (path === prefix || path.startsWith(prefix + '/')) own.delete(path);
  }

  async function getDoc(path) {
    await ensureStarted();
    const topic = DOC + path;
    const cov = coveredBy(topic);
    if (cov) { await settledOrFail(cov); return best(path); }
    const s = addSub(topic);
    try {
      await settledOrFail(s);
      if (best(path) === undefined) await waitFor(path, T.missWait);
      return best(path);
    } finally { dropSub(topic, s); }
  }
  // 等某份資料出現（最多 ms 毫秒）
  function waitFor(path, ms) {
    return new Promise(resolve => {
      const L = { live: true, matches: p => p === path, fire: () => { if (best(path) !== undefined) done(); } };
      const t = setTimeout(done, ms);
      function done() { if (!L.live) return; L.live = false; listeners.delete(L); clearTimeout(t); resolve(); }
      listeners.add(L);
    });
  }
  const childId = (base, path) => {
    if (!path.startsWith(base + '/')) return null;
    const id = path.slice(base.length + 1);
    return id && !id.includes('/') ? id : null;
  };
  function colSnap(base, where) {
    const docs = [];
    for (const path of new Set([...cache.keys(), ...own.keys()])) {
      const id = childId(base, path);
      if (id === null) continue;
      const d = best(path);
      if (d === undefined || d === null) continue;
      if (where && !(d && d[where[0]] === where[1])) continue;
      docs.push({ id, exists: true, data: () => clone(d) });
    }
    docs.sort((a, b) => (a.id < b.id ? -1 : 1));
    return { docs, empty: !docs.length, size: docs.length, metadata: { fromCache: false } };
  }
  async function getCol(base, where) {
    await ensureStarted();
    const filter = DOC + base + '/+';
    const s = addSub(filter);
    try { await settledOrFail(s); return colSnap(base, where); }
    finally { dropSub(filter, s); }
  }
  function docSnap(path) {
    const d = best(path);
    return { id: path.split('/').pop(), exists: d !== undefined, data: () => clone(d) };
  }
  function listen(filter, matches, fire, firstMissWait) {
    const s = addSub(filter);
    const L = { live: false, dead: false, matches, fire: () => { if (!L.dead) { try { fire(); } catch (e) { console.error(e); } } } };
    listeners.add(L);
    settled(s).then(async () => {
      if (L.dead) return;
      if (firstMissWait) await firstMissWait();
      if (L.dead) return;
      L.live = true;
      L.fire();
    });
    return () => { if (L.dead) return; L.dead = true; L.live = false; listeners.delete(L); dropSub(filter, s); };
  }

  const db = {
    doc(path) {
      return {
        id: path.split('/').pop(),
        get: async () => { const d = await getDoc(path); return { id: path.split('/').pop(), exists: d !== undefined, data: () => clone(d) }; },
        set: data => writeDoc(path, data),
        update: async patch => {
          let cur = best(path);
          if (cur === undefined) cur = await getDoc(path);
          if (cur === undefined || cur === null) throw fail('not-found');
          return writeDoc(path, Object.assign({}, cur, patch));
        },
        delete: () => deleteDoc(path),
        // 第一次通知前，資料如果還沒到就多等一下，免得把「還沒收到」當成「被刪掉了」
        onSnapshot: (cb) => listen(DOC + path, p => p === path, () => cb(docSnap(path)), () => (best(path) === undefined ? waitFor(path, T.missWait) : null)),
      };
    },
    collection(base) {
      const make = where => ({
        get: () => getCol(base, where),
        onSnapshot: (cb) => listen(DOC + base + '/+', p => childId(base, p) !== null, () => cb(colSnap(base, where))),
        where: (field, op, value) => { if (op !== '==') throw new Error('only == is supported'); return make([field, value]); },
      });
      return make(null);
    },
    release,
  };

  /* ---------- 在線名單 ---------- */
  const groups = new Map();
  let leaving = false;
  function back() { if (!leaving) return; leaving = false; groups.forEach(g => sendHb(g, { ask: 1 })); }
  const alive = p => !p.gone && now() - p.at < (p.p && p.p.hidden ? T.ttlHidden : T.ttl);
  function sendHb(g, extra, only) {
    if (leaving && !(extra && extra.bye)) return;
    const msg = JSON.stringify(Object.assign({ id: uid, p: g.me }, extra || {}));
    (only ? [only] : conns).forEach(c => { if (c.up) { try { c.client.publish(g.topic + uid, msg, { qos: 0, retain: false }); } catch (e) { /* 略過 */ } } });
  }
  function onPres(rest, payload) {
    const i = rest.indexOf('/');
    if (i < 0) return;
    const g = groups.get(rest.slice(0, i)), id = rest.slice(i + 1);
    if (!g || id === uid) return;
    let m;
    try { m = JSON.parse(dec.decode(payload)); } catch (e) { return; }
    if (!m || m.id !== id) return;
    if (m.bye) { g.peers.set(id, { at: 0, p: m.p || {}, gone: true }); checkPeers(g); return; }
    g.peers.set(id, { at: now(), p: m.p || {}, gone: false });
    if (m.ask && now() - g.lastAnswer > 300) { g.lastAnswer = now(); sendHb(g); }
    checkPeers(g);
  }
  function checkPeers(g) {
    const sig = [...g.peers].filter(([, p]) => alive(p)).map(([id, p]) => id + (p.p && p.p.hidden ? 'h' : '')).sort().join(',');
    if (sig === g.sig) return;
    g.sig = sig;
    g.cbs.forEach(cb => { try { cb(); } catch (e) { console.error(e); } });
  }
  function leaveGroup(g) {
    if (!g.live) return;
    g.live = false;
    sendHb(g, { bye: 1 });
    clearInterval(g.hbT); clearInterval(g.tickT);
    if (groups.get(g.name) === g) groups.delete(g.name);
    dropSub(g.topic + '+', g.sub);
  }
  async function join(name) {
    await ensureStarted();
    if (groups.has(name)) leaveGroup(groups.get(name));
    const g = { name, topic: PRES + name + '/', peers: new Map(), me: { id: uid, hidden: !!document.hidden }, cbs: new Set(), live: true, sig: null, lastAnswer: 0, hbT: 0, tickT: 0, sub: null };
    groups.set(name, g);
    g.sub = addSub(g.topic + '+');
    await settled(g.sub);
    if (!g.live) throw fail('left');
    sendHb(g, { ask: 1 });
    g.hbT = setInterval(() => sendHb(g), T.hb);
    g.tickT = setInterval(() => checkPeers(g), 1000);
    await sleep(T.joinWait);
    return {
      presence(obj) { g.me = Object.assign({ id: uid }, obj || {}); if (g.live) sendHb(g); return Promise.resolve(); },
      peers() {
        const out = [{ by: uid, presence: g.me }];
        g.peers.forEach((p, id) => { if (alive(p)) out.push({ by: id, presence: p.p }); });
        return out;
      },
      // 一登記就先通知一次：進房時已經收到的在線名單要馬上交給遊戲
      onPeers(cb) { g.cbs.add(cb); setTimeout(() => { if (g.live && g.cbs.has(cb)) { try { cb(); } catch (e) { console.error(e); } } }, 0); return () => g.cbs.delete(cb); },
      leave() { leaveGroup(g); return Promise.resolve(); },
    };
  }

  const user = { id: async () => uid, can: async () => true };
  let initJob = null;
  window.FBNet = {
    init() {
      if (!initJob) initJob = pickUid().then(id => { uid = id; return { db, user, room: { join } }; });
      return initJob;
    },
    start: () => ensureStarted(),
    status,
    onStatus(cb) { statusCbs.add(cb); return () => statusCbs.delete(cb); },
    brokers: conns.map(c => c.name),
    brokerList: BROKERS.map(b => ({ name: b.name, url: b.url })),
  };
})();
