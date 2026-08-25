#!/usr/bin/env node
/* =====================================================================
   SNAKE FPS — LAN sunucusu
   Bağımlılık yok. Çalıştır:  node server.js
   Aynı ağdaki herkes tarayıcıdan http://<senin-ip>:8080 adresine girer.

   Sunucu OTORİTERDİR: tüm yılanların hareketi, çarpışmalar, yemler ve
   puanlar burada hesaplanır; istemciler yalnızca girdi gönderip
   durumu çizer. Böylece kimse hile yapamaz ve herkes aynı şeyi görür.
   ===================================================================== */
'use strict';
const http   = require('http');
const fs     = require('fs');
const path   = require('path');
const crypto = require('crypto');
const os     = require('os');

const PORT = +(process.env.PORT || 8080);
const HOST = process.env.HOST || '0.0.0.0';   // HOST=127.0.0.1 → sadece bu bilgisayar
const ROOT = __dirname;

/* =====================================================================
   Statik dosya sunumu
   ===================================================================== */
const MIME = {
  '.html':'text/html; charset=utf-8', '.js':'text/javascript; charset=utf-8',
  '.css':'text/css; charset=utf-8',   '.json':'application/json; charset=utf-8',
  '.png':'image/png', '.jpg':'image/jpeg', '.svg':'image/svg+xml', '.ico':'image/x-icon'
};

/* Yalnızca oyunun ihtiyacı olan dosyalar servis edilir.
   Klasörün tamamını açmak, aynı ağdaki herkese proje dosyalarını
   (kaynak kod, .env, notlar…) okutmak demek olurdu. */
function resolveFile(p){
  if(p === '/' || p === '/snake.html') return path.join(ROOT, 'snake.html');
  if(p.includes('..')) return null;
  if(/^\/vendor\/three\/[A-Za-z0-9_\-\/.]+\.js$/.test(p)) return path.join(ROOT, p);
  return null;
}

const server = http.createServer((req, res) => {
  const p = decodeURIComponent(req.url.split('?')[0]);
  const file = resolveFile(p);
  if(!file){ res.writeHead(404, {'Content-Type':'text/plain; charset=utf-8'}); return res.end('404'); }
  fs.readFile(file, (err, data) => {
    if(err){ res.writeHead(404, {'Content-Type':'text/plain; charset=utf-8'}); return res.end('Bulunamadı: ' + p); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file).toLowerCase()] || 'application/octet-stream',
                         'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

/* =====================================================================
   Minimal WebSocket (RFC 6455) — sadece ihtiyacımız olan kadarı
   ===================================================================== */
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const conns = new Set();

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if(!key){ socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + accept + '\r\n\r\n'
  );
  socket.setNoDelay(true);
  const ip = (req.socket.remoteAddress || '?').replace(/^::ffff:/, '');
  const conn = { socket, ip, buf: Buffer.alloc(0), frag: [], fragOp: 0, player: null, open: true };
  conns.add(conn);
  socket.on('data', c => { try { onData(conn, c); } catch(e){ closeConn(conn); } });
  socket.on('error', () => closeConn(conn));
  socket.on('close', () => closeConn(conn));
});

function wsFrame(str, opcode = 0x1){
  const payload = Buffer.from(str, 'utf8');
  const len = payload.length;
  let head;
  if(len < 126){ head = Buffer.alloc(2); head[1] = len; }
  else if(len < 65536){ head = Buffer.alloc(4); head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[1] = 127; head.writeUInt32BE(0, 2); head.writeUInt32BE(len, 6); }
  head[0] = 0x80 | opcode;
  return Buffer.concat([head, payload]);
}

function send(conn, obj){
  if(!conn.open) return;
  try { conn.socket.write(wsFrame(JSON.stringify(obj))); } catch(e){ closeConn(conn); }
}
function broadcast(obj){
  const buf = wsFrame(JSON.stringify(obj));
  for(const c of conns){ if(c.open){ try { c.socket.write(buf); } catch(e){ closeConn(c); } } }
}

function onData(conn, chunk){
  conn.buf = Buffer.concat([conn.buf, chunk]);
  for(;;){
    const b = conn.buf;
    if(b.length < 2) return;
    const fin = (b[0] & 0x80) !== 0;
    const op  = b[0] & 0x0f;
    const masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f, off = 2;
    if(len === 126){ if(b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if(len === 127){ if(b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
    let mask = null;
    if(masked){ if(b.length < off + 4) return; mask = b.subarray(off, off + 4); off += 4; }
    if(b.length < off + len) return;
    let payload = Buffer.from(b.subarray(off, off + len));
    if(masked) for(let i = 0; i < payload.length; i++) payload[i] ^= mask[i % 4];
    conn.buf = b.subarray(off + len);

    if(op === 0x8){ closeConn(conn); return; }                       // close
    if(op === 0x9){ conn.socket.write(wsFrame(payload.toString(), 0xA)); continue; }  // ping
    if(op === 0xA) continue;                                          // pong
    if(op === 0x0 || op === 0x1 || op === 0x2){
      if(op !== 0x0) conn.fragOp = op;
      conn.frag.push(payload);
      if(fin){
        const full = Buffer.concat(conn.frag).toString('utf8');
        conn.frag = [];
        try { onMessage(conn, JSON.parse(full)); } catch(e){ /* bozuk paket: yok say */ }
      }
    }
  }
}

function closeConn(conn){
  if(!conn.open) return;
  conn.open = false;
  conns.delete(conn);
  try { conn.socket.destroy(); } catch(e){}
  if(conn.player){
    const p = conn.player;
    G.players.delete(p.id);
    console.log('  - ' + p.name + ' ayrıldı  (' + conn.ip + ')  · toplam ' + G.players.size);
    event('leave', { name: p.name });
    conn.player = null;
  }
}

/* =====================================================================
   Oyun sabitleri — istemciye "hello" ile gönderilir, ikisi asla ayrışmaz
   ===================================================================== */
const CFG = {
  arena: 36,
  wallH: 3.0,
  trailStep: 0.08,
  segSpacing: 0.24,
  segR: 0.30,
  headR: 0.34,
  speed: 4.7,
  boostMul: 1.75,
  turnRate: 2.6,
  portalW: 4.4,
  startLen: 5,
  foodLen: 1.25,
  comboWin: 4.5,
  respawn: 3.0
};
const TICK = 1/30;
const CAP  = 7000;

const COLORS = [
  { a:0x00f5a0, b:0x0a4bd0, head:0x00ffcc, css:'#00f5a0' },
  { a:0xff9f1c, b:0x8a2b00, head:0xffd166, css:'#ff9f1c' },
  { a:0x9b7bff, b:0x3a1d8a, head:0xc4b0ff, css:'#9b7bff' },
  { a:0xff5d8f, b:0x7a1030, head:0xff9ab5, css:'#ff5d8f' },
  { a:0x00d9f5, b:0x00527a, head:0x8ef0ff, css:'#00d9f5' },
  { a:0xc7f464, b:0x4a6b00, head:0xe4ffa1, css:'#c7f464' },
  { a:0xff6b35, b:0x7a1f00, head:0xffb08a, css:'#ff6b35' },
  { a:0xf5f5f5, b:0x5a6480, head:0xffffff, css:'#f5f5f5' }
];

const PICKUP_TYPES = ['ghost','slow','shrink','gold'];

/* =====================================================================
   Durum
   ===================================================================== */
const G = {
  players: new Map(),
  pickups: [],
  pillars: [],
  nextId: 1,
  nextPickupId: 1,
  nextPowerAt: 12,
  time: 0,
  tick: 0
};

const rnd = (a,b) => a + Math.random()*(b-a);
const clamp = (v,a,b) => v < a ? a : v > b ? b : v;
const wrapPi = a => { while(a > Math.PI) a -= Math.PI*2; while(a < -Math.PI) a += Math.PI*2; return a; };
const half = () => CFG.arena/2;

function makePillars(n){
  const out = [];
  let guard = 0;
  while(out.length < n && guard++ < 1200){
    const h = half() - 3;
    const p = { x: rnd(-h,h), z: rnd(-h,h), r: 0.75 };
    if(Math.hypot(p.x,p.z) < 6) continue;
    if(out.some(o => Math.hypot(o.x-p.x, o.z-p.z) < 5)) continue;
    out.push(p);
  }
  return out;
}
G.pillars = makePillars(7);

/* ---- yılan gövdesi: halka tampon iz ---- */
function newPlayer(conn, name){
  const idx = G.nextId++;
  const col = COLORS[(idx-1) % COLORS.length];
  const p = {
    id: idx, name: (name||'').slice(0,14) || ('Oyuncu ' + idx),
    col, conn,
    x:0, z:0, yaw:0, len: CFG.startLen,
    steer:0, boost:false,
    alive:false, respawnAt:0,
    score:0, kills:0, deaths:0,
    combo:1, comboT:0, ghostT:0, slowT:0,
    tx:new Float32Array(CAP), tz:new Float32Array(CAP), hi:0, n:0,
    lastX:0, lastZ:0
  };
  return p;
}

function push(p,x,z){ p.hi = (p.hi+1) % CAP; p.tx[p.hi]=x; p.tz[p.hi]=z; if(p.n < CAP) p.n++; }
function at(p,k,out){
  const kk = Math.min(k, p.n-1);
  const i = ((p.hi - kk) % CAP + CAP) % CAP;
  out.x = p.tx[i]; out.z = p.tz[i];
  return out;
}
const _o = { x:0, z:0 };
function segCount(p){ return Math.max(2, Math.floor(p.len / CFG.segSpacing)); }
function segAt(p,i,out){ return at(p, Math.round((i+1)*CFG.segSpacing / CFG.trailStep), out||_o); }

function rebuildTrail(p){
  const fx = -Math.sin(p.yaw), fz = -Math.cos(p.yaw);
  const need = Math.ceil(p.len / CFG.trailStep) + 30;
  p.hi = 0; p.n = 0;
  for(let i=need;i>=0;i--) push(p, p.x - fx*i*CFG.trailStep, p.z - fz*i*CFG.trailStep);
  p.lastX = p.x; p.lastZ = p.z;
}

function selfSkip(p){
  const sp = CFG.speed * (p.boost ? CFG.boostMul : 1) * (p.slowT > 0 ? 0.6 : 1);
  const r = sp / CFG.turnRate;
  return Math.ceil(Math.max(1.6, Math.PI*r*0.86) / CFG.segSpacing);
}

function freeSpot(minFromPlayers){
  const h = half() - 2.5;
  const o = { x:0, z:0 };
  for(let tries=0; tries<500; tries++){
    const x = rnd(-h,h), z = rnd(-h,h);
    if(G.pillars.some(q => Math.hypot(q.x-x, q.z-z) < 2.4)) continue;
    if(G.pickups.some(q => Math.hypot(q.x-x, q.z-z) < 3)) continue;
    let bad = false;
    for(const p of G.players.values()){
      if(!p.alive) continue;
      if(minFromPlayers && Math.hypot(p.x-x, p.z-z) < minFromPlayers){ bad = true; break; }
      const cnt = segCount(p);
      for(let i=0;i<cnt;i+=2){ segAt(p,i,o); if(Math.hypot(o.x-x, o.z-z) < 1.6){ bad = true; break; } }
      if(bad) break;
    }
    if(!bad) return { x, z };
  }
  return { x: rnd(-h,h), z: rnd(-h,h) };
}

function addPickup(type, x, z, ttl){
  const s = (x === undefined) ? freeSpot(type === 'food' ? 0 : 7) : { x, z };
  G.pickups.push({ id: G.nextPickupId++, type, x:s.x, z:s.z, ttl: ttl || 0 });
}
function wantedFood(){ return Math.max(4, [...G.players.values()].filter(p=>p.alive).length * 2); }

function spawnPlayer(p){
  const s = freeSpot(10);
  p.x = s.x; p.z = s.z; p.yaw = rnd(-Math.PI, Math.PI);
  p.len = CFG.startLen; p.alive = true; p.steer = 0; p.boost = false;
  p.combo = 1; p.comboT = 0; p.ghostT = 0; p.slowT = 0;
  rebuildTrail(p);
  send(p.conn, { t:'spawn', x:p.x, z:p.z, yaw:p.yaw, len:p.len });
}

function killPlayer(p, reason, killer){
  if(!p.alive) return;
  p.alive = false;
  p.deaths++;
  p.respawnAt = G.time + CFG.respawn;
  // gövdesi yeme dönüşsün
  const cnt = segCount(p), step = Math.max(10, Math.floor(cnt/7));
  let dropped = 0;
  for(let i=0;i<cnt && dropped<7;i+=step){
    segAt(p,i,_o);
    addPickup('food', _o.x + rnd(-0.3,0.3), _o.z + rnd(-0.3,0.3), 20);
    dropped++;
  }
  if(killer && killer !== p){
    killer.score += 100;
    killer.kills++;
    event('kill', { a: killer.name, b: p.name, ac: killer.col.css, bc: p.col.css });
  } else {
    event('death', { b: p.name, bc: p.col.css, reason });
  }
  send(p.conn, { t:'died', reason, respawn: CFG.respawn });
}

function event(kind, data){ broadcast(Object.assign({ t:'ev', kind }, data)); }

/* =====================================================================
   Mesajlar
   ===================================================================== */
function onMessage(conn, m){
  if(m.t === 'join'){
    if(conn.player) return;
    const p = newPlayer(conn, m.name);
    conn.player = p;
    G.players.set(p.id, p);
    send(conn, {
      t:'hello', id:p.id, cfg:CFG, pillars:G.pillars,
      colors: COLORS.map(c=>({a:c.a,b:c.b,head:c.head,css:c.css}))
    });
    console.log('  + ' + p.name + ' katıldı  (' + conn.ip + ')  · toplam ' + G.players.size);
    event('join', { name: p.name, c: p.col.css });
    spawnPlayer(p);
  }
  else if(m.t === 'i'){
    const p = conn.player; if(!p) return;
    p.steer = clamp(+m.s || 0, -1, 1);
    p.boost = !!m.b;
  }
  else if(m.t === 'ping'){ send(conn, { t:'pong', c:m.c }); }
  else if(m.t === 'chat'){
    const p = conn.player; if(!p) return;
    event('chat', { name:p.name, c:p.col.css, text: String(m.text||'').slice(0,120) });
  }
}

/* =====================================================================
   Simülasyon
   ===================================================================== */
function inPortalGap(x,z){
  const h = half(), g = CFG.portalW/2 - 0.35;
  return (Math.abs(Math.abs(z)-h) < 1.4 && Math.abs(x) < g) ||
         (Math.abs(Math.abs(x)-h) < 1.4 && Math.abs(z) < g);
}

function step(dt){
  G.time += dt; G.tick++;

  // --- hareket ---
  for(const p of G.players.values()){
    if(!p.alive){
      if(p.respawnAt && G.time >= p.respawnAt){ p.respawnAt = 0; spawnPlayer(p); }
      continue;
    }
    if(p.comboT > 0){ p.comboT -= dt; if(p.comboT <= 0) p.combo = 1; }
    if(p.ghostT > 0) p.ghostT -= dt;
    if(p.slowT  > 0) p.slowT  -= dt;

    p.yaw -= p.steer * CFG.turnRate * dt;
    const sp = CFG.speed * (p.boost ? CFG.boostMul : 1) * (p.slowT > 0 ? 0.6 : 1);
    const fx = -Math.sin(p.yaw), fz = -Math.cos(p.yaw);
    p.x += fx*sp*dt; p.z += fz*sp*dt;

    // izi eşit aralıklarla örnekle
    let ax = p.lastX, az = p.lastZ;
    let d = Math.hypot(p.x-ax, p.z-az), guard = 0;
    while(d >= CFG.trailStep && guard++ < 200){
      const t = CFG.trailStep/d;
      ax += (p.x-ax)*t; az += (p.z-az)*t;
      push(p, ax, az);
      d = Math.hypot(p.x-ax, p.z-az);
    }
    p.lastX = ax; p.lastZ = az;
  }

  // --- çarpışmalar (önce topla, sonra uygula: kafa kafaya çarpışmada ikisi de ölsün) ---
  const deaths = [];
  const h = half();
  const o = { x:0, z:0 };

  for(const p of G.players.values()){
    if(!p.alive) continue;

    // duvar / portal
    if(Math.abs(p.x) > h || Math.abs(p.z) > h){
      if(inPortalGap(p.x, p.z)){
        if(p.z >  h) p.z = -h + 0.35; else if(p.z < -h) p.z = h - 0.35;
        if(p.x >  h) p.x = -h + 0.35; else if(p.x < -h) p.x = h - 0.35;
        rebuildTrail(p);
        send(p.conn, { t:'tp', x:p.x, z:p.z, yaw:p.yaw });
      } else { deaths.push([p, 'Duvara Çarptı', null]); continue; }
    }
    // sütun
    if(G.pillars.some(q => Math.hypot(q.x-p.x, q.z-p.z) < q.r + CFG.headR)){
      deaths.push([p, 'Sütuna Çarptı', null]); continue;
    }
    if(p.ghostT > 0) continue;   // hayalet modunda gövde çarpışması yok

    // kendi gövden
    const skip = selfSkip(p), cnt = segCount(p);
    let hit = false;
    for(let i=skip;i<cnt;i++){
      segAt(p,i,o);
      if(Math.hypot(o.x-p.x, o.z-p.z) < CFG.segR + CFG.headR - 0.08){ hit = true; break; }
    }
    if(hit){ deaths.push([p, 'Kendini Yuttu', null]); continue; }

    // rakip gövdeler + kafa kafaya
    let done = false;
    for(const q of G.players.values()){
      if(q === p || !q.alive) continue;
      if(Math.hypot(q.x-p.x, q.z-p.z) < CFG.headR*2){
        deaths.push([p, 'Kafa Kafaya', null]); done = true; break;
      }
      const qc = segCount(q);
      for(let i=0;i<qc;i++){
        segAt(q,i,o);
        if(Math.hypot(o.x-p.x, o.z-p.z) < CFG.segR + CFG.headR){
          deaths.push([p, q.name + ' oyuncusuna çarptı', q]); done = true; break;
        }
      }
      if(done) break;
    }
  }
  for(const [p, reason, killer] of deaths) killPlayer(p, reason, killer);

  // --- toplama ---
  for(let i=G.pickups.length-1;i>=0;i--){
    const pk = G.pickups[i];
    if(pk.ttl){ pk.ttl -= dt; if(pk.ttl <= 0){ G.pickups.splice(i,1); continue; } }
    for(const p of G.players.values()){
      if(!p.alive) continue;
      if(Math.hypot(pk.x-p.x, pk.z-p.z) < 0.9){
        collect(p, pk);
        G.pickups.splice(i,1);
        break;
      }
    }
  }

  // --- yem ve güçlendirme üretimi ---
  let foodCount = G.pickups.filter(p=>p.type==='food').length;
  while(foodCount < wantedFood()){ addPickup('food'); foodCount++; }
  if(G.time > G.nextPowerAt && G.pickups.filter(p=>p.type!=='food').length < 3){
    G.nextPowerAt = G.time + rnd(12,18);
    addPickup(PICKUP_TYPES[Math.floor(Math.random()*PICKUP_TYPES.length)], undefined, undefined, 16);
  }
}

function collect(p, pk){
  if(pk.type === 'food' || pk.type === 'gold'){
    p.combo = p.comboT > 0 ? Math.min(5, p.combo+1) : 1;
    p.comboT = CFG.comboWin;
    p.score += 10 * p.combo * (pk.type === 'gold' ? 3 : 1);
    p.len += pk.type === 'gold' ? 2.6 : CFG.foodLen;
  } else if(pk.type === 'ghost'){ p.ghostT = 6; }
  else if(pk.type === 'slow'){ p.slowT = 5; }
  else if(pk.type === 'shrink'){ p.len = Math.max(4, p.len*0.65); }
  send(p.conn, { t:'got', type: pk.type, combo: p.combo });
}

/* --- anlık görüntü yayını --- */
const r2 = v => Math.round(v*100)/100;
function snapshot(){
  const ps = [];
  for(const p of G.players.values()){
    ps.push([ p.id, r2(p.x), r2(p.z), r2(p.yaw), r2(p.len), p.alive?1:0,
              p.score, p.boost?1:0, p.ghostT>0?1:0, p.name, p.col.css, p.kills, p.deaths ]);
  }
  broadcast({ t:'s', k: G.tick, p: ps, u: G.pickups.map(q=>[q.id, q.type, r2(q.x), r2(q.z)]) });
}

let lastTime = Date.now();
setInterval(() => {
  const now = Date.now();
  let dt = (now - lastTime)/1000;
  lastTime = now;
  if(dt > 0.25) dt = 0.25;
  // sabit adımlarla ilerlet
  let acc = dt;
  while(acc > 0){
    const s = Math.min(TICK, acc);
    step(s);
    acc -= s;
  }
  snapshot();
}, TICK*1000);

/* =====================================================================
   Başlat
   ===================================================================== */
server.listen(PORT, HOST, () => {
  /* Hangi adresi paylaşacağını net söyle: sanal adaptörler ve link-local
     adresler LAN'dan erişilemez, onları ayıklıyoruz. */
  const VIRTUAL = /^(vmnet|vboxnet|utun|awdl|llw|bridge|docker|veth|tap|tun|ap\d)/i;
  const PRIMARY = /^(en0|en1|eth0|eth1|wlan0|wlp|enp)/i;

  const found = [];
  const ifs = os.networkInterfaces();
  for(const name of Object.keys(ifs))
    for(const ni of ifs[name]){
      if(ni.family !== 'IPv4' || ni.internal) continue;
      if(ni.address.startsWith('169.254.')) continue;         // link-local: kullanılamaz
      found.push({ name, ip: ni.address, virtual: VIRTUAL.test(name), primary: PRIMARY.test(name) });
    }
  found.sort((a,b) => (b.primary - a.primary) || (a.virtual - b.virtual));

  const C = { g:'\x1b[32m', c:'\x1b[36m', d:'\x1b[90m', b:'\x1b[1m', y:'\x1b[33m', x:'\x1b[0m' };
  console.log('\n  ' + C.b + C.g + 'SNAKE FPS — LAN sunucusu çalışıyor' + C.x + '\n');

  const localOnly = (HOST === '127.0.0.1' || HOST === 'localhost' || HOST === '::1');
  if(localOnly){
    console.log('  ' + C.y + 'Sadece bu bilgisayara açık (HOST=' + HOST + ').' + C.x);
    console.log('  ' + C.d + 'Ağdakiler girsin istiyorsan HOST vermeden çalıştır: node server.js' + C.x + '\n');
  } else if(found.length){
    const best = found[0];
    console.log('  ' + C.b + 'Arkadaşlarına bu adresi ver:' + C.x);
    console.log('     ' + C.c + C.b + 'http://' + best.ip + ':' + PORT + C.x +
                C.d + '   (' + best.name + ')' + C.x + '\n');
    const rest = found.slice(1);
    if(rest.length){
      console.log('  ' + C.d + 'Diğer arayüzler (çoğu sanal — çalışmazsa dene):' + C.x);
      rest.forEach(f => console.log('     ' + C.d + 'http://' + f.ip + ':' + PORT +
        '   (' + f.name + (f.virtual ? ', sanal adaptör' : '') + ')' + C.x));
      console.log('');
    }
  } else {
    console.log('  ' + C.y + 'Ağ arayüzü bulunamadı — Wi-Fi/Ethernet bağlı mı?' + C.x + '\n');
  }
  

  console.log('  Kendi tarayıcın : ' + C.c + 'http://localhost:' + PORT + C.x);
  if(HOST === '0.0.0.0')
    console.log('  ' + C.y + 'Dikkat: sunucu tüm ağa açık — adresi bilen herkes girebilir.' + C.x +
                C.d + ' Sadece kendi bilgisayarın için: HOST=127.0.0.1 node server.js' + C.x);
  console.log('  ' + C.d + 'Not: macOS ilk çalıştırmada "gelen bağlantılara izin ver" diye sorabilir → İzin Ver.' + C.x);
  console.log('  ' + C.d + 'Herkes aynı Wi-Fi/ağda olmalı. Durdurmak için Ctrl+C.' + C.x + '\n');
});
