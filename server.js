// Chess Arena server: matchmaking, live player counts and move relay over WebSocket.
// Run: npm install && npm start   (serves index.html and the game socket on the same port)
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const {WebSocketServer}=require('ws');
const PORT=process.env.PORT||3000;
const ORIGINS=(process.env.ALLOWED_ORIGINS||'').split(',').map(s=>s.trim()).filter(Boolean); // e.g. https://mysite.com
const MODES=['normal','ability'];
const srv=http.createServer((q,r)=>{
  if(q.url==='/healthz'){r.end('ok');return}
  if(q.url==='/'||q.url.startsWith('/?')){r.writeHead(200,{'content-type':'text/html; charset=utf-8'});r.end(fs.readFileSync(path.join(__dirname,'index.html')));return}
  r.writeHead(404);r.end('not found')});
const wss=new WebSocketServer({server:srv,maxPayload:4096,
  verifyClient:({origin},cb)=>cb(!ORIGINS.length||ORIGINS.includes(origin),403,'origin not allowed')});
const clients=new Set(),queues={normal:[],ability:[]};let dirty=false;
const clean=s=>String(s||'').replace(/[<>&"'`]/g,'').trim().slice(0,16)||'Player';
const send=(c,o)=>{if(c&&c.readyState===1)c.send(JSON.stringify(o))};
function bump(){if(dirty)return;dirty=true;setTimeout(()=>{dirty=false;
  const o={t:'counts',online:clients.size,normal:0,ability:0};
  clients.forEach(c=>{if(MODES.includes(c.mode))o[c.mode]++});
  clients.forEach(c=>send(c,o))},400)}
const unqueue=c=>MODES.forEach(m=>queues[m]=queues[m].filter(x=>x!==c));
function endGame(c){const o=c.opp;c.opp=null;if(o){o.opp=null;send(o,{t:'left'})}}
wss.on('connection',ws=>{
  ws.name='Player';ws.mode=null;ws.opp=null;ws.isAlive=true;clients.add(ws);bump();
  ws.on('pong',()=>{ws.isAlive=true});
  ws.on('message',d=>{let m;try{m=JSON.parse(d)}catch(e){return}if(!m||typeof m!=='object')return;
    if(m.t==='name'||m.t==='hello')ws.name=clean(m.name);
    else if(m.t==='queue'&&MODES.includes(m.mode)){
      ws.name=clean(m.name||ws.name);unqueue(ws);endGame(ws);ws.mode=m.mode;
      const o=queues[m.mode].shift();
      if(o){ws.opp=o;o.opp=ws;const seed=crypto.randomInt(2**31),wf=Math.random()<.5;
        send(ws,{t:'match',mode:m.mode,seed,color:wf?'w':'b',opp:o.name});
        send(o,{t:'match',mode:m.mode,seed,color:wf?'b':'w',opp:ws.name})}
      else queues[m.mode].push(ws)}
    else if(m.t==='cancel'){unqueue(ws);ws.mode=null}
    else if(m.t==='status'&&MODES.includes(m.mode)){unqueue(ws);endGame(ws);ws.mode=m.mode}
    else if(m.t==='leave'){unqueue(ws);endGame(ws);ws.mode=null}
    else if(m.t==='move'&&ws.opp&&m.e&&typeof m.e==='object')send(ws.opp,{t:'entry',e:m.e});
    bump()});
  ws.on('close',()=>{clients.delete(ws);unqueue(ws);endGame(ws);bump()});
});
setInterval(()=>wss.clients.forEach(c=>{if(!c.isAlive)return c.terminate();c.isAlive=false;c.ping()}),30000);
srv.listen(PORT,()=>console.log('Chess Arena listening on :'+PORT));
