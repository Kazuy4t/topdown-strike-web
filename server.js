#!/usr/bin/env node
// No-dependency WebSocket relay + static file server for TopDown Strike.
// Run: node server.js
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const rooms = new Map(); // code -> {clients:Map(id,ws), hostId}

function safeSend(ws, obj){
  if(!ws || ws.readyState!==1) return;
  try{ wsSend(ws.socket, JSON.stringify(obj)); }catch(e){}
}
function broadcast(room, obj, exceptId){
  const msg = JSON.stringify(obj);
  for(const [id, ws] of room.clients){ if(id===exceptId || ws.readyState!==1) continue; try{ wsSend(ws.socket,msg); }catch(e){} }
}
function makeCode(){
  const chars='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let s=''; for(let i=0;i<6;i++) s+=chars[(Math.random()*chars.length)|0]; return rooms.has(s)?makeCode():s;
}

const server = http.createServer((req,res)=>{
  const u = (req.url||'/').split('?')[0];
  const rel = u==='/'?'/index.html':u;
  const file = path.join(__dirname, path.normalize(rel).replace(/^(\.\.[\/\\])+/, ''));
  fs.readFile(file,(err,data)=>{
    if(err){ res.writeHead(404,{'Content-Type':'text/plain; charset=utf-8'}); res.end('Not found'); return; }
    const ext=path.extname(file).toLowerCase();
    const type = ext==='.html'?'text/html; charset=utf-8':ext==='.js'?'application/javascript; charset=utf-8':ext==='.css'?'text/css':'application/octet-stream';
    res.writeHead(200,{'Content-Type':type,'Cache-Control':'no-store'});
    res.end(data);
  });
});

server.on('upgrade',(req,socket)=>{
  if((req.headers['upgrade']||'').toLowerCase()!=='websocket'){ socket.destroy(); return; }
  const key = req.headers['sec-websocket-key'];
  if(!key){ socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write([
    'HTTP/1.1 101 Switching Protocols',
    'Upgrade: websocket',
    'Connection: Upgrade',
    'Sec-WebSocket-Accept: ' + accept, '', ''
  ].join('\r\n'));

  const ws = {socket, readyState:1, id:Math.random().toString(36).slice(2,10), roomCode:null, name:'Jogador'};
  let buf = Buffer.alloc(0);

  socket.on('data', chunk=>{
    buf = Buffer.concat([buf,chunk]);
    while(true){
      const frame = parseFrame(buf);
      if(!frame) return;
      buf = frame.rest;
      if(frame.opcode===8){ try{socket.end();}catch(e){} return; }
      if(frame.opcode===9){ try{ wsSend(socket, frame.payload, 0xA); }catch(e){} continue; } // pong
      if(frame.opcode===1){
        let msg; try{ msg=JSON.parse(frame.payload.toString('utf8')); }catch(e){ continue; }
        handleMsg(ws,msg);
      }
    }
  });
  socket.on('close', ()=>cleanup(ws));
  socket.on('end', ()=>cleanup(ws));
  socket.on('error', ()=>cleanup(ws));
});

function parseFrame(buf){
  if(buf.length < 2) return null;
  const b0=buf[0], b1=buf[1];
  const opcode = b0 & 15;
  let len = b1 & 127;
  let off = 2;
  if(len===126){ if(buf.length<4) return null; len = buf.readUInt16BE(2); off=4; }
  else if(len===127){ if(buf.length<10) return null; const big = buf.readBigUInt64BE(2); len = Number(big); off=10; }
  const masked = (b1 & 128)!==0;
  if(masked){ if(buf.length < off+4+len) return null; }
  else { if(buf.length < off+len) return null; }
  let mask;
  if(masked){ mask = buf.slice(off,off+4); off+=4; }
  let payload = Buffer.from(buf.slice(off, off+len));
  if(masked){ for(let i=0;i<payload.length;i++) payload[i] ^= mask[i%4]; }
  return {opcode, payload, rest: buf.slice(off+len)};
}
function wsSend(socket, data, opcode=0x1){
  const payload = Buffer.isBuffer(data)?data:Buffer.from(data);
  let header;
  if(payload.length < 126) header = Buffer.from([0x80|opcode, payload.length]);
  else if(payload.length < 65536){ header=Buffer.alloc(4); header[0]=0x80|opcode; header[1]=126; header.writeUInt16BE(payload.length,2); }
  else { header=Buffer.alloc(10); header[0]=0x80|opcode; header[1]=127; header.writeBigUInt64BE(BigInt(payload.length),2); }
  socket.write(Buffer.concat([header,payload]));
}

function cleanup(ws){
  ws.readyState=3;
  const code = ws.roomCode;
  if(!code) return;
  const room = rooms.get(code);
  if(!room) return;
  room.clients.delete(ws.id);
  broadcast(room,{type:'leave',id:ws.id}, ws.id);
  if(room.hostId===ws.id){
    // assign new host
    const next = room.clients.keys().next().value;
    room.hostId = next || null;
    if(next) safeSend(room.clients.get(next), {type:'host'});
  }
  if(room.clients.size===0) rooms.delete(code);
  ws.roomCode=null;
}

function handleMsg(ws,msg){
  if(msg.type==='create'){
    const code = makeCode();
    const room = {clients:new Map([[ws.id,ws]]), hostId:ws.id, mode:msg.mode||0};
    rooms.set(code, room); ws.roomCode=code; ws.name=String(msg.name||'Host').slice(0,16);
    safeSend(ws,{type:'created',code,id:ws.id,host:true});
    return;
  }
  if(msg.type==='join'){
    const code = String(msg.code||'').toUpperCase().trim();
    const room = rooms.get(code);
    if(!room){ safeSend(ws,{type:'error',error:'Sala não encontrada.'}); return; }
    if(room.clients.size>=6){ safeSend(ws,{type:'error',error:'Sala cheia.'}); return; }
    ws.roomCode=code; ws.name=String(msg.name||'Jogador').slice(0,16);
    room.clients.set(ws.id,ws);
    safeSend(ws,{type:'joined',code,id:ws.id,host:false,hostId:room.hostId,mode:room.mode});
    // tell others
    broadcast(room,{type:'peer',id:ws.id,name:ws.name}, ws.id);
    // tell joiner about existing peers
    for(const [id,c] of room.clients){ if(id!==ws.id) safeSend(ws,{type:'peer',id,name:c.name}); }
    return;
  }
  if(msg.type==='start'){
    const room=rooms.get(ws.roomCode); if(!room||room.hostId!==ws.id) return;
    room.mode = msg.mode||0;
    broadcast(room,{type:'start',mode:room.mode,seed:Date.now()}, null);
    return;
  }
  // relay game messages
  const room = rooms.get(ws.roomCode); if(!room) return;
  msg.from = ws.id;
  broadcast(room,msg, ws.id);
}

server.listen(PORT, ()=>console.log('TopDown Strike server: http://localhost:'+PORT));
