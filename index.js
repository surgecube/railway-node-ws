const http = require('http');
const net = require('net');
const crypto = require('crypto');
const UUID = process.env.UUID || 'd2c7a9e4-1b3f-4a8c-9e5d-7f6a5b4c3d2e';
const NODES = [
  { host: 'railway-node-ws-production-b1136098.up.railway.app', name: '美国加利福尼亚机房' },
  { host: 'railway-node-ws-sg-production.up.railway.app', name: '新加坡机房' }
];
const TEST_HTML = '<pre id="o">testing...</pre><script>' +
"const out=document.getElementById('o');const uuidHex='d2c7a9e41b3f4a8c9e5d7f6a5b4c3d2e';" +
"function test(host,label){return new Promise(resolve=>{const ws=new WebSocket('wss://'+host+'/ws');ws.binaryType='arraybuffer';let text='';let first=true;" +
"const timer=setTimeout(()=>{try{ws.close()}catch(e){}resolve(label+' TIMEOUT '+text)},15000);" +
"ws.onopen=()=>{const domain='ip-api.com';const req='GET /json HTTP/1.1\\r\\nHost: ip-api.com\\r\\nConnection: close\\r\\n\\r\\n';const head=[0];" +
"for(let i=0;i<32;i+=2)head.push(parseInt(uuidHex.substr(i,2),16));head.push(0,1,0,80,2,domain.length);" +
"for(const c of domain)head.push(c.charCodeAt(0));const payload=new TextEncoder().encode(req);const msg=new Uint8Array(head.length+payload.length);msg.set(head);msg.set(payload,head.length);ws.send(msg)};" +
"ws.onmessage=ev=>{let bytes=new Uint8Array(ev.data);if(first){first=false;bytes=bytes.slice(2)}text+=new TextDecoder().decode(bytes)};" +
"ws.onerror=()=>{clearTimeout(timer);resolve(label+' ERROR '+text)};ws.onclose=()=>{clearTimeout(timer);resolve(label+' CLOSE '+text)}})}" +
"(async()=>{const a=await test('railway-node-ws-production-b1136098.up.railway.app','US');out.textContent=a;const b=await test('railway-node-ws-sg-production.up.railway.app','SG');out.textContent=a+'\\n---\\n'+b})();" +
'</script>';
function nodeLink(host, name) {
  return 'vless://' + UUID + '@' + host + ':443?encryption=none&security=tls&type=ws&host=' + host + '&path=%2Fws#' + encodeURIComponent(name);
}
const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('ok');
  } else if (url.pathname === '/sub') {
    const nodes = NODES.length ? NODES : [{ host: req.headers.host, name: '节点' }];
    const body = Buffer.from(nodes.map(n => nodeLink(n.host, n.name)).join('\n'), 'utf8').toString('base64');
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end(body);
  } else if (url.pathname === '/test') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(TEST_HTML);
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('not found');
  }
});
function sendFrame(socket, data, opcode) {
  opcode = opcode === undefined ? 2 : opcode;
  const len = data.length;
  let header;
  if (len < 126) { header = Buffer.alloc(2); header[1] = len; }
  else if (len < 65536) { header = Buffer.alloc(4); header[1] = 126; header.writeUInt16BE(len, 2); }
  else { header = Buffer.alloc(10); header[1] = 127; header.writeBigUInt64BE(BigInt(len), 2); }
  header[0] = 0x80 | opcode;
  if (!socket.destroyed) socket.write(Buffer.concat([header, data]));
}
server.on('upgrade', (req, socket) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname !== '/ws' || !req.headers['sec-websocket-key']) { socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(req.headers['sec-websocket-key'] + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  let buffer = Buffer.alloc(0);
  let fragments = [];
  let remote = null;
  let remoteReady = false;
  let queued = [];
  let headerBuffer = Buffer.alloc(0);
  let headerDone = false;
  function handleMessage(msg) {
    if (headerDone) {
      if (remoteReady && remote && !remote.destroyed) remote.write(msg);
      else queued.push(msg);
      return;
    }
    headerBuffer = Buffer.concat([headerBuffer, msg]);
    const buf = headerBuffer;
    if (buf.length < 18) return;
    const version = buf[0];
    const uuidHex = buf.subarray(1, 17).toString('hex');
    const expected = UUID.replace(/-/g, '').toLowerCase();
    if (uuidHex !== expected) { socket.destroy(); return; }
    let offset = 18 + buf[17];
    if (buf.length < offset + 4) return;
    const cmd = buf[offset];
    const port = buf.readUInt16BE(offset + 1);
    const addrType = buf[offset + 3];
    offset += 4;
    let host = '';
    if (addrType === 1) {
      if (buf.length < offset + 4) return;
      host = Array.from(buf.subarray(offset, offset + 4)).join('.');
      offset += 4;
    } else if (addrType === 2) {
      if (buf.length < offset + 1) return;
      const domainLen = buf[offset];
      if (buf.length < offset + 1 + domainLen) return;
      host = buf.subarray(offset + 1, offset + 1 + domainLen).toString('utf8');
      offset += 1 + domainLen;
    } else if (addrType === 3) {
      if (buf.length < offset + 16) return;
      const parts = [];
      for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(offset + i).toString(16));
      host = parts.join(':');
      offset += 16;
    } else { socket.destroy(); return; }
    if (cmd !== 1) { socket.destroy(); return; }
    headerDone = true;
    const payload = buf.subarray(offset);
    remote = net.connect(port, host, () => {
      remoteReady = true;
      sendFrame(socket, Buffer.from([version, 0]));
      if (payload.length) remote.write(payload);
      for (const q of queued) remote.write(q);
      queued = [];
    });
    remote.on('data', data => sendFrame(socket, data));
    remote.on('error', () => socket.destroy());
    remote.on('close', () => socket.end());
  }
  socket.on('data', chunk => {
    buffer = Buffer.concat([buffer, chunk]);
    while (true) {
      if (buffer.length < 2) return;
      const fin = (buffer[0] & 0x80) !== 0;
      const opcode = buffer[0] & 0x0f;
      const masked = (buffer[1] & 0x80) !== 0;
      let len = buffer[1] & 0x7f;
      let offset = 2;
      if (len === 126) {
        if (buffer.length < offset + 2) return;
        len = buffer.readUInt16BE(offset); offset += 2;
      } else if (len === 127) {
        if (buffer.length < offset + 8) return;
        len = Number(buffer.readBigUInt64BE(offset)); offset += 8;
      }
      let mask = null;
      if (masked) {
        if (buffer.length < offset + 4) return;
        mask = buffer.subarray(offset, offset + 4); offset += 4;
      }
      if (buffer.length < offset + len) return;
      let payload = Buffer.from(buffer.subarray(offset, offset + len));
      buffer = buffer.subarray(offset + len);
      if (mask) for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i % 4];
      if (opcode === 8) { socket.end(); if (remote) remote.destroy(); return; }
      if (opcode === 9) { sendFrame(socket, payload, 10); continue; }
      if (opcode === 10) continue;
      fragments.push(payload);
      if (fin) { const msg = Buffer.concat(fragments); fragments = []; handleMessage(msg); }
    }
  });
  socket.on('error', () => { if (remote) remote.destroy(); });
  socket.on('close', () => { if (remote) remote.destroy(); });
});
server.listen(8080, '0.0.0.0', () => console.log('listening on 8080'));
