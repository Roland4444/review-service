// Local, real HTTP + WebSocket wire regression against a mock backend.
// Runs browser JS in Node VM; does not test Rust, browsers' cookie policy,
// TLS or the external reverse proxy. Node 22+ (built-in WebSocket).
const assert=require('node:assert/strict');
const http=require('node:http');
const crypto=require('node:crypto');
const fs=require('node:fs');
const vm=require('node:vm');
const token='a'.repeat(64),proof='b'.repeat(64);
const source=fs.readFileSync(require('node:path').join(__dirname,'../assets/review-live.js'),'utf8');
let ticketIssued=false, authenticated=false, socket, server, reloaded=false;
const origin='https://review.example';
const base=origin+'/sbis-review/';
const frame=(value)=>{const bytes=Buffer.from(JSON.stringify(value));assert.ok(bytes.length<126);return Buffer.concat([Buffer.from([0x81,bytes.length]),bytes])};
(async()=>{
  server=http.createServer(async(req,res)=>{
    assert.equal(req.method,'POST');
    assert.equal(req.url,'/sbis-review/live/ticket?review_id=abc');
    let body='';for await(const chunk of req)body+=chunk;
    assert.deepEqual(JSON.parse(body),{proof});
    assert.equal(req.headers['content-type'],'application/json');
    ticketIssued=true;
    res.writeHead(200,{'Content-Type':'application/json'});res.end(JSON.stringify({ticket:token}));
  });
  server.on('upgrade',(req,s)=>{
    socket=s;assert.ok(ticketIssued);assert.equal(req.url,'/sbis-review/live?review_id=abc');
    assert.equal(req.headers['sec-websocket-protocol'],undefined);
    const accept=crypto.createHash('sha1').update(req.headers['sec-websocket-key']+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
    s.write('HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: '+accept+'\r\n\r\n');
    let buf=Buffer.alloc(0);
    s.on('data',chunk=>{
      buf=Buffer.concat([buf,chunk]);
      if(authenticated||buf.length<6)return;
      const len=buf[1]&127;
      assert.equal(buf[0],0x81);assert.ok(buf[1]&128);assert.ok(len<126);
      if(buf.length<6+len)return;
      const mask=buf.subarray(2,6),bytes=buf.subarray(6,6+len);
      const data=Buffer.from(bytes.map((v,i)=>v^mask[i%4]));
      assert.deepEqual(JSON.parse(data.toString()),{type:'authenticate',ticket:token});
      authenticated=true;
      s.write(frame({type:'snapshot',revision:'2:OPEN'}));
      setTimeout(()=>s.write(frame({type:'snapshot',revision:'3:ACKNOWLEDGED'})),50);
    });
  });
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  const port=server.address().port;
  const local='http://127.0.0.1:'+port;
  const status={dataset:{url:base+'live?review_id=abc',ticketUrl:base+'live/ticket?review_id=abc',ticketProof:proof,revision:'2:OPEN',editable:'true',login:base},textContent:''};
  let resolveReload;
  const reload=new Promise(resolve=>{resolveReload=resolve});
  const context={window:{location:{origin,href:base+'cabinet?review_id=abc',reload(){reloaded=true;resolveReload()}},addEventListener(){}},
    document:{getElementById:()=>status,addEventListener(){}},URL,AbortController,JSON,
    fetch:(url,opts)=>fetch(url.replace(origin,local),opts),
    WebSocket:function(url){return new WebSocket(url.replace(origin.replace('https','wss'),local.replace('http','ws')))},
    setTimeout,clearTimeout};
  vm.runInNewContext(source,context);
  let timeout;try{await Promise.race([reload,new Promise((_,reject)=>{timeout=setTimeout(()=>reject(Error(status.textContent)),5000)})]);}finally{clearTimeout(timeout)}
  assert.ok(ticketIssued&&authenticated&&reloaded);
  console.log('PASS real loopback HTTP + WebSocket: ticket, first-frame authentication, snapshot, updated revision.');
})().catch(error=>{console.error(error);process.exitCode=1;}).finally(()=>{if(socket)socket.destroy();if(server){server.closeAllConnections();server.close();}});
