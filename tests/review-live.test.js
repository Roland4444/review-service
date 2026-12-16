const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync(require('node:path').join(__dirname,'../assets/review-live.js'),'utf8');
const base='https://review.example/sbis-review/';
const token='a'.repeat(64), token2='b'.repeat(64), proof='c'.repeat(64);
const flush=()=>new Promise(r=>setImmediate(r));
function setup(opts={}) {
  const calls=[], sockets=[], timers=new Map(), listeners={}, windowListeners={}, requests=[];
  let timerId=0;
  const status={
    dataset:{url:base+'live?review_id=abc',revision:opts.revision||'2:RECLASSIFY_PENDING',editable:String(!!opts.editable),login:base+'?review_id=abc',ticketUrl:base+'live/ticket?review_id=abc',ticketProof:proof},
    textContent:'',appendChild(node){calls.push(['link',node.href,node.textContent]);}
  };
  class Socket {
    constructor(url){this.url=url;this.frames=[];sockets.push(this);}
    send(text){this.frames.push(JSON.parse(text));}
    close(){this.closed=true;}
    open(protocol='sbis-review.v1'){this.protocol=protocol;this.onopen();}
    sendMessage(m){this.onmessage({data:JSON.stringify(m)});}
    disconnect(code=1006){this.onclose({code});}
  }
  const location={href:base+'cabinet?review_id=abc',origin:'https://review.example',reload(){calls.push('reload')},replace(url){calls.push(['replace',url])}};
  const window={location,addEventListener(n,f){windowListeners[n]=f},confirm(){return false}};
  const document={getElementById:()=>status,addEventListener(n,f){listeners[n]=f},createElement(){return {addEventListener(){}}}};
  const ctx={document,window,WebSocket:Socket,URL,JSON,AbortController,fetch(url,options){
      requests.push({url,options});
      if(opts.fetch)return opts.fetch(url,options);
      let code=opts.ticketStatus||200;
      return Promise.resolve({status:code,ok:code===200,json:async()=>({ticket:requests.length===1?token:token2})});
    },
    setTimeout(f,ms){timers.set(++timerId,{f,ms});return timerId},clearTimeout(id){timers.delete(id)}};
  vm.runInNewContext(source,ctx);
  function timer(ms){let next=[...timers].find(([,v])=>v.ms===ms);assert.ok(next,'timer '+ms);timers.delete(next[0]);next[1].f()}
  return {calls,sockets,status,listeners,windowListeners,timer,requests};
}
async function ready(opts){let t=setup(opts);await flush();return t;}
(async()=>{
  let t=await ready(),s=t.sockets[0];
  assert.equal(t.requests[0].url,base+'live/ticket?review_id=abc');
  assert.equal(t.requests[0].options.method,'POST');
  assert.equal(t.requests[0].options.credentials,'same-origin');
  assert.equal(t.requests[0].options.mode,'same-origin');
  assert.equal(t.requests[0].options.referrerPolicy,'origin');
  assert.equal(t.requests[0].options.headers['Content-Type'],'application/json');
  assert.deepEqual(JSON.parse(t.requests[0].options.body),{proof});
  assert.equal(s.url,'wss://review.example/sbis-review/live?review_id=abc');
  assert.equal(s.frames.length,0);
  assert.ok(!s.url.includes(token));
  s.open();assert.deepEqual(s.frames,[{type:'authenticate',ticket:token}]);s.sendMessage({type:'snapshot',revision:'2:RECLASSIFY_PENDING'});
  assert.equal(t.calls.length,0);
  assert.match(t.status.textContent,/Канал обновлений подключён/);
  s.sendMessage({type:'heartbeat'});assert.equal(t.calls.length,0);
  s.sendMessage({type:'snapshot',revision:'3:OPEN'});
  assert.deepEqual(t.calls,['reload']);assert.equal(s.closed,true);

  // Every final state received via WebSocket refreshes the current document.
  for (const finalState of ['CREATED','EXISTING','NOT_DOCUMENT','VALIDATION_FAILED','REJECTED','RECONCILE','DRY_RUN']) {
    t=await ready({revision:'2:ACKNOWLEDGED'});s=t.sockets[0];s.open();
    s.sendMessage({type:'snapshot',revision:'2:ACKNOWLEDGED'});
    assert.equal(t.calls.length,0);
    s.sendMessage({type:'snapshot',revision:'3:'+finalState});
    assert.deepEqual(t.calls,['reload']);assert.equal(s.closed,true);
  }

  // Reconnect obtains fresh ticket; never reuses redeemed ticket.
  t=await ready();s=t.sockets[0];s.disconnect();assert.match(t.status.textContent,/Upgrade не прошёл/);
  t.timer(500);await flush();
  assert.equal(t.sockets.length,2);
  t.sockets[1].open();assert.deepEqual(t.sockets[1].frames,[{type:'authenticate',ticket:token2}]);t.sockets[1].sendMessage({type:'snapshot',revision:'3:OPEN'});
  assert.deepEqual(t.calls,['reload']);

  // List changes and result that raced initial HTML.
  t=await ready({revision:'hash-a'});s=t.sockets[0];s.open();s.sendMessage({type:'snapshot',revision:'hash-b'});
  assert.deepEqual(t.calls,['reload']);

  // Dirty form never reloads automatically.
  t=await ready({editable:true,revision:'1:OPEN'});s=t.sockets[0];s.open();
  t.listeners.input({target:{closest(){return true}}});
  s.sendMessage({type:'snapshot',revision:'2:RECLASSIFY_PENDING'});
  assert.equal(t.calls[0][0],'link');assert.ok(!t.calls.includes('reload'));assert.ok(s.closed);

  // Expiry from authenticated ticket endpoint.
  t=await ready({ticketStatus:403});assert.equal(t.sockets.length,0);
  assert.deepEqual(t.calls,[['replace',base+'?review_id=abc']]);

  // Expiry over the socket.
  t=await ready();s=t.sockets[0];s.open();s.sendMessage({type:'session_expired'});
  assert.deepEqual(t.calls,[['replace',base+'?review_id=abc']]);

  // Dirty inputs stay intact on expiry.
  t=await ready({editable:true});t.listeners.change({target:{closest(){return true}}});
  t.sockets[0].disconnect(4001);assert.equal(t.calls[0][0],'link');assert.match(t.status.textContent,/Сеанс закончился/);

  // Submit cancels connection.
  t=await ready({editable:true});s=t.sockets[0];s.open();
  t.listeners.submit({target:{matches(){return true}}});assert.equal(s.closed,true);
  s.sendMessage({type:'snapshot',revision:'changed'});assert.equal(t.calls.length,0);

  // Proxy accepts socket without any subprotocol: authentication still sent.
  t=await ready();s=t.sockets[0];s.open('');assert.deepEqual(s.frames,[{type:'authenticate',ticket:token}]);
  t.timer(12000);assert.ok(s.closed);assert.match(t.status.textContent,/авторизации/);

  // Handshake and heartbeat timeouts are separate.
  t=await ready();s=t.sockets[0];t.timer(10000);assert.ok(s.closed);assert.match(t.status.textContent,/Upgrade/);
  t=await ready();s=t.sockets[0];s.open();s.sendMessage({type:'snapshot',revision:'2:RECLASSIFY_PENDING'});t.timer(45000);assert.ok(s.closed);

  // HTTP ticket failure never starts an unauthorized socket.
  t=await ready({ticketStatus:502});assert.equal(t.sockets.length,0);assert.match(t.status.textContent,/HTTP 502/);
  t=await ready({ticketStatus:400});assert.equal(t.sockets.length,0);assert.match(t.status.textContent,/HTTP 400/);assert.equal(t.calls.length,0);

  // Cancel pending HTTP request on navigation, even if it resolves later.
  let resolve;
  t=setup({fetch:()=>new Promise(r=>{resolve=r})});
  t.windowListeners.pagehide();assert.ok(t.requests[0].options.signal.aborted);
  resolve({status:200,ok:true,json:async()=>({ticket:token})});await flush();
  assert.equal(t.sockets.length,0);
  // BFCache pages reconnect with a fresh ticket.
  t=await ready();t.windowListeners.pagehide();t.windowListeners.pageshow({persisted:true});await flush();
  assert.equal(t.sockets.length,2);
  t.sockets[1].open();t.sockets[1].sendMessage({type:'snapshot',revision:'3:OPEN'});assert.deepEqual(t.calls,['reload']);

  // Ticket HTTP timeout, even if fetch never settles.
  t=setup({fetch:()=>new Promise(()=>{})});t.timer(10000);
  assert.ok(t.requests[0].options.signal.aborted);
  assert.match(t.status.textContent,/10 секунд/);
  console.log('PASS 16 WebSocket UI scenarios');
})().catch(e=>{console.error(e);process.exit(1)});
