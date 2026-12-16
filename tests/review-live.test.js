const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync(require('node:path').join(__dirname,'../assets/review-live.js'),'utf8');
const base='https://review.example/sbis-review/';
function setup(opts={}) {
  const calls=[], sockets=[], timers=new Map(), listeners={}, windowListeners={};
  let timerId=0;
  const status={
    dataset:{url:base+'live?review_id=abc',revision:opts.revision||'2:RECLASSIFY_PENDING',editable:String(!!opts.editable),login:base+'?review_id=abc',sessionUrl:base+'live/session'},
    textContent:'',appendChild(node){calls.push(['link',node.href,node.textContent]);}
  };
  class Socket {
    constructor(url){this.url=url;sockets.push(this);}
    close(){this.closed=true;}
    open(){this.onopen();}
    sendMessage(m){this.onmessage({data:JSON.stringify(m)});}
    disconnect(code=1006){this.onclose({code});}
  }
  const location={href:base+'cabinet?review_id=abc',origin:'https://review.example',reload(){calls.push('reload')},replace(url){calls.push(['replace',url])}};
  const window={location,addEventListener(n,f){windowListeners[n]=f},confirm(){return false}};
  const document={getElementById:()=>status,addEventListener(n,f){listeners[n]=f},createElement(){return {addEventListener(){}}}};
  const ctx={document,window,WebSocket:Socket,URL,JSON,fetch(){calls.push('session-check');return Promise.resolve({status:opts.sessionStatus||204})},
    setTimeout(f,ms){timers.set(++timerId,{f,ms});return timerId},clearTimeout(id){timers.delete(id)}};
  vm.runInNewContext(source,ctx);
  function timer(ms){let next=[...timers].find(([,v])=>v.ms===ms);assert.ok(next,'timer '+ms);timers.delete(next[0]);next[1].f()}
  return {calls,sockets,status,listeners,windowListeners,timer};
}
(async()=>{
  let t=setup(),s=t.sockets[0];
  assert.equal(s.url,'wss://review.example/sbis-review/live?review_id=abc');
  s.open();s.sendMessage({type:'snapshot',revision:'2:RECLASSIFY_PENDING'});
  assert.equal(t.calls.length,0);
  s.sendMessage({type:'heartbeat'});assert.equal(t.calls.length,0);
  s.sendMessage({type:'snapshot',revision:'3:OPEN'});
  assert.deepEqual(t.calls,['reload']);assert.equal(s.closed,true);

  // Result arrived after HTML generation but before socket connected.
  t=setup();t.sockets[0].sendMessage({type:'snapshot',revision:'3:DUPLICATE'});
  assert.deepEqual(t.calls,['reload']);

  // List revision changes when a document is registered or closed.
  t=setup({revision:'hash-a'});t.sockets[0].sendMessage({type:'snapshot',revision:'hash-b'});
  assert.deepEqual(t.calls,['reload']);

  // A normal disconnect + missed update; reconnect reads current snapshot.
  t=setup();s=t.sockets[0];s.disconnect();t.timer(500);
  assert.equal(t.sockets.length,2);
  t.sockets[1].sendMessage({type:'snapshot',revision:'3:OPEN'});
  assert.deepEqual(t.calls,['session-check','reload']);

  // No unsaved changes in an OPEN form => safe auto refresh.
  t=setup({editable:true,revision:'1:OPEN'});t.sockets[0].sendMessage({type:'snapshot',revision:'2:RECLASSIFY_PENDING'});assert.deepEqual(t.calls,['reload']);

  // Dirty form never reloads automatically.
  t=setup({editable:true,revision:'1:OPEN'});
  t.listeners.input({target:{closest(){return true}}});
  t.sockets[0].sendMessage({type:'snapshot',revision:'2:RECLASSIFY_PENDING'});
  assert.equal(t.calls[0][0],'link');assert.ok(!t.calls.includes('reload'));assert.match(t.status.textContent,/другим сотрудником/);

  // Expiry while pending => SDK reauthorization retaining document.
  t=setup();t.sockets[0].sendMessage({type:'session_expired'});
  assert.deepEqual(t.calls,[['replace',base+'?review_id=abc']]);

  // Expired session during upgrade is recognized via session endpoint.
  t=setup({sessionStatus:403});t.sockets[0].disconnect();await new Promise(r=>setImmediate(r));
  assert.deepEqual(t.calls,['session-check',['replace',base+'?review_id=abc']]);

  // Dirty input remains intact if session expires.
  t=setup({editable:true});t.listeners.change({target:{closest(){return true}}});
  t.sockets[0].disconnect(4001);assert.equal(t.calls[0][0],'link');assert.match(t.status.textContent,/Сеанс закончился/);

  // Browser navigations and submits stop socket.
  t=setup({editable:true});t.listeners.submit({target:{matches(){return true}}});assert.equal(t.sockets[0].closed,true);
  t.sockets[0].sendMessage({type:'snapshot',revision:'changed'});assert.equal(t.calls.length,0);

  // Application heartbeat watchdog detects silent broken proxies.
  t=setup();t.timer(45000);assert.equal(t.sockets[0].closed,true);

  // BFCache pages reconnect and receive snapshots.
  t=setup();t.windowListeners.pagehide();t.windowListeners.pageshow({persisted:true});assert.equal(t.sockets.length,2);
  t.sockets[1].sendMessage({type:'snapshot',revision:'3:OPEN'});assert.deepEqual(t.calls,['reload']);
  console.log('PASS 12/12 WebSocket UI scenarios');
})().catch(e=>{console.error(e);process.exit(1)});
