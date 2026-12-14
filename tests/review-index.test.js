const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const path = require('node:path');
const source = fs.readFileSync(path.join(__dirname,'../assets/review-index.js'),'utf8');
async function scenario(opts={}) {
  const calls=[], status={}, help={};
  const window={self:{},top:{},location:{replace(x){calls.push(['redirect',x])}}};
  if(opts.top) window.top=window.self;
  const auth={domain:'relits.bitrix24.ru',access_token:'fake-token-for-test'};
  const BX24={init(f){calls.push('init');f()},installFinish(){calls.push('finish')},callMethod(m,p,f){calls.push(m);f({error:()=>opts.restError||null,data:()=>({ID:'123',NAME:'Test'})})},getAuth(){return auth},placement:{info:()=>({options:opts.review?{review_id:opts.review}:{}})}};
  const ctx={window,document:{getElementById:(id)=>id==='status'?status:help},BX24,setTimeout:()=>123,clearTimeout:()=>{},encodeURIComponent,fetch:(url,req)=>{calls.push(['fetch',url,JSON.parse(req.body)]);return Promise.resolve({ok:!opts.httpError,status:opts.httpError||200,json:()=>Promise.resolve({ok:true})})}};
  vm.runInNewContext(source,ctx); await new Promise(resolve=>setImmediate(resolve));
  return {calls,status};
}
(async()=>{
 let r=await scenario();assert.deepEqual(r.calls,['init','finish','user.current',['fetch','/sbis-review/auth/bitrix',{domain:'relits.bitrix24.ru',access_token:'fake-token-for-test'}],['redirect','/sbis-review/cabinet']]);
 r=await scenario({review:'abc-123'});assert.deepEqual(r.calls.at(-1),['redirect','/sbis-review/cabinet?review_id=abc-123']);
 r=await scenario({restError:'denied'});assert.equal(r.calls.length,3);assert.match(r.status.textContent,/не вернул/);
 r=await scenario({httpError:502});assert.equal(r.calls.length,4);assert.match(r.status.textContent,/HTTP 502/);
 r=await scenario({top:true});assert.equal(r.calls.length,0);assert.match(r.status.textContent,/меню Bitrix24/);
 console.log('PASS: ID-Control bootstrap: 5/5 mocked SDK scenarios');
})().catch(e=>{console.error(e);process.exit(1)});
