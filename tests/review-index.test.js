const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const path = require('node:path');
const source = fs.readFileSync(path.join(__dirname,'../assets/review-index.js'),'utf8');
async function scenario(opts={}) {
  const calls=[], status={}, help={};
  const window={self:{},top:{},location:{replace(x){calls.push(['redirect',x])}}};
  if(opts.top) window.top=window.self;
  let first, pending, finished=!opts.first, timer;
  const auth={domain:'relits.bitrix24.ru',access_token:'fake-token-for-test'};
  const BX24={install(f){calls.push('install');first=f},init(f){calls.push('init'); if(opts.noInit)return; pending=f; if(!finished){if(first)first()}else f()},installFinish(){calls.push('finish'); if(!finished){finished=true; const cb=pending;pending=null;cb()}},callMethod(m,p,f){calls.push(m);if(!opts.noUser)f({error:()=>opts.restError||null,data:()=>({ID:'123',NAME:'Test'})})},getAuth(){return auth},placement:{info:()=>({options:opts.review?{review_id:opts.review}:{}})}};
  const ctx={window,document:{getElementById:(id)=>id==='status'?status:help},BX24,setTimeout:f=>{timer=f;return 123},clearTimeout:()=>{timer=null},encodeURIComponent,fetch:(url,req)=>{calls.push(['fetch',url,JSON.parse(req.body)]);return Promise.resolve({ok:!opts.httpError,status:opts.httpError||200,json:()=>Promise.resolve({ok:true})})}};
  vm.runInNewContext(source,ctx); if(opts.noInit||opts.noUser)timer(); await new Promise(resolve=>setImmediate(resolve));
  return {calls,status};
}
(async()=>{
 let r=await scenario();assert.deepEqual(r.calls,['install','init','finish','user.current',['fetch','/sbis-review/auth/bitrix',{domain:'relits.bitrix24.ru',access_token:'fake-token-for-test'}],['redirect','/sbis-review/cabinet']]);
 r=await scenario({first:true});assert.deepEqual(r.calls.slice(0,5),['install','init','finish','finish','user.current']);assert.equal(r.calls.at(-1)[1],'/sbis-review/cabinet');
 r=await scenario({review:'abc-123'});assert.deepEqual(r.calls.at(-1),['redirect','/sbis-review/cabinet?review_id=abc-123']);
 r=await scenario({restError:'denied'});assert.match(r.status.textContent,/не вернул/);
 r=await scenario({httpError:502});assert.match(r.status.textContent,/HTTP 502/);
 r=await scenario({top:true});assert.equal(r.calls.length,0);assert.match(r.status.textContent,/меню Bitrix24/);
 r=await scenario({noInit:true});assert.match(r.status.textContent,/Тайм-аут: Ожидание BX24.init/);
 r=await scenario({noUser:true});assert.match(r.status.textContent,/Тайм-аут: Получение сотрудника/);
 console.log('PASS: 8/8 mocked SDK scenarios (including first-install init gate)');
})().catch(e=>{console.error(e);process.exit(1)});
