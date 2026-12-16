const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const source = fs.readFileSync(require('node:path').join(__dirname,'../assets/review-index.js'),'utf8');
async function test(o={}) {
  const calls=[],status={},help={}; let install, timer, ready=!o.first, pending, attempts=0;
  const token={domain:'relits.bitrix24.ru',access_token:'test-token-not-real'};
  const BX24={install(f){install=f}, init(f){if(o.noInit)return; pending=f; if(!ready)install(); else f()}, installFinish(){calls.push('finish');if(!ready){ready=true;pending()}}, getAuth(){return o.noAuth||o.refresh?false:token}, refreshAuth(f){calls.push('refresh');f(o.noAuth?false:{...token,access_token:'refreshed-token-not-real'})}, callMethod(){throw Error('must not call browser REST')},placement:{info(){return {options:o.review?{review_id:o.review}:{}}}}};
  const window={self:{},top:{},location:{search:o.direct?'?review_id='+o.direct:'',replace(x){calls.push(['redirect',x])}}};if(o.top)window.top=window.self;
  const ctx={BX24,window,URLSearchParams,document:{getElementById:id=>id==='status'?status:help},setTimeout:f=>{timer=f;return 1},clearTimeout:()=>{timer=null},fetch:(u,r)=>{calls.push(['fetch',u,JSON.parse(r.body)]);attempts++;const expired=o.expired&&(attempts===1||o.expiredAgain);return Promise.resolve({ok:!o.http&&!expired,status:expired?401:(o.http||200),json:()=>Promise.resolve(expired?{error:'bitrix_token_expired'}:{ok:!o.denied})})}};
  vm.runInNewContext(source,ctx);if(o.noInit)timer();await new Promise(r=>setImmediate(r));return {calls,status};
}
(async()=>{
 let r=await test();assert.equal(r.calls[0],'finish');assert.deepEqual(r.calls[1],['fetch','/sbis-review/auth/bitrix',{domain:'relits.bitrix24.ru',access_token:'test-token-not-real'}]);assert.deepEqual(r.calls[2],['redirect','/sbis-review/cabinet']);
 r=await test({first:true});assert.equal(r.calls.filter(x=>x==='finish').length,1);assert.equal(r.calls.at(-1)[1],'/sbis-review/cabinet');
 r=await test({review:'abc-123'});assert.equal(r.calls.at(-1)[1],'/sbis-review/cabinet?review_id=abc-123');
 r=await test({refresh:true});assert.equal(r.calls[1],'refresh');assert.equal(r.calls.at(-1)[0],'redirect');
 r=await test({noAuth:true});assert.match(r.status.textContent,/не передал/);assert.equal(r.calls.some(x=>x[0]==='fetch'),false);
 r=await test({http:502});assert.match(r.status.textContent,/HTTP 502/);
 r=await test({denied:true});assert.match(r.status.textContent,/не подтвердил/);
 r=await test({top:true});assert.equal(r.calls.length,0);
 r=await test({noInit:true});assert.match(r.status.textContent,/Тайм-аут/);
 r=await test({review:'old-placement',direct:'87ca94d5-8f90-41f4-a57f-da886de65bc4'});assert.equal(r.calls.at(-1)[1],'/sbis-review/cabinet?review_id=87ca94d5-8f90-41f4-a57f-da886de65bc4');
 r=await test({review:'old-placement',direct:'invalid'});assert.equal(r.calls.at(-1)[1],'/sbis-review/cabinet?review_id=old-placement');
 r=await test({expired:true});assert.equal(r.calls.filter(x=>x==='refresh').length,1);assert.equal(r.calls.filter(x=>Array.isArray(x)&&x[0]==='fetch').length,2);assert.equal(r.calls.at(-1)[0],'redirect');assert.equal(r.calls.filter(x=>Array.isArray(x)&&x[0]==='fetch').at(-1)[2].access_token,'refreshed-token-not-real');
 r=await test({expired:true,expiredAgain:true});assert.equal(r.calls.filter(x=>x==='refresh').length,1);assert.equal(r.calls.filter(x=>Array.isArray(x)&&x[0]==='fetch').length,2);assert.match(r.status.textContent,/Не удалось обновить/);
 r=await test({http:401});assert.equal(r.calls.filter(x=>x==='refresh').length,0);assert.match(r.status.textContent,/HTTP 401/);
 console.log('PASS 14/14 mocked SDK scenarios');
})().catch(e=>{console.error(e);process.exit(1)});
