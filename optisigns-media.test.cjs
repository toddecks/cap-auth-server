const {test}=require('node:test');
const assert=require('node:assert/strict');
const {original,copyMissing}=require('./optisigns-media');
const row={id:'rev',asset_id:'asset',metadata:{source_key:'x.png'},revision_hash:'hash'};
const asset={_id:'asset',AWSS3ID:'x.png',returnedUrl:'https://smallapp.optisigns.com/api/file-cdn/signagecloud-prd/x.png?Signature=test&origin=true'};
test('only use exact originals and allowed hosts',()=>{
  assert(original(asset,row));
  for(const patch of [{_id:'b'},{AWSS3ID:'other'},{returnedUrl:null},{returnedUrl:asset.returnedUrl.replace('true','false')},{returnedUrl:asset.returnedUrl.replace('smallapp.optisigns.com','example.org')}])assert.equal(original({...asset,...patch},row),null);
});
async function run({found=asset,mime='image/png',win=true,rows=[row]}={}){
  const calls=[];
  const db={from(){return this},select(){return this},eq(){return this},is(){return this},order(){return this},limit(){return {data:rows}},update(v){calls.push('update');return {eq(){return this},is(k,val){assert.equal(val,null);return this},select(){return {data:win?[row]:[]}}}},
  storage:{from(){return {upload(path,bytes,opts){calls.push('upload');assert.equal(opts.upsert,false);return {}},remove(){calls.push('remove')}}}}};
  const stats=await copyMissing(db,'test',async(url,opts)=>{
    if(opts.method==='POST'){calls.push('lookup');return Response.json({data:{a0:{page:{edges:[{node:found}]}}}})}
    calls.push('download');assert(!opts.headers);assert.equal(opts.redirect,'error');return new Response('bytes',{headers:{'Content-Type':mime}});
  });
  return {calls,stats};
}
test('copy and attach',async()=>assert.equal((await run()).stats.copied,1));
test('nothing missing skips provider',async()=>assert.deepEqual((await run({rows:[]})).calls,[]));
test('no link keeps revision available for manual import',async()=>assert.deepEqual((await run({found:{...asset,returnedUrl:null}})).calls,['lookup']));
test('do not save error page',async()=>assert.deepEqual((await run({mime:'text/html'})).calls,['lookup','download']));
test('manual attachment wins race',async()=>assert.deepEqual((await run({win:false})).calls,['lookup','download','upload','update','remove']));
