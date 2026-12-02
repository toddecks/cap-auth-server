'use strict';
// Shared, freshly completed catalog; concurrent callers share an in-flight refresh.
const cache=new WeakMap();
const PAGE_SIZE=1000, PARALLEL_PAGES=8, TTL_MS=60000;
async function releaseCatalog(db,now=Date.now()) {
 if(!db)throw Error('Release database is unavailable.');
 const prior=cache.get(db);
 if(prior&&(prior.pending||now-prior.at<TTL_MS))return prior.promise;
 const entry={at:now,pending:true,promise:null};
 const started=Date.now();
 const page=async offset=>{
  const {data,error}=await db.from('psdata_loads_api')
   .select('scheduleDate,scheduleTime,poRel,carrierName,location,bolNumber,masterBolNumber,cancelLoad,unloadingDoor,customerNo,arrivalDate,arrivalTime,shipDate,shipTime')
   .order('scheduleDate').order('bolNumber').range(offset,offset+PAGE_SIZE-1);
  if(error)throw error;
  return data||[];
 };
 entry.promise=(async()=>{
  const rows=await page(0);
  if(rows.length<PAGE_SIZE)return rows;
  for(let offset=PAGE_SIZE;;offset+=PAGE_SIZE*PARALLEL_PAGES){
   const pages=await Promise.all(Array.from({length:PARALLEL_PAGES},(_,i)=>page(offset+i*PAGE_SIZE)));
   for(const batch of pages){rows.push(...batch);if(batch.length<PAGE_SIZE)return rows;}
  }
 })().then(rows=>{entry.pending=false;entry.at=now+(Date.now()-started);return rows;})
 .catch(error=>{if(cache.get(db)===entry)cache.delete(db);throw error;});
 cache.set(db,entry);return entry.promise;
}
module.exports={releaseCatalog};

// Filter on the server before applying the exact reference/list rules locally.
// Ordered characters allow punctuation and expanded shorthand (968751/510)
// while the final matcher still rejects incomplete and unrelated references.
async function readReleaseCandidates(db,release){
 release=require('./release-list').primary(release);
 if(!db)throw Error('Release database is unavailable.');
 const key=String(release||'').normalize('NFKC').toUpperCase().replace(/[^0-9]/g,'');
 if(!key)return [];
 // A short fragment must not trigger a broad catalog scan. Only an exact
 // short reference is eligible; longer references retain punctuation support.
 const pattern=key.length<4?String(release).trim():'%'+key.split('').join('%')+'%';
 const rows=[];
 for(let offset=0;;offset+=PAGE_SIZE){
  const columns='scheduleDate,scheduleTime,poRel,carrierName,location,bolNumber,masterBolNumber,cancelLoad,unloadingDoor,customerNo,arrivalDate,arrivalTime,shipDate,shipTime';
  let query;
  if(key.length>=4&&typeof db.rpc==='function'){
   query=db.rpc('shipping_release_candidates',{release_input:String(release).trim()}).select(columns);
  }else{
   // from() is a query builder; filters exist only after select(). A short
   // reference must not throw and take down the entire arrival batch.
   query=db.from('psdata_loads_api').select(columns).or('poRel.ilike.'+pattern+(/^\d{6,12}$/.test(String(release))?',poRel.ilike.%'+String(release).slice(-3)+'%':''));
  }
  const {data,error}=await query
   .order('scheduleDate').order('bolNumber').range(offset,offset+PAGE_SIZE-1);
  if(error)throw error;rows.push(...(data||[]));if(!data||data.length<PAGE_SIZE)return rows;
 }
}
const candidateCaches=new WeakMap();
function releaseCandidates(db,release){
 if(!db)return Promise.reject(Error('Release database is unavailable.'));
 const key=String(require('./release-list').primary(release)||'').normalize('NFKC').trim().toUpperCase();
 let entries=candidateCaches.get(db);if(!entries){entries=new Map();candidateCaches.set(db,entries);}
 const old=entries.get(key);
 if(old&&(old.pending||Date.now()-old.at<10000))return old.promise;
 const entry={pending:true,at:Date.now(),promise:null};
 entry.promise=readReleaseCandidates(db,key).then(rows=>{entry.pending=false;entry.at=Date.now();return rows;}).catch(error=>{if(entries.get(key)===entry)entries.delete(key);throw error;});
 entries.set(key,entry);
 while(entries.size>1000){const first=entries.keys().next().value;if(entries.get(first).pending)break;entries.delete(first);}
 return entry.promise;
}
module.exports.releaseCandidates=releaseCandidates;

async function releaseCandidatesForMany(db,releases){
 const keys=[...new Set(releases.map(r=>require('./release-list').primary(r)).map(r=>String(r||'').normalize('NFKC').replace(/[^0-9]/g,'')).filter(Boolean))];
 const results=new Array(keys.length);let next=0;
 await Promise.all(Array.from({length:Math.min(8,keys.length)},async()=>{
  while(next<keys.length){const i=next++;results[i]=await releaseCandidates(db,keys[i]);}
 }));
 return [...new Map(results.flat().map(row=>[JSON.stringify(row),row])).values()];
}
module.exports.releaseCandidatesForMany=releaseCandidatesForMany;
