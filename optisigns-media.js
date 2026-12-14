const {randomUUID} = require('node:crypto');
const bucket = 'optisigns-archive';
const table = 'optisigns_revisions';
const limit = 50 * 1024 * 1024;
const types = {'image/png':'png','image/jpeg':'jpg','image/webp':'webp','application/pdf':'pdf','video/mp4':'mp4'};

// Only consume a provider-supplied original for the exact source version.
// Never synthesize access signatures, store signed URLs, or use thumbnails.
function original(asset,row){
  const key=row.metadata.source_key;
  if(!key || asset?._id!==row.asset_id || asset.AWSS3ID!==key || !asset.returnedUrl)return null;
  const url=new URL(asset.returnedUrl);
  if(url.origin!=='https://smallapp.optisigns.com'||url.username||url.password||
     url.searchParams.get('origin')!=='true'||!url.searchParams.get('Signature')||
     decodeURIComponent(url.pathname)!=='/api/file-cdn/signagecloud-prd/'+key)return null;
  return url;
}
async function lookup(token,ids,fetcher){
  const fields=ids.map((id,i)=>'a'+i+':assets(query:{_id:'+JSON.stringify(id)+'},first:1){page{edges{node{_id AWSS3ID returnedUrl}}}}');
  const res=await fetcher('https://graphql-gateway.optisigns.com/graphql',{
    method:'POST',headers:{Authorization:'Bearer '+token,'Content-Type':'application/json'},
    body:JSON.stringify({query:'query { '+fields.join(' ')+' }'}),signal:AbortSignal.timeout(15000)
  });
  if(!res.ok)throw Error('Lookup failed');
  const result=await res.json();
  if(result.errors?.length)throw Error('Incomplete lookup');
  return ids.map((id,i)=>result.data?.['a'+i]?.page?.edges?.[0]?.node);
}
async function store(db,row,url,fetcher){
  const res=await fetcher(url,{redirect:'error',signal:AbortSignal.timeout(45000)});
  const mime=res.headers.get('content-type')?.split(';')[0].trim().toLowerCase();
  if(res.status!==200||!Object.hasOwn(types,mime)||Number(res.headers.get('content-length'))>limit){
    await res.body?.cancel(); throw Error('Invalid original');
  }
  const chunks=[];let size=0;
  for await(const chunk of res.body){
    size+=chunk.length;
    if(size>limit)throw Error('File too large');
    chunks.push(chunk);
  }
  if(!size)throw Error('Empty file');
  const path=row.id+'/'+randomUUID()+'.'+types[mime];
  const storage=db.storage.from(bucket);
  const upload=await storage.upload(path,Buffer.concat(chunks),{contentType:mime,upsert:false});
  if(upload.error)throw Error('Storage failure');
  const linked=await db.from(table).update({media_path:path}).eq('id',row.id)
    .eq('revision_hash',row.revision_hash).is('media_path',null).select('id');
  if(linked.error)throw Error('Link failure');
  if(!linked.data.length){await storage.remove([path]);return false;}
  return true;
}
async function copyMissing(db,token,fetcher=fetch){
  const {data,error}=await db.from(table).select('id,asset_id,metadata,revision_hash')
    .is('media_path',null).eq('metadata->>type','file')
    .order('archived_at',{ascending:false,nullsFirst:true}).order('first_seen_at',{ascending:false}).limit(20);
  if(error)throw Error('Archive unavailable');
  const stats={copied:0,unavailable:0,failed:0};
  if(!data.length)return stats;
  const assets=await lookup(token,data.map(row=>row.asset_id),fetcher);
  for(const [i,row] of data.entries()){
    try{
      const url=original(assets[i],row);
      if(!url){stats.unavailable++;continue;}
      if(await store(db,row,url,fetcher))stats.copied++;
    }catch{stats.failed++;}
    if(stats.copied+stats.failed>=3)break;
  }
  return stats;
}
module.exports={copyMissing,original};
