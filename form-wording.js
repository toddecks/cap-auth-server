'use strict';
const pages = new Set(['all-forms','shift-report','crane-inspection','forklift-inspection','operational-inspection','production-entry','guest','town-hall','fall-festival','veterans-day','walleye','fantasy-football','driver-survey','maintenance-log','maintenance-response','todd-requests','new-line','pickem-signup']);
function register(app,{auth,chart,roleRows,roleNames}) {
 async function identity(req) {
  const token=String(req.headers.authorization||'').replace(/^Bearer\s+/i,'');
  if(!token)return null;
  const {data,error}=await auth.auth.getUser(token);
  if(error||!data?.user)return null;
  const roles=roleNames(await roleRows(data.user.id));
  return {user:data.user,roles,admin:roles.some(r=>['admin','forms_admin'].includes(r))};
 }
 app.get('/api/form-wording/:page',async(req,res)=>{
  res.set('Cache-Control','no-store');
  if(req.params.page==='todd-requests'){const viewer=await identity(req).catch(()=>null);if(!viewer||!require('./todd-access').allowed(viewer.user,viewer.roles))return res.status(403).json({error:'Access denied.'});}
  if(!pages.has(req.params.page))return res.status(404).json({error:'Form not found.'});
  try {
   const [{data,error},who]=await Promise.all([chart.from('csp_form_wording').select('wording,revision').eq('page_key',req.params.page).maybeSingle(),identity(req)]);
   if(error)throw error;
   res.json({wording:data?.wording||{},revision:data?.revision||0,canEdit:!!who?.admin});
  }catch{return res.status(503).json({error:'Form wording is temporarily unavailable.'});}
 });
 app.put('/api/form-wording/:page',async(req,res)=>{
  res.set('Cache-Control','no-store');
  if(req.params.page==='todd-requests'){const viewer=await identity(req).catch(()=>null);if(!viewer||!require('./todd-access').allowed(viewer.user,viewer.roles))return res.status(403).json({error:'Access denied.'});}
  if(!pages.has(req.params.page))return res.status(404).json({error:'Form not found.'});
  try {
   const who=await identity(req);if(!who)return res.status(401).json({error:'Please sign in.'});
   if(!who.admin)return res.status(403).json({error:'Only administrators can edit form wording.'});
   const {wording,revision}=req.body||{};
   if(!Number.isSafeInteger(revision)||revision<0||!wording||Array.isArray(wording)||typeof wording!=='object'||Object.keys(wording).length>1000||JSON.stringify(wording).length>500000||Object.entries(wording).some(([k,v])=>!k.trim()||k.length>5000||typeof v!=='string'||!v.trim()||v.length>5000))return res.status(400).json({error:'Enter valid form text (up to 5,000 characters per item).'});
   const row={page_key:req.params.page,wording,revision:revision+1,updated_at:new Date().toISOString(),updated_by:who.user.id};
   const query=revision===0?chart.from('csp_form_wording').insert(row):chart.from('csp_form_wording').update(row).eq('page_key',req.params.page).eq('revision',revision);
   const {data,error}=await query.select('revision').maybeSingle();
   if(error?.code==='23505'||!error&&!data)return res.status(409).json({error:'Another administrator saved changes. Reopen the editor to load the latest wording.'});
   if(error)throw error;
   res.json({ok:true,revision:data.revision});
  }catch{return res.status(503).json({error:'Wording could not be saved. Your edits are still in the editor.'});}
 });
}
module.exports={register,pages};
