'use strict';
const TABLE_ROLES=Object.freeze({
 rbi_alarm_all:['alarm_logs'],
 psdata_loads:['production','shipping_overview','shipping_performance','shipping','receiving','customer_summary','bonus_report'],
 psdata_loads_api:['production','shipping_overview','shipping_performance','shipping','receiving','customer_summary','bonus_report'],
 psdata_production_tags:['production','shipping_overview','shipping_performance','customer_summary','bonus_report'],
 psdata_production_tags_api:['production','shipping_overview','shipping_performance','customer_summary','bonus_report'],
 psdata_iso_complaints:['iso'],v_iso_complaints:['iso'],
 psdata_appt_in:['receiving','customer_summary','shipping_overview','shipping_performance'],
 psdata_cust_inv:['inventory'],psdata_cust_inv_active_api:['inventory'],
 v_production_bonus_metrics:['bonus_report'],v_production_bonus:['bonus_report'],
 v_bonus_calendar_machine_v1:['bonus_report'],v_bonus_calendar_rbi_v1:['bonus_report'],
 v_shift_cycle_machine_v2:['production','bonus_report'],psdata_production_records:['production','shipping_overview','shipping_performance','receiving'],
 psdata_active_setups:['production'],inbound_weight_variance_api:['receiving']
});
const MONITOR_TABLES=new Set(['rbi_alarm_all','psdata_loads_api', 'psdata_production_tags_api', 'psdata_iso_complaints', 'v_iso_complaints', 'psdata_appt_in', 'psdata_cust_inv_active_api', 'v_production_bonus_metrics', 'v_production_bonus', 'v_bonus_calendar_machine_v1', 'v_bonus_calendar_rbi_v1', 'v_shift_cycle_machine_v2', 'psdata_production_records', 'inbound_weight_variance_api']);
const HIDDEN_COLUMNS=new Set(['raw_json','po_number','poNumber','poRel','specialInstructions']);
const hasAccess=(roles,table)=>Array.isArray(roles)&&!!TABLE_ROLES[table]&&(roles.includes('admin')||(roles.includes('operating_monitor')?MONITOR_TABLES.has(table):TABLE_ROLES[table].some(r=>roles.includes(r))));
// Column-only selection: no embedding, RPCs, relation traversal or computed fields; flat column aliases are safe.
const validSelect=value=>typeof value==='string'&&value.length<=4096&&value.split(',').every(v=>v==='*'||/^(?:[A-Za-z_][A-Za-z0-9_]*:)?[A-Za-z_][A-Za-z0-9_]*$/.test(v));
function gate({loadAccess,table:fixedTable}){return async(req,res,next)=>{
 res.set('Cache-Control','private, no-store');
 if(req.method!=='GET'&&req.method!=='HEAD')return res.status(405).json({error:'Report data is read-only.'});
 const token=String(req.headers.authorization||'').match(/^Bearer\s+(\S+)$/i)?.[1];
 if(!token||token.length>16000)return res.status(401).json({error:'BI sign-in is required.'});
 try{
  const access=await loadAccess(token);if(!access?.user?.id)return res.status(401).json({error:'Invalid or expired BI sign-in.'});
  const table=fixedTable||req.params?.table||req.query?.table||'psdata_loads_api';
  if(typeof table!=='string'||!hasAccess(access.roles,table))return res.status(403).json({error:'You do not have access to this report data.'});
  if(req.query?.select!=null&&!validSelect(req.query.select))return res.status(400).json({error:'Select plain report columns only.'});
  if(access.roles.includes('operating_monitor')&&!access.roles.includes('admin')){
   if(req.query.export||req.query.format||String(req.headers.accept||'').includes('text/csv'))return res.status(403).json({error:'Exports are not allowed for monitoring accounts.'});
   if(Object.keys(req.query).some(k=>HIDDEN_COLUMNS.has(k))||['or','and'].some(k=>req.query[k]&&/raw_json|po_number|poNumber|poRel|specialInstructions/.test(String(req.query[k]))))return res.status(403).json({error:'Restricted report filters.'});
   req.biDataViewer=true;
   const sendJson=res.json.bind(res);res.json=value=>sendJson(JSON.parse(JSON.stringify(value,(key,val)=>HIDDEN_COLUMNS.has(key)?undefined:val)));
   const send=res.send.bind(res);res.send=value=>{if(typeof value==='string'){try{value=JSON.stringify(JSON.parse(value),(key,val)=>HIDDEN_COLUMNS.has(key)?undefined:val);}catch{}}return send(value);};
   const selection=req.query.select||'*';
   req.biDataSelect=selection==='*'?'*':selection.split(',').filter(c=>!HIDDEN_COLUMNS.has(c.split(':').pop())).join(',');
   if(!req.biDataSelect)return res.status(403).json({error:'Restricted report fields.'});
  }
  req.biDataTable=table;req.biDataUser=access.user;next();
 }catch(error){return res.status(error?.status===401?401:503).json({error:error?.status===401?'Invalid or expired BI sign-in.':'Unable to verify report access.'});}
};}
function remoteAccess(fetchImpl=fetch){
 const pending=new Map();
 return token=>{
  if(pending.has(token))return pending.get(token);
  if(pending.size>=100)return Promise.reject(new Error('Authorization capacity reached.'));
  const request=(async()=>{
   const response=await fetchImpl('https://cap-auth-server.onrender.com/api/auth/roles',{headers:{Authorization:'Bearer '+token,Accept:'application/json'},signal:AbortSignal.timeout(8000),cache:'no-store'});
   if(!response.ok)throw Object.assign(new Error('Access lookup failed.'),{status:response.status});
   const body=await response.json();return {user:body.user,roles:body.roles};
  })().finally(()=>pending.delete(token));
  pending.set(token,request);return request;
 };
}
module.exports={TABLE_ROLES,hasAccess,validSelect,gate,remoteAccess};
