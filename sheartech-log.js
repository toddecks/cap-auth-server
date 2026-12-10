'use strict';
const uuid=/^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const canWrite=roles=>roles.some(r=>['admin','maintenance','maintenance_admin'].includes(r));
const canEdit=roles=>roles.some(r=>['admin','maintenance_admin'].includes(r));
const today=()=>new Intl.DateTimeFormat('en-CA',{timeZone:'America/New_York',year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date());
function validate(body){
 const date=body?.workDate,technician=typeof body?.technician==='string'?body.technician.trim():'',issue=typeof body?.issue==='string'?body.issue.trim():'',work=typeof body?.workPerformed==='string'?body.workPerformed.trim():'';
 if(typeof date!=='string'||!/^\d{4}-\d{2}-\d{2}$/.test(date)||!Number.isFinite(Date.parse(date))||new Date(date).toISOString().slice(0,10)!==date||date<'2000-01-01'||date>today())throw Error('Choose a valid work date, today or earlier.');
 if(!technician||technician.length>160||!issue||issue.length>5000||work.length>5000||body.workPerformed!=null&&typeof body.workPerformed!=='string')throw Error('Enter the technician and issue; text must stay within the field limits.');
 const raw=body.hours;if((typeof raw!=='number'&&typeof raw!=='string')||String(raw).trim()===''||!/^\d{1,2}(?:\.\d{1,2})?$/.test(String(raw).trim())||!Number.isFinite(Number(raw))||Number(raw)<0||Number(raw)>24)throw Error('Enter labor hours from 0 to 24, with up to two decimal places.');
 if(!['open','in_progress','resolved'].includes(body.status))throw Error('Choose a valid status.');
 return{work_date:date,technician,issue,work_performed:work,labor_hours:Number(raw),status:body.status};
}
const same=(row,value)=>Object.keys(value).every(k=>k==='labor_hours'?Number(row[k])===value[k]:row[k]===value[k]);
function register(app,{db,requireRead}){
 const checked=async p=>{const {data,error}=await p;if(error)throw error;return data;};
 const name=req=>String(req.authUser.user_metadata?.full_name||[req.authUser.user_metadata?.first_name,req.authUser.user_metadata?.last_name].filter(Boolean).join(' ')||req.authUser.email).slice(0,160);
 const fail=res=>res.status(503).json({error:'The Sheartech log is unavailable. Please retry; your form has been kept.'});
 app.get('/api/sad-v2/sheartech',requireRead,async(req,res)=>{
  res.set('Cache-Control','private, no-store');const days=Number(req.query.days||0),offset=Number(req.query.offset||0);if(![0,1,7,30,90].includes(days)||!Number.isSafeInteger(offset)||offset<0||offset>100000)return res.status(400).json({error:'Choose a valid log period.'});
  const end=today(),start=days===0?'2000-01-01':new Date(Date.parse(end+'T12:00:00Z')-(days-1)*864e5).toISOString().slice(0,10);
  try{const result=await checked(db.rpc('sad_v2_sheartech_history',{p_start:start,p_end:end,p_offset:offset}));res.json({...result,start,end,offset,limit:50,today:end,currentUserName:name(req),canWrite:canWrite(req.authRoles),canEdit:canEdit(req.authRoles)});}catch{return fail(res);}
 });
 app.post('/api/sad-v2/sheartech',requireRead,async(req,res)=>{
  res.set('Cache-Control','private, no-store');if(!canWrite(req.authRoles))return res.status(403).json({error:'Maintenance access is required to log issues and labor hours.'});let value;try{value=validate(req.body);if(!uuid.test(req.body.id))throw Error('Refresh the entry form and try again.');}catch(e){return res.status(400).json({error:e.message});}
  try{const rows=await checked(db.from('sad_v2_sheartech_logs').upsert({id:req.body.id,...value,created_by:req.authUser.id,created_by_name:name(req)},{onConflict:'id',ignoreDuplicates:true}).select('*'));if(rows?.length)return res.status(201).json({entry:rows[0]});const existing=await checked(db.from('sad_v2_sheartech_logs').select('*').eq('id',req.body.id).maybeSingle());if(!existing||existing.created_by!==req.authUser.id||!same(existing,value))return res.status(409).json({error:'This entry was already saved with different details. Refresh the history before submitting again.'});res.json({entry:existing,reused:true});}catch{return fail(res);}
 });
 app.patch('/api/sad-v2/sheartech/:id',requireRead,async(req,res)=>{
  res.set('Cache-Control','private, no-store');if(!canEdit(req.authRoles))return res.status(403).json({error:'A Maintenance administrator is required to edit Sheartech entries.'});let value;try{value=validate(req.body);if(!uuid.test(req.params.id)||!Number.isSafeInteger(req.body.revision)||req.body.revision<0)throw Error('Refresh this entry before editing.');}catch(e){return res.status(400).json({error:e.message});}
  try{const entry=await checked(db.from('sad_v2_sheartech_logs').update({...value,revision:req.body.revision+1,updated_by:req.authUser.id,updated_by_name:name(req),updated_at:new Date().toISOString()}).eq('id',req.params.id).eq('revision',req.body.revision).select('*').maybeSingle());if(!entry)return res.status(409).json({error:'This entry changed. Reload its latest version before editing.'});res.json({entry});}catch{return fail(res);}
 });
}
module.exports={register,validate,canWrite,canEdit,today};
