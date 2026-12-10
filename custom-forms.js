'use strict';
const {randomUUID}=require('crypto');
const {isDeepStrictEqual}=require('node:util');
const{eligibleUser,userName,createWorker}=require('./custom-form-notifications');
const uuid=/^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
function linkName(value){if(typeof value!=='string'||value.length<3||value.length>80||!/^([a-z0-9]+-)*[a-z0-9]+$/.test(value))throw Error('Use 3–80 lowercase letters, numbers, and hyphens for the link name.');return value;}
const kinds=new Set(['heading','text','image','short','long','email','number','date','select','radio','checkbox']);
const fieldKinds=new Set(['short','long','email','number','date','select','radio','checkbox']);
function schema(value){
 if(!value||typeof value!=='object'||typeof value.title!=='string'||!value.title.trim()||value.title.length>160||typeof value.description!=='string'||value.description.length>3000||!Array.isArray(value.blocks)||value.blocks.length>100)throw Error('Add a title and up to 100 content blocks.');
 if(value.notificationUserId!=null&&!uuid.test(value.notificationUserId))throw Error('Choose a valid notification user.');
 const ids=new Set();const blocks=value.blocks.map(b=>{
  if(!b||!uuid.test(b.id)||ids.has(b.id)||!kinds.has(b.type))throw Error('Invalid form block.');ids.add(b.id);
  const out={id:b.id,type:b.type};
  if(b.type==='image'){
   if(typeof b.path!=='string'||!/^images\/[0-9a-f-]{36}\.(png|jpg|webp)$/.test(b.path)||typeof b.alt!=='string'||!b.alt.trim()||b.alt.length>500)throw Error('Upload an image and describe it for accessibility.');
   out.path=b.path;out.alt=b.alt;
  }else if(b.type==='heading'||b.type==='text'){
   if(typeof b.text!=='string'||!b.text.trim()||b.text.length>5000)throw Error('Add text to each text block.');out.text=b.text;
  }else{
   if(typeof b.label!=='string'||!b.label.trim()||b.label.length>500||typeof b.help!=='string'||b.help.length>2000)throw Error('Add a label to each field.');
   out.label=b.label;out.help=b.help;out.required=b.required===true;
   if(['select','radio'].includes(b.type)){
    if(!Array.isArray(b.options)||b.options.length<1||b.options.length>50||b.options.some(v=>typeof v!=='string'||!v.trim()||v.length>200)||new Set(b.options.map(v=>v.trim())).size!==b.options.length)throw Error('Add 1–50 unique choices.');out.options=b.options.map(v=>v.trim());
   }
  }return out;
 });return {title:value.title.trim(),description:value.description,blocks,notificationUserId:value.notificationUserId||null};
}
function answersFor(form,raw){
 if(!raw||typeof raw!=='object'||Array.isArray(raw))throw Error('Invalid answers.');
 const fields=form.blocks.filter(b=>fieldKinds.has(b.type)),allowed=new Set(fields.map(b=>b.id));if(Object.keys(raw).some(k=>!allowed.has(k)))throw Error('This form changed. Reload it before submitting.');
 const answers={};
 for(const b of fields){let v=raw[b.id];if(b.type==='checkbox'){if(v!==undefined&&typeof v!=='boolean')throw Error('Invalid checkbox answer.');v=v===true;if(b.required&&!v)throw Error(b.label+' is required.');answers[b.id]=v;continue;}
  if(v===undefined||v===null)v='';if(typeof v!=='string'||v.length>(b.type==='long'?10000:1000))throw Error('Invalid answer for '+b.label);v=v.trim();if(!v){if(b.required)throw Error(b.label+' is required.');answers[b.id]='';continue;}
  if(['select','radio'].includes(b.type)&&!b.options.includes(v))throw Error('Choose a valid answer for '+b.label);
  if(b.type==='email'&&!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(v))throw Error('Enter a valid email for '+b.label);
  if(b.type==='number'&&!Number.isFinite(Number(v)))throw Error('Enter a number for '+b.label);
  if(b.type==='date'&&(!/^\d{4}-\d{2}-\d{2}$/.test(v)||Number.isNaN(Date.parse(v))||new Date(v).toISOString().slice(0,10)!==v))throw Error('Enter a valid date for '+b.label);
  answers[b.id]=v;
 }return answers;
}
function imageBytes(body){
 if(!body||typeof body.data!=='string'||body.data.length>7000000||!/^[A-Za-z0-9+/]*={0,2}$/.test(body.data))throw Error('Upload a JPEG, PNG, or WebP image under 5 MB.');
 const bytes=Buffer.from(body.data,'base64');if(!bytes.length||bytes.length>5242880)throw Error('Images must be under 5 MB.');
 let type,ext;if(bytes.subarray(0,8).equals(Buffer.from([137,80,78,71,13,10,26,10]))){type='image/png';ext='png';}else if(bytes[0]===255&&bytes[1]===216&&bytes[2]===255){type='image/jpeg';ext='jpg';}else if(bytes.subarray(0,4).toString()==='RIFF'&&bytes.subarray(8,12).toString()==='WEBP'){type='image/webp';ext='webp';}else throw Error('Only JPEG, PNG, and WebP images are supported.');
 return {bytes,type,ext};
}
async function catalogFor(chart){
 const {data,error}=await chart.from('csp_custom_forms').select('id,draft,published,published_link_name').order('updated_at',{ascending:false});if(error)throw error;
 return Promise.all((data||[]).map(async f=>{const{count,error:countError}=await chart.from('csp_custom_form_responses').select('id',{count:'exact',head:true}).eq('form_id',f.id);return{id:'custom-'+f.id,name:f.draft.title,url:f.published&&f.published_link_name?'https://pro.coilsteelprocessing.com/f/'+f.published_link_name:'https://pro.coilsteelprocessing.com/'+(f.published?'custom-form.html':'form-builder.html')+'?id='+f.id,count:countError?null:count,...(countError?{error:'Results temporarily unavailable'}:{})};}));
}
function register(app,{auth,chart,roleRows,roleNames,listUsers=null,sendEmail=null,scheduleNotifications=true}){
 const resolveUser=async id=>{const{data,error}=await auth.auth.admin.getUserById(id);if(error?.status===404)return null;if(error)throw error;return data?.user||null;};
 const notifications=sendEmail?createWorker({chart,resolveUser,sendEmail,schedule:scheduleNotifications}):null;
 async function verify(req,res,next){res.set('Cache-Control','no-store');try{const token=String(req.headers.authorization||'').replace(/^Bearer\s+/i,'');if(!token)return res.status(401).json({error:'Please sign in.'});const{data,error}=await auth.auth.getUser(token);if(error||!data?.user)return res.status(401).json({error:'Please sign in again.'});req.formUser=data.user;const roles=roleNames(await roleRows(data.user.id));if(!require('./app-permissions').access('forms',roles).view)return res.status(403).json({error:'Forms access is required.'});req.formAdmin=roles.some(r=>['admin','forms_admin'].includes(r));next();}catch{return res.status(503).json({error:'Unable to verify your account.'});}}
 const admin=(req,res,next)=>req.formAdmin?next():res.status(403).json({error:'Only administrators can manage forms.'});
 async function images(form,includeRecipient=false){const copy=JSON.parse(JSON.stringify(form));for(const b of copy.blocks){if(b.type==='image'){const{data,error}=await chart.storage.from('csp-form-images').createSignedUrl(b.path,3600);if(error)throw error;b.url=data.signedUrl;}}if(!includeRecipient)delete copy.notificationUserId;return copy;}
 app.get('/api/custom-form-notification-users',verify,admin,async(req,res)=>{try{if(!listUsers)throw Error('User directory unavailable');const users=(await listUsers()).filter(u=>eligibleUser(u)).map(u=>({id:u.id,name:userName(u),email:u.email.toLowerCase()})).sort((a,b)=>a.name.localeCompare(b.name));res.json({users});}catch{return res.status(503).json({error:'Unable to load notification recipients.'});}});
 app.get('/api/custom-forms',verify,async(req,res)=>{try{const{data,error}=await chart.from('csp_custom_forms').select('id,draft,published,revision,published_revision,created_at,updated_at,draft_link_name,published_link_name').order('created_at',{ascending:false});if(error)throw error;res.json({canEdit:req.formAdmin,forms:(data||[]).filter(f=>req.formAdmin||f.published).map(f=>({id:f.id,title:(req.formAdmin?f.draft:f.published).title,description:(req.formAdmin?f.draft:f.published).description,published:!!f.published,hasDraft:!!f.published&&f.revision!==f.published_revision,revision:f.revision,linkName:req.formAdmin?f.draft_link_name:f.published_link_name,publishedLinkName:f.published_link_name,createdAt:f.created_at}))});}catch{return res.status(503).json({error:'Unable to load forms.'});}});
 app.get('/api/custom-forms/:id',verify,async(req,res)=>{if(!uuid.test(req.params.id))return res.status(404).json({error:'Form not found.'});try{const{data,error}=await chart.from('csp_custom_forms').select('*').eq('id',req.params.id).maybeSingle();if(error)throw error;const draft=req.query.draft==='1'&&req.formAdmin;const form=data&&(draft?data.draft:data.published);if(!form)return res.status(404).json({error:'This form is not published.'});res.json({id:data.id,form:await images(form,req.formAdmin),revision:draft?data.revision:data.published_revision,published:!!data.published,publishedRevision:data.published_revision,linkName:draft?data.draft_link_name:data.published_link_name,publishedLinkName:data.published_link_name,canEdit:req.formAdmin});}catch{return res.status(503).json({error:'Unable to load this form.'});}});
 app.get('/api/custom-form-links/:name',verify,async(req,res)=>{
  try{let name;try{name=linkName(req.params.name);}catch{return res.status(404).json({error:'Form not found.'});}
   const{data:link,error:linkError}=await chart.from('csp_custom_form_links').select('form_id').eq('link_name',name).eq('live',true).maybeSingle();if(linkError)throw linkError;if(!link)return res.status(404).json({error:'This form is not published.'});
   const{data,error}=await chart.from('csp_custom_forms').select('*').eq('id',link.form_id).maybeSingle();if(error)throw error;if(!data?.published)return res.status(404).json({error:'This form is not published.'});res.json({id:data.id,form:await images(data.published),revision:data.published_revision,published:true,publishedLinkName:data.published_link_name,canEdit:req.formAdmin});
  }catch{return res.status(503).json({error:'Unable to load this form.'});}
 });
 app.put('/api/custom-forms/:id',verify,admin,async(req,res)=>{
  if(!uuid.test(req.params.id))return res.status(400).json({error:'Invalid form ID.'});let form;try{form=schema(req.body?.form);}catch(e){return res.status(400).json({error:e.message});}
  const {revision,action}=req.body;if(!Number.isSafeInteger(revision)||revision<0||!['save','publish','unpublish'].includes(action))return res.status(400).json({error:'Invalid save request.'});
  if(action==='publish'&&!form.blocks.some(b=>fieldKinds.has(b.type)))return res.status(400).json({error:'Add at least one field before publishing.'});
  try{
   if(form.notificationUserId){const user=await resolveUser(form.notificationUserId);if(!eligibleUser(user))return res.status(400).json({error:'That notification user is unavailable. Choose another user or no notification.'});}
   // Reject dangling image references before publishing or saving.
   for(const b of form.blocks.filter(b=>b.type==='image')){const{error}=await chart.storage.from('csp-form-images').createSignedUrl(b.path,60);if(error)return res.status(400).json({error:'An image is missing. Upload it again.'});}
   if(req.body.linkName!==undefined){
    let name;try{name=linkName(req.body.linkName);}catch(e){return res.status(400).json({error:e.message});}
    const{data,error}=await chart.rpc('save_csp_custom_form_with_link',{p_id:req.params.id,p_form:form,p_revision:revision,p_action:action,p_actor:req.formUser.id,p_link_name:name});
    if(error?.code==='23505')return res.status(409).json({error:'That link name is already in use. Choose a different name.'});
    if(error?.code==='40001')return res.status(409).json({error:'Another admin saved this form. Reload before saving again.'});
    if(error)throw error;const saved=data?.[0];if(!saved)throw Error('Save did not return a form.');return res.json({ok:true,...saved});
   }
   const row={draft:form,revision:revision+1,updated_by:req.formUser.id,updated_at:new Date().toISOString()};
   if(action==='publish'){row.published=form;row.published_revision=revision+1;}if(action==='unpublish'){row.published=null;row.published_revision=null;}
   const q=revision===0?chart.from('csp_custom_forms').insert({id:req.params.id,created_by:req.formUser.id,...row}):chart.from('csp_custom_forms').update(row).eq('id',req.params.id).eq('revision',revision);
   const{data,error}=await q.select('id,revision,published_revision').maybeSingle();if(error?.code==='23505'||!error&&!data)return res.status(409).json({error:'Another admin saved this form. Reload before saving again.'});if(error)throw error;res.json({ok:true,...data});
  }catch{return res.status(503).json({error:'Unable to save. Your changes are still in the builder.'});}
 });
 app.post('/api/custom-form-images',verify,admin,async(req,res)=>{let image;try{image=imageBytes(req.body);}catch(e){return res.status(400).json({error:e.message});}try{const path='images/'+randomUUID()+'.'+image.ext;const{error}=await chart.storage.from('csp-form-images').upload(path,image.bytes,{contentType:image.type,upsert:false});if(error)throw error;const{data,error:signedError}=await chart.storage.from('csp-form-images').createSignedUrl(path,3600);if(signedError)throw signedError;res.json({path,url:data.signedUrl});}catch{return res.status(503).json({error:'Image upload failed. Try again.'});}});
 app.post('/api/custom-forms/:id/responses',verify,async(req,res)=>{
  if(!uuid.test(req.params.id)||!uuid.test(req.body?.submissionToken||''))return res.status(400).json({error:'Invalid submission.'});
  try{const{data:form,error}=await chart.from('csp_custom_forms').select('published,published_revision').eq('id',req.params.id).maybeSingle();if(error)throw error;if(!form?.published)return res.status(404).json({error:'This form is not available.'});if(req.body.revision!==form.published_revision)return res.status(409).json({error:'This form changed. Reload before submitting.'});let answers;try{answers=answersFor(form.published,req.body.answers);}catch(e){return res.status(400).json({error:e.message});}
   const row={id:randomUUID(),form_id:req.params.id,submission_token:req.body.submissionToken,submitted_by:req.formUser.id,submitted_by_email:req.formUser.email,schema_revision:form.published_revision,schema_snapshot:form.published,answers,notification_user_id:form.published.notificationUserId||null,notification_state:form.published.notificationUserId?'pending':'none'};
   const{error:insertError}=await chart.from('csp_custom_form_responses').insert(row);if(insertError?.code==='23505'){const{data:prior,error:priorError}=await chart.from('csp_custom_form_responses').select('id,submitted_by,answers').eq('form_id',req.params.id).eq('submission_token',req.body.submissionToken).maybeSingle();if(priorError)throw priorError;if(prior?.submitted_by===req.formUser.id&&isDeepStrictEqual(prior.answers,answers))return res.json({ok:true,id:prior.id});return res.status(409).json({error:'Start a new response before submitting different answers.'});}if(insertError)throw insertError;res.status(201).json({ok:true,id:row.id});if(row.notification_user_id)void notifications?.run();
  }catch{return res.status(503).json({error:'Unable to submit. Keep this page open and try again.'});}
 });
 app.get('/api/forms-hub/:id.csv',(req,res,next)=>String(req.params.id).startsWith('custom-')?next():next('route'),verify,admin,async(req,res)=>{
  const id=String(req.params.id).slice(7);if(!uuid.test(id))return res.status(404).json({error:'Form not found.'});
  try{const rows=[],cutoff=new Date().toISOString();for(let offset=0;;offset+=500){const{data,error}=await chart.from('csp_custom_form_responses').select('*').eq('form_id',id).lte('submitted_at',cutoff).order('submitted_at',{ascending:true}).order('id',{ascending:true}).range(offset,offset+499);if(error)throw error;rows.push(...data);if(data.length<500)break;}
   const flat=rows.map(r=>{const row={submitted_at:r.submitted_at,submitted_by:r.submitted_by_email,form_version:r.schema_revision};for(const b of r.schema_snapshot.blocks)if(b.id in r.answers)row[b.label+' ['+b.id+']']=r.answers[b.id];return row;});res.set({'Content-Type':'text/csv; charset=utf-8','Content-Disposition':'attachment; filename="custom-form-'+id+'.csv"','X-Content-Type-Options':'nosniff'});res.send(require('./forms-hub').csv(flat,['submitted_at','submitted_by','form_version']));
  }catch{return res.status(503).json({error:'Unable to download responses.'});}
 });
 app.get('/api/custom-forms/:id/responses',verify,admin,async(req,res)=>{if(!uuid.test(req.params.id))return res.status(404).json({error:'Form not found.'});try{const offset=Math.max(0,Math.min(1000000,parseInt(req.query.offset,10)||0));const{data,error,count}=await chart.from('csp_custom_form_responses').select('*',{count:'exact'}).eq('form_id',req.params.id).order('submitted_at',{ascending:false}).range(offset,offset+99);if(error)throw error;res.json({responses:data,count,offset});}catch{return res.status(503).json({error:'Unable to load responses.'});}});
}
module.exports={register,schema,answersFor,imageBytes,catalogFor,linkName};
