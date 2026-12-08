'use strict';
function eligibleUser(user,now=Date.now()){
 return !!(user?.id&&user.email&&/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(user.email)&&(user.email_confirmed_at||user.confirmed_at)&&!user.deleted_at&&(!user.banned_until||Date.parse(user.banned_until)<=now));
}
function userName(user){const m=user.user_metadata||{};return String([m.first_name,m.last_name].filter(Boolean).join(' ')||m.full_name||m.display_name||m.name||user.email);}
function escape(value){return String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
function render(row){
 const schema=row.schema_snapshot;const fields=schema.blocks.filter(b=>Object.hasOwn(row.answers,b.id));
 const details=fields.map(b=>{const value=row.answers[b.id];return `<tr><td style="padding:12px 0;border-top:1px solid #e1e6ee"><strong>${escape(b.label)}</strong><div style="white-space:pre-wrap;margin-top:5px">${escape(typeof value==='boolean'?(value?'Yes':'No'):value||'Not provided')}</div></td></tr>`;}).join('');
 return `<!doctype html><html><body style="margin:0;background:#f5f7fa;font-family:Arial,sans-serif;color:#233658"><div style="max-width:640px;margin:30px auto;background:white;border:1px solid #e1e6ee;border-radius:14px;overflow:hidden"><div style="background:#233658;color:white;padding:24px;font-size:20px;font-weight:bold">CSP · New form response</div><div style="padding:28px"><h1 style="font-size:24px;margin:0 0 12px">${escape(schema.title)}</h1><p>Submitted by ${escape(row.submitted_by_email)}</p><p style="font-size:13px;color:#69758a">${escape(new Date(row.submitted_at).toISOString())}</p><table role="presentation" style="width:100%;border-collapse:collapse">${details}</table><p style="margin-top:25px;font-size:13px;color:#69758a">You received this email because you were selected as this form’s notification recipient.</p></div></div></body></html>`;
}
function createWorker({chart,resolveUser,sendEmail,schedule=true,logger=console,now=()=>Date.now()}){
 let busy=false;
 async function update(row,patch){const{error}=await chart.from('csp_custom_form_responses').update(patch).eq('id',row.id).eq('notification_attempts',row.notification_attempts);if(error)throw error;}
 async function deliver(row){
  try{
   if(row.notification_attempts>1&&now()-Date.parse(row.notification_started_at)>23*3600000)throw Object.assign(Error('Delivery status requires administrator review.'),{stop:true});
   let email=row.notification_email;
   if(!email){const user=await resolveUser(row.notification_user_id);if(!eligibleUser(user,now()))throw Object.assign(Error('Selected notification user is no longer available.'),{stop:true});email=user.email.toLowerCase();await update(row,{notification_email:email});}
   const providerId=await sendEmail({to:[email],subject:'New response: '+row.schema_snapshot.title,html:render(row),idempotencyKey:'csp-form-response-'+row.id});
   await update(row,{notification_state:'sent',notification_sent_at:new Date(now()).toISOString(),notification_provider_id:providerId,notification_locked_until:null,notification_last_error:null});
  }catch(error){
   const terminal=error.stop||row.notification_attempts>=6;
   const delays=[60,300,900,3600,14400,21600];
   await update(row,{notification_state:terminal?'failed':'pending',notification_locked_until:null,notification_next_attempt_at:new Date(now()+delays[Math.min(row.notification_attempts-1,5)]*1000).toISOString(),notification_last_error:String(error.message||error).slice(0,500)});
   logger.error('Custom form notification:',row.id,error.message);
  }
 }
 async function run(){if(busy)return;busy=true;try{const{data,error}=await chart.rpc('claim_csp_custom_form_notifications');if(error)throw error;for(const row of data||[])await deliver(row);}catch(error){logger.error('Custom form notification worker:',error.message);}finally{busy=false;}}
 if(schedule){const timer=setInterval(()=>void run(),60000);timer.unref?.();}
 return {run,deliver};
}
module.exports={eligibleUser,userName,render,createWorker};
