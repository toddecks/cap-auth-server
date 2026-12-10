'use strict';
const EMAILS=['justin@coilsteelprocessing.com','sal@coilsteelprocessing.com'];
const RECEIPT='csp_maintenance_sad_admin_20261210';
async function provision({auth,listUsers,ensureRoles}){
 const users=await listUsers();const people=EMAILS.map(email=>{const matches=users.filter(u=>String(u.email||'').toLowerCase()===email);if(matches.length!==1||!matches[0].email_confirmed_at)throw Error('MAINTENANCE_ACCOUNT_REVIEW_REQUIRED');return matches[0];});
 await ensureRoles();let verified=0;
 for(const user of people){
  if(user.app_metadata?.[RECEIPT]){verified++;continue;}
  const before=await auth.from('user_roles').select('role_id').eq('user_id',user.id);
  if(before.error)throw Error('MAINTENANCE_ROLE_READ_FAILED');
  if((before.data||[]).some(r=>Number(r.role_id)===26))throw Error('MAINTENANCE_MONITOR_ACCOUNT_REVIEW_REQUIRED');
  const grant=[116,117,119,121];
  const assigned=await auth.from('user_roles').upsert(grant.map(role_id=>({user_id:user.id,role_id})),{onConflict:'user_id,role_id'});
  if(assigned.error)throw Error('MAINTENANCE_ROLE_ASSIGNMENT_FAILED');
  const removed=await auth.from('user_roles').delete().eq('user_id',user.id).eq('role_id',118);
  if(removed.error)throw Error('MAINTENANCE_EDIT_RESTRICTION_FAILED');
  const after=await auth.from('user_roles').select('role_id').eq('user_id',user.id);
  const ids=(after.data||[]).map(r=>Number(r.role_id));
  if(after.error||grant.some(id=>!ids.includes(id))||ids.includes(118)||(before.data||[]).some(r=>Number(r.role_id)!==118&&!ids.includes(Number(r.role_id))))throw Error('MAINTENANCE_GRANT_VERIFICATION_FAILED');
  const receipt=await auth.auth.admin.updateUserById(user.id,{app_metadata:{...user.app_metadata,[RECEIPT]:{grantedAt:new Date().toISOString(),scope:'sad-v2-only'}}});
  if(receipt.error)throw Error('MAINTENANCE_RECEIPT_FAILED');
  verified++;
 }
 return {state:'verified',accounts:verified,editing:'sad-v2-only'};
}
module.exports={provision,EMAILS,RECEIPT};
