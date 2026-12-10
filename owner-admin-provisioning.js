'use strict';
// One-time grant explicitly requested by Todd on December 10, 2026.
// The server-only receipt prevents future deploys from undoing later role changes.
const EMAIL='todd@coilsteelprocessing.com';
const RECEIPT='csp_master_admin_20261210';
async function provision({auth,listUsers,definitions,ensureRoles}){
 const matches=(await listUsers()).filter(u=>String(u.email||'').toLowerCase()===EMAIL);
 if(matches.length!==1||!matches[0].email_confirmed_at)throw Error('OWNER_ACCOUNT_REVIEW_REQUIRED');
 const user=matches[0];
 if(user.app_metadata?.[RECEIPT])return {state:'previously-applied'};
 await ensureRoles();
 const current=await auth.from('user_roles').select('role_id').eq('user_id',user.id);
 if(current.error)throw Error('OWNER_ROLE_READ_FAILED');
 if((current.data||[]).some(r=>Number(r.role_id)===26))throw Error('OWNER_MONITOR_ACCOUNT_REVIEW_REQUIRED');
 const ids=[...new Set(definitions.filter(r=>!['operating_monitor','maintenance_sad_only'].includes(r.name)).map(r=>r.id))];
 if(!ids.includes(1)||!ids.includes(115))throw Error('OWNER_ROLE_CATALOG_INCOMPLETE');
 const assigned=await auth.from('user_roles').upsert(ids.map(role_id=>({user_id:user.id,role_id})),{onConflict:'user_id,role_id'});
 if(assigned.error)throw Error('OWNER_ROLE_ASSIGNMENT_FAILED');
 const organizer=await auth.from('pickem_admins').upsert({user_id:user.id},{onConflict:'user_id'});
 if(organizer.error)throw Error('OWNER_ORGANIZER_ASSIGNMENT_FAILED');
 const [roles,organizerCheck]=await Promise.all([
  auth.from('user_roles').select('role_id').eq('user_id',user.id),
  auth.from('pickem_admins').select('user_id').eq('user_id',user.id).maybeSingle()
 ]);
 if(roles.error||organizerCheck.error||!organizerCheck.data||ids.some(id=>!(roles.data||[]).some(r=>Number(r.role_id)===id)))throw Error('OWNER_GRANT_VERIFICATION_FAILED');
 const receipt=await auth.auth.admin.updateUserById(user.id,{app_metadata:{...user.app_metadata,[RECEIPT]:{roleCount:ids.length,grantedAt:new Date().toISOString()}}});
 if(receipt.error)throw Error('OWNER_RECEIPT_FAILED');
 return {state:'verified',roleCount:ids.length,allAppsAdmin:true};
}
module.exports={provision,EMAIL,RECEIPT};
