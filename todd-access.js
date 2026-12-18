'use strict';
const {EMAIL,RECEIPT}=require('./owner-admin-provisioning');
const accounts=[EMAIL,'josh@coilsteelprocessing.com'];
const email=user=>String(user?.email||'').trim().toLowerCase();
const eligible=user=>!!user?.email_confirmed_at && accounts.includes(email(user));
const allowed=(user,roles)=>eligible(user)&&roles.includes('todd_requests')&&!roles.includes('operating_monitor');
const master=req=>eligible(req.authUser)&&email(req.authUser)===EMAIL&&
  !!req.authUser.app_metadata?.[RECEIPT]&&req.authRoles.includes('admin');
const receipt='csp_todd_requests_20261218';
// Only seed existing confirmed accounts once. Later revocations must survive deploys.
async function provision(auth,listUsers,ensureRoles){
  await ensureRoles();
  const users=await listUsers();
  for(const address of accounts){
    const matches=users.filter(u=>email(u)===address&&eligible(u));
    if(matches.length!==1)throw Error('Account unavailable');
    const user=matches[0];
    if(user.app_metadata?.[receipt])continue;
    const {error}=await auth.from('user_roles').upsert({user_id:user.id,role_id:22},{onConflict:'user_id,role_id',ignoreDuplicates:true});
    if(error)throw error;
    const saved=await auth.auth.admin.updateUserById(user.id,{app_metadata:{...user.app_metadata,[receipt]:true}});
    if(saved.error)throw saved.error;
  }
  const result=await auth.from('user_roles').select('user_id').eq('role_id',22);
  if(result.error)throw result.error;
  return {state:'ready',enabled:result.data.filter(row=>users.some(u=>u.id===row.user_id&&eligible(u))).length};
}
module.exports={allowed,eligible,master,provision,accounts};
