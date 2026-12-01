'use strict';
const crypto=require('node:crypto');
async function provisionViewer({auth,email,batch,verifyAccess,onCredential}){
 const {data:listing,error:listError}=await auth.auth.admin.listUsers({page:1,perPage:1000});
 if(listError)throw new Error('ACCOUNT_LOOKUP_FAILED');
 const existing=listing.users.find(u=>String(u.email).toLowerCase()===email.toLowerCase());
 if(existing)return {state:existing.app_metadata?.csp_monitor_batch===batch?'already-provisioned':'existing-account-preserved'};
 const password=crypto.randomBytes(24).toString('base64url')+'!aA7';
 const {data,error}=await auth.auth.admin.createUser({email,password,email_confirm:true,app_metadata:{csp_monitor_batch:batch},user_metadata:{force_password_change:false}});
 if(error||!data?.user)throw new Error('ACCOUNT_CREATE_FAILED');
 const user=data.user;
 try{
  const profile=await auth.from('users').upsert({id:user.id,email},{onConflict:'id'});if(profile.error)throw new Error('PROFILE_CREATE_FAILED');
  const roles=await auth.from('user_roles').insert({user_id:user.id,role_id:26});if(roles.error)throw new Error('ROLE_CREATE_FAILED');
  if(verifyAccess)await verifyAccess(user);
  onCredential({email,password});
  return {state:'ready'};
 }catch(error){
  // A failed new-account setup is blocked; never send or expose its password.
  try{await auth.from('user_roles').delete().eq('user_id',user.id);await auth.from('users').delete().eq('id',user.id);const removed=await auth.auth.admin.deleteUser(user.id);if(removed.error)throw removed.error;}catch{await auth.auth.admin.updateUserById(user.id,{ban_duration:'876000h'});}
  throw error;
 }
}
module.exports={provisionViewer};
