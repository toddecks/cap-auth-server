const test=require('node:test'),assert=require('node:assert/strict');
const access=require('./todd-access'),{allowed}=require('./forms-hub');
const user=email=>({email,email_confirmed_at:'confirmed',app_metadata:{csp_master_admin_20261210:true}});
test('restricted requests and exports use explicit access',()=>{
 for(const email of [...access.accounts,'other@example.com']){
  const u=user(email),roles=['admin','bi_admin','forms_admin'];
  assert.equal(access.allowed(u,roles),false);
  roles.push('todd_requests');
  assert.equal(allowed({id:'todd-requests',recipients:[]},u,roles),access.accounts.includes(email));
  assert.equal(access.master({authUser:u,authRoles:roles}),email===access.accounts[0]);
  assert.equal(access.allowed(u,[...roles,'operating_monitor']),false);
 }
});
