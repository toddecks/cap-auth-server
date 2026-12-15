const test=require('node:test'),assert=require('node:assert/strict');
const register=require('./password-reset');
const template=require('fs').readFileSync(__dirname+'/email-templates/password_reset.html','utf8');
async function run(portal,admin=false,allowed=true,user={id:'1',email:'user@example.org'}){
 const routes={}; let mail,request;
 const guard=()=>{};
 register({post:(path,...handlers)=>{routes[path]=handlers}},{
  supabase:{auth:{admin:{getUserById:async()=>({data:{user}}),generateLink:async params=>{
   request=params;return {data:{user,properties:{hashed_token:'sample'}}}
  }}}},requireAdminAccess:guard,findUser:async()=>user,consumeAttempt:()=>allowed,
  render:(_,v)=>template.replace('{{reset_link}}',v.reset_link),from:'CSP Notifications',apiKey:'fixture',
  send:async(url,opts)=>{mail={url,...JSON.parse(opts.body)};return {ok:true}}
 });
 const handlers=routes[admin?'/api/users/:id/send-reset-email':'/api/auth/password-reset'];
 if(admin)assert.equal(handlers[0],guard);
 const res={set(){},status(code){this.code=code;return this},json(data){this.body=data}};
 await handlers.at(-1)({body:{email:'user@example.org',portal,redirectTo:'https://example.org'},params:{id:'1'}},res);
 return {mail,request,res};
}
test('fixed HR and BI destinations, Resend and recovery only',async()=>{
 for(const [portal,admin] of [['hr',false],['bi',false],['other',true]]){
  const {mail,request,res}=await run(portal,admin);
  assert.equal(request.type,'recovery');
  assert.equal(mail.url,'https://api.resend.com/emails');
  const link=new URL(mail.html.match(/href="([^"]+)"/)[1]);
  assert.equal(link.hostname,(portal==='hr'?'hr':'bi')+'.coilsteelprocessing.com');
  assert.equal(link.pathname,'/reset-password.html');
  assert.equal(link.hash,'#type=recovery&token_hash=sample');
  assert.equal(res.body.success,true);
 }
});
test('no email for unknown or throttled requests',async()=>{
 const unknown=await run('hr',false,true,null);
 assert.equal(unknown.mail,undefined);assert.deepEqual(unknown.res.body,{success:true});
 const blocked=await run('hr',false,false);
 assert.equal(blocked.mail,undefined);assert.equal(blocked.res.code,429);
});
