const test=require('node:test'),assert=require('node:assert/strict');
const template=require('fs').readFileSync(__dirname+'/email-templates/hr_magic_link.html','utf8');
const handler=require('./hr-magic-link');
async function run(roles,allowed=true,ok=true){
 let mail,generated=false;
 const user={id:'test'};
 const fn=handler({
  supabase:{auth:{admin:{generateLink:async()=>{generated=true;return {data:{user,properties:{hashed_token:'sample'}}}}}}},
  findUser:async()=>roles?user:null,rolesFor:async()=>roles,consumeAttempt:()=>allowed,
  render:(_,v)=>template.replace('{{magic_link}}',v.magic_link),from:'test@example.org',apiKey:'fixture',
  send:async(_,opts)=>{mail=JSON.parse(opts.body);return {ok}}
 });
 const res={code:200,set(){},status(code){this.code=code;return this},json(body){this.body=body}};
 await fn({body:{email:' Person@example.org ',redirectTo:'https://example.org'}},res);
 return {mail,generated,res};
}
test('HR links use a fixed CSP destination and branded template',async()=>{
 for(const role of ['employee','admin','hr_admin','hr']){
  const {mail,res}=await run([role]);
  assert.deepEqual(res.body,{ok:true});
  assert.deepEqual(mail.to,['person@example.org']);
  assert.match(mail.html,/Open Employee Hub/);
  const link=new URL(mail.html.match(/href="([^"]+)"/)[1]);
  assert.equal(link.origin+link.pathname,'https://hr.coilsteelprocessing.com/login.html');
  assert.equal(link.hash,'#type=magiclink&hr_token_hash=sample');
  assert.doesNotMatch(mail.html,/Shipping|supabase.co|bi\.coilsteelprocessing/);
 }
});
test('no new accounts, no access expansion or token exposure',async()=>{
 for(const roles of [null,[],['bi_admin']]){
  const result=await run(roles);
  assert.equal(result.generated,false);
  assert.deepEqual(result.res.body,{ok:true});
 }
 assert.equal((await run(['employee'],false)).res.code,429);
 assert.equal((await run(['employee'],true,false)).res.code,503);
});
