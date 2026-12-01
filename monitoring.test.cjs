'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs');
const {PGlite}=require('@electric-sql/pglite');
const express=require('express'),jwt=require('jsonwebtoken'),crypto=require('node:crypto');
const {register,provisionRoleIds,validPeriod,createPool}=require('./monitoring');
let db,server,base;const secret=crypto.randomBytes(32);let enabled=true,roles=new Map([['monitor',['operating_monitor']],['admin',['admin']],['production',['production']],['employee',['employee']]]);
const token=id=>jwt.sign({sub:id},secret,{expiresIn:'5m'});
const pool={query:(sql,args)=>db.query(sql,args)};
const auth={auth:{getUser:async(raw)=>{try{return {data:{user:{id:jwt.verify(raw,secret).sub}}};}catch{return {error:true};}}}};
const get=(path,who='monitor',method='GET')=>fetch(base+path,{method,headers:who?{Authorization:'Bearer '+token(who)}:{}});
test.before(async()=>{
 db=new PGlite();await db.exec(fs.readFileSync('staging/monitor/fixture.sql','utf8'));
 await db.exec(fs.readFileSync('sql/monitor/operating-monitor.sql','utf8'));
 await db.exec('set role csp_monitor_reader');
 const app=express();register(app,{auth,readRoles:async id=>roles.get(id)||[],pool,enabled:true});
 // A representative existing restricted endpoint uses the same live role store.
 app.get('/api/normal-production',async(req,res)=>{const {data}=await auth.auth.getUser(String(req.headers.authorization||'').slice(7));const r=roles.get(data?.user?.id)||[];res.status(r.some(v=>['admin','production'].includes(v))?200:403).json({ok:true});});
 server=app.listen(0,'127.0.0.1');await new Promise(resolve=>server.once('listening',resolve));base='http://127.0.0.1:'+server.address().port;
});
test.after(async()=>{await new Promise(resolve=>server.close(resolve));await db.close();});
test('approved aggregate report loads through HTTP and real PostgreSQL permissions',async()=>{
 const res=await get('/api/monitor/operating?start=2026-11-30&end=2026-11-30');assert.equal(res.status,200);const data=await res.json();
 assert.equal(data.production.length,1);assert.equal(data.production[0].tons,30);assert.equal(data.production[0].coil_count,2);
 assert.equal(data.downtime[0].planned_minutes,7);assert.equal(data.downtime[0].unplanned_minutes,12);
 assert.equal(data.period.timeZone,'America/New_York');assert.equal(data.refresh.production.status,'unknown');assert.equal(data.refresh.production.lastSuccessfulRefresh,null);
 assert.ok(!JSON.stringify(data).includes('PRIVATE'));assert.ok(!JSON.stringify(data).includes('98765'));assert.ok(res.headers.get('cache-control').includes('no-store'));
});
test('write, export, SQL and out-of-scope direct HTTP requests are denied',async()=>{
 for(const method of ['POST','PUT','PATCH','DELETE'])assert.equal((await get('/api/monitor/operating?start=2026-11-30&end=2026-11-30','monitor',method)).status,403);
 for(const path of ['/api/monitor/customers','/api/monitor/export','/api/monitor/sql','/api/monitor/users'])assert.equal((await get(path)).status,403);
 assert.equal((await get('/api/normal-production')).status,403);
 assert.equal((await get('/api/monitor/operating?start=2026-11-30&end=2026-11-30&select=*')).status,400);
});
test('data-layer reader cannot access raw records or mutate source tables',async()=>{
 for(const sql of ['select * from public.psdata_production_tags','select * from public.psdata_production_tags_api','select * from public.pro_shift_report_submissions',"update public.psdata_production_tags set tag_tons=0",'delete from public.pro_shift_report_submissions','create table public.unauthorized(x int)'])await assert.rejects(()=>db.query(sql),/permission denied/);
});
test('anon and authenticated cannot call private aggregate function',async()=>{
 for(const role of ['anon','authenticated']){await db.exec('reset role; set role '+role);await assert.rejects(()=>db.query("select csp_monitor.operating_report('2026-11-30','2026-11-30')"),/permission denied/);}
 await db.exec('reset role; set role csp_monitor_reader');
});
test('invalid dates, oversized range and missing authentication fail closed',async()=>{
 for(const suffix of ['start=2026-02-31&end=2026-03-01','start=9999-99-99&end=9999-99-99','start=2026-01-01&end=2026-12-01'])assert.equal((await get('/api/monitor/operating?'+suffix)).status,400);
 assert.equal((await get('/api/monitor/operating',null)).status,401);
 assert.equal((await get('/api/monitor/operating','employee')).status,403);
});
test('revocation applies to already-issued tokens on next request',async()=>{
 const old=token('monitor');roles.set('monitor',[]);const res=await fetch(base+'/api/monitor/operating?start=2026-11-30&end=2026-11-30',{headers:{Authorization:'Bearer '+old}});assert.equal(res.status,403);roles.set('monitor',['operating_monitor']);
});
test('normal admin and production access continues; monitor does not grant production',async()=>{
 for(const who of ['admin','production'])assert.equal((await get('/api/normal-production',who)).status,200);
 assert.equal((await get('/api/monitor/operating?start=2026-11-30&end=2026-11-30','admin')).status,200);
 assert.equal((await get('/api/monitor/operating?start=2026-11-30&end=2026-11-30','production')).status,403);
 assert.deepEqual(provisionRoleIds([4]),[4,20]);assert.deepEqual(provisionRoleIds([26,20]),[26]);assert.throws(()=>provisionRoleIds([26,1]),/other roles/);
});
test('empty period remains unknown freshness, not a confirmed zero',async()=>{
 const res=await get('/api/monitor/operating?start=2026-11-01&end=2026-11-01');const data=await res.json();assert.deepEqual(data.production,[]);assert.equal(data.refresh.production.lastSuccessfulRefresh,null);
});
test('misconfigured privileged database credentials are rejected without logging secrets',()=>{
 assert.throws(()=>createPool('postgresql://postgres:DO-NOT-LOG@localhost/example'),/dedicated/);
});
test('private function owner is unprivileged and schema has no public execution grant',async()=>{
 const result=await db.query("select p.prosecdef,p.proconfig,r.rolname,r.rolsuper,r.rolbypassrls,r.rolcanlogin from pg_proc p join pg_namespace n on n.oid=p.pronamespace join pg_roles r on r.oid=p.proowner where n.nspname='csp_monitor' and p.proname='operating_report'");
 const row=result.rows[0];assert.equal(row.prosecdef,true);assert.equal(row.rolname,'csp_monitor_owner');assert.equal(row.rolsuper,false);assert.equal(row.rolbypassrls,false);assert.equal(row.rolcanlogin,false);assert.ok(row.proconfig.some(s=>s.startsWith('search_path=')));
 await assert.rejects(()=>db.query("select csp_monitor.operating_report('2026-01-01','2026-12-01')"),/Invalid report period/);
});
test('monitoring defaults to disabled and exposes no report without enablement',async()=>{
 const app=express();register(app,{auth,readRoles:async()=>['operating_monitor'],pool});
 const s=app.listen(0,'127.0.0.1');await new Promise(resolve=>s.once('listening',resolve));
 try{const res=await fetch('http://127.0.0.1:'+s.address().port+'/api/monitor/operating');assert.equal(res.status,404);}finally{await new Promise(resolve=>s.close(resolve));}
});
test('normal admin revocation deletes only monitoring role and handles failed revocation honestly',async()=>{
 const {revokeHandler}=require('./monitoring');let predicates=[];
 const makeDb=error=>({from(table){assert.equal(table,'user_roles');return {delete(){return {eq(key,value){predicates.push([key,value]);return {eq:async(key,value)=>{predicates.push([key,value]);return {error};}};}};}};}});
 const response=()=>({code:200,status(n){this.code=n;return this;},json(body){this.body=body;return this;}});
 const res=response();await revokeHandler(makeDb(null))({params:{id:'synthetic-monitor'}},res);assert.equal(res.code,200);assert.deepEqual(predicates,[['user_id','synthetic-monitor'],['role_id',26]]);
 const failed=response();await revokeHandler(makeDb({code:'TEST_FAILURE'}))({params:{id:'synthetic-monitor'}},failed);assert.equal(failed.code,503);
});
