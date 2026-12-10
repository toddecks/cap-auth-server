const {test}=require('node:test'),assert=require('node:assert/strict'),express=require('express');
const {validate,createWorker,register,MACHINES}=require('./maintenance-log');
const valid=()=>({machine_id:'prosperity-rbi',component_id:'stretcher',occurred_at:new Date().toISOString(),recording_started_at:new Date().toISOString(),mime_type:'audio/webm;codecs=opus'});
test('recording requires a known machine, component, format, and timestamps',()=>{assert.equal(validate(valid()).mime_type,'audio/webm');for(const patch of[{machine_id:'unknown'},{component_id:'unmapped'},{mime_type:'text/html'},{occurred_at:'bad'},{occurred_at:'2099-01-01'},{recording_started_at:'2000-01-01'}])assert.throws(()=>validate({...valid(),...patch}));assert.equal(MACHINES.find(m=>m.id==='enterprise-new-line').alarmMatching,false)});
function fakeDb(){const updates=[];return{updates,rpc:async()=>({data:{available:true,patterns:[],total_records:0}}),storage:{from:()=>({download:async()=>({data:new Blob([Buffer.alloc(200)],{type:'audio/webm'})})})},from:()=>({update(v){updates.push(v);return{eq:async()=>({data:[]})}}})};}
const summary={title:'Reported problem',problem:'The technician reported a problem.',repair:'Not stated',outcome:'not_stated',follow_up:[]};
const row={id:'row',machine_id:'prosperity-rbi',component_id:'stretcher',occurred_at:new Date().toISOString(),mime_type:'audio/webm',audio_path:'row/voice.webm'};
test('transcript is saved before summary; missing repair is not invented',async()=>{const db=fakeDb(),client={audio:{transcriptions:{create:async()=>({text:'There was an intermittent fault. No repair yet.'})}},responses:{create:async()=>({status:'completed',output_text:JSON.stringify(summary)})}};await createWorker({db,getOpenAIClient:()=>client}).process(row);assert.equal(db.updates[1].transcript,'There was an intermittent fault. No repair yet.');assert.equal(db.updates.at(-1).status,'complete');assert.equal(db.updates.at(-1).summary.repair,'Not stated');});
test('AI failure preserves recorded transcript and allows a retry',async()=>{const db=fakeDb(),client={audio:{transcriptions:{create:async()=>({text:'Recorded technician account'})}},responses:{create:async()=>{throw Error('private upstream detail')}}};await createWorker({db,getOpenAIClient:()=>client}).process(row);assert.equal(db.updates[1].transcript,'Recorded technician account');assert.equal(db.updates.at(-1).status,'failed');assert.doesNotMatch(db.updates.at(-1).error_message,/private upstream/)});
test('new machine records honestly report that alarm matching is unavailable',async()=>{const db=fakeDb();db.rpc=()=>{throw Error('Should not match RBI alarms')};const client={responses:{create:async()=>({status:'completed',output_text:JSON.stringify(summary)})}};await createWorker({db,getOpenAIClient:()=>client}).process({...row,machine_id:'enterprise-new-line',transcript:'Saved original transcript'});assert.equal(db.updates[0].alarm_context.available,false);assert.equal(db.updates.at(-1).status,'complete');});
test('server routes reject unauthenticated reads and out-of-role writes before storage',async()=>{const app=express();app.use(express.json());const allow=roles=>(req,res,next)=>{const role=req.headers['x-test-role'];if(!role)return res.status(401).end();if(!roles.includes(role))return res.status(403).end();req.authUser={id:'u'};req.authRoles=[role];next();};register(app,{db:null,getOpenAIClient:()=>null,requireRead:allow(['admin','maintenance','alarm_logs']),requireWrite:allow(['admin','maintenance'])});const server=app.listen(0);await new Promise(r=>server.once('listening',r));const base='http://127.0.0.1:'+server.address().port;try{assert.equal((await fetch(base+'/api/maintenance-log')).status,401);assert.equal((await fetch(base+'/api/maintenance-log/drafts',{method:'POST',headers:{'x-test-role':'alarm_logs','Content-Type':'application/json'},body:JSON.stringify(valid())})).status,403);assert.equal((await fetch(base+'/api/maintenance-log/config',{headers:{'x-test-role':'maintenance'}})).status,200);assert.equal((await(await fetch(base+'/api/maintenance-log/config',{headers:{'x-test-role':'alarm_logs'}})).json()).canWrite,false);}finally{server.close();}});

test('photo planning enforces owner, draft state, MIME and three-photo limit',async()=>{
 const app=express();app.use(express.json());let owner=true,status='awaiting_audio',saved;const db={rpc:async()=>({data:[]}),from:()=>({select(){return this},eq(){return this},maybeSingle:async()=>({data:owner?{id:'row',status}:null}),update(v){saved=v;return this},then(resolve){resolve({data:[]})}}),storage:{from:bucket=>{assert.equal(bucket,'csp-maintenance-photos');return{createSignedUploadUrl:async path=>({data:{signedUrl:'https://example.invalid/'+path}})}}}};
 const allow=(req,res,next)=>{req.authUser={id:'owner'};req.authRoles=['maintenance'];next();};register(app,{db,getOpenAIClient:()=>null,requireRead:allow,requireWrite:allow});const server=app.listen(0);await new Promise(r=>server.once('listening',r));const url='http://127.0.0.1:'+server.address().port+'/api/maintenance-log/row/photos';const post=types=>fetch(url,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({mime_types:types})});try{assert.equal((await post(['text/html'])).status,400);assert.equal((await post(Array(4).fill('image/jpeg'))).status,400);owner=false;assert.equal((await post(['image/jpeg'])).status,404);owner=true;status='complete';assert.equal((await post(['image/jpeg'])).status,409);status='awaiting_audio';const r=await post(['image/jpeg']);assert.equal(r.status,200);assert.equal((await r.json()).uploads.length,1);assert.equal(saved.photos[0].path,'row/photo-0.jpg');}finally{server.close();}
});

test('typed issues require nonblank text without audio and enforce the length limit',()=>{
 assert.equal(validate({...valid(),mime_type:null,notes:'  Stacker stopped  '}).notes,'Stacker stopped');
 assert.throws(()=>validate({...valid(),mime_type:null,notes:'  '}));
 assert.throws(()=>validate({...valid(),notes:'x'.repeat(10001)}));
 assert.throws(()=>validate({...valid(),notes:{text:'invalid'}}));
});
test('typed-only issues skip transcription and mixed logs summarize both original sources',async()=>{
 for(const transcript of [null,'Voice reports intermittent sensor fault']){
  const db=fakeDb();db.storage.from=()=>{throw Error('Typed issue must not download audio')};let source;
  const client={responses:{create:async input=>{source=input.input[1].content;return{status:'completed',output_text:JSON.stringify(summary)}}}};
  await createWorker({db,getOpenAIClient:()=>client}).process({...row,audio_path:null,transcript,notes:'Technician checked the sensor wiring.'});
  assert.match(source,/Technician checked the sensor wiring/);if(transcript)assert.match(source,/Voice reports intermittent sensor fault/);assert.equal(db.updates.at(-1).status,'complete');
 }
});
test('text drafts submit without audio, reject empty submissions, and require ownership',async()=>{
 const app=express();app.use(express.json());let draft,owner=true,status='awaiting_audio',saved;let audioCalls=0;
 const db={rpc:async()=>({data:[]}),from:table=>({select(){return this},eq(){return this},insert(v){draft=v;return Promise.resolve({data:[]})},update(v){saved=v;return this},maybeSingle:async()=>({data:owner?{id:draft.id,status,audio_path:null,notes:draft.notes,photos:[]}:null}),then(resolve){resolve({data:[]})}}),storage:{from(){audioCalls++;throw Error('Text does not use audio storage')}}};
 const allow=(req,res,next)=>{req.authUser={id:'owner',email:'tech@example.com'};req.authRoles=['maintenance'];next()};register(app,{db,getOpenAIClient:()=>null,requireRead:allow,requireWrite:allow});const server=app.listen(0);await new Promise(r=>server.once('listening',r));const base='http://127.0.0.1:'+server.address().port+'/api/maintenance-log';const post=(path,value)=>fetch(base+path,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(value)});
 try{const created=await post('/drafts',{...valid(),mime_type:null,notes:'Shear stopped'});assert.equal(created.status,201);assert.equal((await created.json()).uploadUrl,null);assert.equal(draft.audio_path,null);
 assert.equal((await post('/'+draft.id+'/submit',{notes:' '})).status,400);owner=false;assert.equal((await post('/'+draft.id+'/submit',{notes:'New details'})).status,404);owner=true;
 assert.equal((await post('/'+draft.id+'/submit',{notes:'Updated typed issue'})).status,202);assert.equal(saved.notes,'Updated typed issue');assert.equal(saved.status,'queued');assert.equal(audioCalls,0);
 }finally{server.close()}
});

test('problem and repair edits are restricted to Justin, Sal, and administrators',async()=>{
 const app=express();app.use(express.json());let conflict=false,called;const id='11111111-1111-4111-8111-111111111111';
 const db={rpc:async(name,params)=>{if(name==='claim_csp_maintenance_log')return{data:[]};called=params;return{data:conflict?[]:[{id,summary:{problem:params.p_problem,repair:params.p_repair},summary_revision:1,summary_edited_at:new Date().toISOString(),summary_edited_by_name:'Editor'}]}}};
 const guard=roles=>(req,res,next)=>{const role=req.headers['x-test-role'];if(!role)return res.status(401).end();if(!roles.includes(role))return res.status(403).end();req.authRoles=[role];req.authUser={id:'22222222-2222-4222-8222-222222222222',email:req.headers['x-test-email']};next()};
 register(app,{db,getOpenAIClient:()=>null,requireRead:guard(['admin','maintenance','alarm_logs']),requireWrite:guard(['admin','maintenance'])});const server=app.listen(0);await new Promise(r=>server.once('listening',r));const base='http://127.0.0.1:'+server.address().port+'/api/maintenance-log';const patch=(email,role='maintenance',body={problem:' Updated problem ',repair:' Actual repair ',revision:0})=>fetch(base+'/'+id+'/summary',{method:'PATCH',headers:{'Content-Type':'application/json','x-test-email':email,...(role?{'x-test-role':role}:{})},body:JSON.stringify(body)});
 try{
  assert.equal((await patch('other@example.com')).status,403);assert.equal((await patch('justin@coilsteelprocessing.com','alarm_logs')).status,403);assert.equal((await patch('sal@coilsteelprocessing.com','')).status,401);
  for(const email of ['justin@coilsteelprocessing.com','sal@coilsteelprocessing.com']){assert.equal((await patch(email)).status,200);assert.equal(called.p_problem,'Updated problem');assert.equal(called.p_repair,'Actual repair');assert.equal(called.p_editor,'22222222-2222-4222-8222-222222222222');}
  assert.equal((await patch('admin@example.com','admin')).status,200);
  assert.equal((await patch('justin@coilsteelprocessing.com','maintenance',{problem:' ',repair:'repair',revision:0})).status,400);
  assert.equal((await patch('sal@coilsteelprocessing.com','maintenance',{problem:'problem',repair:'repair',revision:-1})).status,400);
  conflict=true;assert.equal((await patch('justin@coilsteelprocessing.com')).status,409);
  const config=await(await fetch(base+'/config',{headers:{'x-test-role':'maintenance','x-test-email':'sal@coilsteelprocessing.com'}})).json();assert.equal(config.canEdit,true);
 }finally{server.close()}
});

test('SAD-only maintenance admins can edit through SAD API but never through standalone log, even with global admin or forged context',async()=>{
 const app=express();app.use(express.json());let edits=0;const id='11111111-1111-4111-8111-111111111111';
 const db={rpc:async(name,args)=>{if(name==='edit_csp_maintenance_summary'){edits++;return{data:[{id,summary:{problem:args.p_problem,repair:args.p_repair},summary_revision:1}]}}return{data:[]}}};
 const allow=(req,res,next)=>{const roles=String(req.headers['x-test-roles']||'').split(',');if(!roles[0])return res.status(401).end();req.authRoles=roles;req.authUser={id:'staff',email:'justin@coilsteelprocessing.com'};next();};
 register(app,{db,getOpenAIClient:()=>null,requireRead:allow,requireWrite:allow});const server=app.listen(0);await new Promise(r=>server.once('listening',r));const base='http://127.0.0.1:'+server.address().port;
 const call=(path,roles,method='GET')=>fetch(base+path,{method,headers:{'x-test-roles':roles,'Content-Type':'application/json','Referer':'https://bi.coilsteelprocessing.com/sad-v2/','X-Maintenance-Scope':'sad-v2'},...(method==='PATCH'?{body:JSON.stringify({problem:'Confirmed fault',repair:'Replaced sensor',revision:0,maintenanceScope:'sad-v2'})}:{})});
 try{
  const roles='maintenance_admin,maintenance_sad_only';const normal=await(await call('/api/maintenance-log/config',roles)).json();const sad=await(await call('/api/sad-v2/maintenance-log/config',roles)).json();assert.equal(normal.canEdit,false);assert.equal(sad.canEdit,true);assert.equal(sad.canWrite,false);
  assert.equal((await call('/api/maintenance-log/'+id+'/summary',roles,'PATCH')).status,403);assert.equal(edits,0);
  assert.equal((await call('/api/maintenance-log/'+id+'/summary','admin,maintenance_sad_only','PATCH')).status,403);assert.equal(edits,0);
  assert.equal((await call('/api/sad-v2/maintenance-log/'+id+'/summary',roles,'PATCH')).status,200);assert.equal(edits,1);
  assert.equal((await call('/api/sad-v2/maintenance-log/'+id+'/summary','maintenance_view,maintenance_sad','PATCH')).status,403);assert.equal(edits,1);
  assert.equal((await(await call('/api/maintenance-log/config','admin')).json()).canEdit,true);
 }finally{server.close();}
});
test('Sheartech is a valid Problem option for typed and recorded issues at both locations',()=>{const{PARTS}=require('./maintenance-log');assert.equal(PARTS.find(p=>p.id==='sheartech').name,'Sheartech');for(const machine of MACHINES){assert.equal(validate({...valid(),machine_id:machine.id,component_id:'sheartech'}).component_id,'sheartech');assert.equal(validate({...valid(),machine_id:machine.id,component_id:'sheartech',mime_type:null,notes:'Reported Sheartech issue'}).component_id,'sheartech');}});
test('Sheartech recordings do not invent an RBI alarm match',async()=>{const db=fakeDb();db.rpc=()=>{throw Error('Sheartech must not use RBI component matching')};const client={responses:{create:async()=>({status:'completed',output_text:JSON.stringify(summary)})}};await createWorker({db,getOpenAIClient:()=>client}).process({...row,component_id:'sheartech',transcript:'Recorded Sheartech issue'});assert.equal(db.updates[0].alarm_context.available,false);assert.match(db.updates[0].alarm_context.reason,/Sheartech/);assert.equal(db.updates.at(-1).status,'complete');});
