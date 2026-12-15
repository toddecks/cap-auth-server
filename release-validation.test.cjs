const {test}=require('node:test');
const assert=require('node:assert/strict');
const {createWorker,VERIFY,ASSIST,SOON,CLOSED,REMAIN,officeClosed}=require('./release-validation');
function fixture(channel='sms') {
 let clock=Date.parse('2026-10-01T17:00:00Z');
 const tables={driver_conversations:[{id:'visit-1',status:'open',visit_type:'pickup',release_number:'12345',channel,sms_phone_e164:'+15555550100',created_at:new Date(clock).toISOString()}],driver_sms_contacts:[],driver_sms_arrivals:[],shipping_release_verifications:[],shipping_staff_checkins:[],driver_messages:[],driver_arrivals:[]};
 const sends=[];const checkouts=[];
 const db={async rpc(name,args){checkouts.push({name,args});tables.driver_conversations[0].status='closed';return {data:true,error:null}},from(table){let filters=[],op='select',value,start=0,end=Infinity;
  const q={select(){return q},or(){return q},ilike(){return q},eq(k,v){filters.push(r=>r[k]===v);return q},is(k,v){filters.push(r=>r[k]===v);return q},gte(k,v){filters.push(r=>r[k]>=v);return q},order(){return q},range(a,b){start=a;end=b;return q},maybeSingle(){q.singleRow=true;return q},single(){q.singleRow=true;return q},upsert(v){op='upsert';value=v;return q},insert(v){op='insert';value=v;return q},update(v){op='update';value=v;return q},then(resolve,reject){try{let rows=tables[table].filter(r=>filters.every(f=>f(r)));
   if(op==='insert'){if(tables[table].some(r=>r.client_message_id===value.client_message_id))return Promise.resolve({error:{code:'23505'}}).then(resolve,reject);const row={...value,id:tables[table].length+1};tables[table].push(row);rows=[row];}
   if(op==='upsert'){let existing=tables[table].find(r=>r.conversation_id===value.conversation_id);if(existing)Object.assign(existing,value);else tables[table].push(value);rows=[existing||value];}
   if(op==='update')rows.forEach(r=>Object.assign(r,value));
   rows=rows.slice(start,end+1);return Promise.resolve({data:q.singleRow?(rows[0]||null):rows,error:null}).then(resolve,reject);
  }catch(e){return Promise.reject(e).then(resolve,reject)}}};return q;}};
 const reviews=[];
 const options={db,silentStore:{load:async()=>reviews,save:async(_,row)=>reviews.push(row)},isReturningDriver:async()=>false,releaseValidationEnabled:true,twilio:{messages:{async create(message){sends.push(message);return {sid:'SM'+sends.length,status:'sent'}}}},messagingServiceSid:'test',publicBaseUrl:'https://example.test',now:()=>clock};
 return {tables,sends,checkouts,options,worker:createWorker(options),advance(ms){clock+=ms}};
}
test('exact initial reply and three- and five-minute follow-ups, persistent across restart',async()=>{
 const f=fixture();await f.worker.tick();assert.equal(f.sends[0].body,VERIFY);
 f.advance(179999);await f.worker.tick();assert.equal(f.sends.length,1);
 f.advance(1);await createWorker(f.options).tick();assert.equal(f.sends[1].body,SOON);
 f.advance(299999);await f.worker.tick();assert.equal(f.sends.length,2);
 f.advance(1);await createWorker(f.options).tick();assert.equal(f.sends[2].body,ASSIST);
 await f.worker.tick();assert.equal(f.sends.length,3);assert.equal(f.worker.health.error,null);
});
for(const action of ['reply','checkin','close','dropoff'])test(action+' cancels the reminder',async()=>{
 const f=fixture();await f.worker.tick();f.advance(180001);
 if(action==='reply')f.tables.driver_messages.push({conversation_id:'visit-1',direction:'shipping_to_driver',sender_user_id:'staff',delivery_status:'sent'});
 if(action==='checkin')f.tables.shipping_staff_checkins.push({conversation_id:'visit-1'});
 if(action==='close')f.tables.driver_conversations[0].status='closed';
 if(action==='dropoff')f.tables.driver_conversations[0].visit_type='dropoff';
 await f.worker.tick();assert.equal(f.sends.length,1);
});
test('app channel records both messages without texting',async()=>{
 const f=fixture('app');await f.worker.tick();f.advance(180000);await f.worker.tick();f.advance(300000);await f.worker.tick();assert.equal(f.sends.length,0);assert.deepEqual(f.tables.driver_messages.map(m=>m.body),[VERIFY,SOON,ASSIST]);
});
test('old visits and placeholder release numbers are excluded',async()=>{
 for(const patch of [{created_at:'2026-09-28T00:00:00Z'},{release_number:'TEXT1234'},{release_number:''},{visit_type:'dropoff'}]){
  const f=fixture();Object.assign(f.tables.driver_conversations[0],patch);await f.worker.tick();assert.equal(f.sends.length,0);
 }
});
test('failed initial message does not start a follow-up',async()=>{
 const f=fixture();f.options.twilio.messages.create=async()=>{throw Error('Test delivery failure')};await f.worker.tick();f.advance(180000);await f.worker.tick();assert.equal(f.tables.driver_messages.length,1);assert.equal(f.tables.driver_messages[0].delivery_status,'failed');
});

for(const placeholder of ['Text 2000',' TEXT 2000 ', 'text\t2000','TEXT2000','Text'])test('SMS placeholder '+JSON.stringify(placeholder)+' waits for a real release',async()=>{
 const f=fixture();f.tables.driver_conversations[0].release_number=placeholder;
 await f.worker.tick();f.advance(180001);await f.worker.tick();
 assert.equal(f.sends.length,0);assert.equal(f.tables.driver_messages.length,0);
 f.tables.driver_conversations[0].release_number='AB2000';
 await f.worker.tick();await f.worker.tick();assert.deepEqual(f.sends.map(m=>m.body),[VERIFY]);
});
test('premature acknowledgement cannot schedule assistance for an SMS placeholder',async()=>{
 const f=fixture();await f.worker.tick();f.tables.driver_conversations[0].release_number='Text 2000';
 f.advance(180001);await f.worker.tick();assert.equal(f.sends.length,1);
});

test('office hours use Eastern time at exact boundaries and in winter',()=>{
 for(const [at,closed] of [['2026-10-01T09:29:59Z',true],['2026-10-01T09:30:00Z',false],['2026-10-01T21:59:59Z',false],['2026-10-01T22:00:00Z',true],['2026-12-01T10:29:59Z',true],['2026-12-01T10:30:00Z',false],['2026-10-04T22:00:00Z',true]])assert.equal(officeClosed(at),closed,at);
});
test('after-hours pickup gets one closed reply and no daytime reminders',async()=>{
 const f=fixture();f.advance(5*60*60*1000);f.tables.driver_conversations[0].created_at='2026-10-01T22:00:00Z';await f.worker.tick();f.advance(301000);await f.worker.tick();assert.deepEqual(f.sends.map(m=>m.body),[CLOSED]);
});
function checkedFixture(){const f=fixture();f.tables.shipping_staff_checkins.push({conversation_id:'visit-1',checked_in_at:'2026-10-01T17:00:00Z'});f.tables.driver_messages.push({client_message_id:'staff-pickup-checkin:visit-1',conversation_id:'visit-1',sent_at:'2026-10-01T17:00:00Z',delivery_status:'sent',provider_message_id:'SM-checkin',sender_user_id:'staff',direction:'shipping_to_driver'});return f;}
test('one-minute pickup followup stays active without timed checkout',async()=>{
 const f=checkedFixture();f.advance(59999);await f.worker.tick();assert.equal(f.sends.length,0);
 f.advance(1);await createWorker(f.options).tick();assert.deepEqual(f.sends.map(m=>m.body),[REMAIN]);
 f.advance(1739999);await f.worker.tick();assert.equal(f.checkouts.length,0);
 f.advance(1);await f.worker.tick();assert.equal(f.checkouts.length,0);assert.equal(f.tables.driver_conversations[0].status,'open');
 await f.worker.tick();assert.equal(f.checkouts.length,0);assert.equal(f.sends.length,1);
});
for(const action of ['closed','dropoff','failed','old'])test('no checkin followup for '+action,async()=>{
 const f=checkedFixture();if(action==='closed')f.tables.driver_conversations[0].status='closed';if(action==='dropoff')f.tables.driver_conversations[0].visit_type='dropoff';if(action==='failed')f.tables.driver_messages[0].delivery_status='failed';if(action==='old')f.tables.shipping_staff_checkins[0].checked_in_at='2026-09-29T17:00:00Z';f.advance(60000);await f.worker.tick();assert.equal(f.sends.length,0);
});
test('late first reminder starts a fresh five-minute wait across restarts',async()=>{
 const f=fixture();await f.worker.tick();f.advance(310000);await createWorker(f.options).tick();
 assert.deepEqual(f.sends.map(m=>m.body),[VERIFY,SOON]);
 f.advance(299999);await f.worker.tick();assert.equal(f.sends.length,2);
 f.advance(1);await createWorker(f.options).tick();await f.worker.tick();
 assert.deepEqual(f.sends.map(m=>m.body),[VERIFY,SOON,'Please call 419-269-9706 and press 5 for assistance.']);
});
for(const action of ['staff reply','failed reminder','closed'])test(action+' prevents the assistance follow-up',async()=>{
 const f=fixture();await f.worker.tick();f.advance(180000);await f.worker.tick();
 assert.equal(f.sends[1].body,SOON);
 if(action==='staff reply')f.tables.driver_messages.push({conversation_id:'visit-1',direction:'shipping_to_driver',sender_user_id:'staff',delivery_status:'sent',sent_at:new Date(f.options.now()).toISOString()});
 if(action==='failed reminder')f.tables.driver_messages.find(m=>m.body===SOON).delivery_status='failed';
 if(action==='closed')f.tables.driver_conversations[0].status='closed';
 f.advance(300000);await createWorker(f.options).tick();assert.equal(f.sends.length,2);
});

test('an older conversation remains checked in after thirty minutes',async()=>{const f=checkedFixture();f.tables.driver_conversations[0].created_at='2026-09-29T17:00:00Z';f.advance(1800000);await f.worker.tick();assert.equal(f.checkouts.length,0);});
test('new visit in an existing thread gets exactly one verification despite old check-in and replies',async()=>{
 const f=checkedFixture();
 const c=f.tables.driver_conversations[0];c.created_at='2026-09-29T10:00:00Z';
 f.tables.driver_messages.push({conversation_id:c.id,client_message_id:'release-wait:verify:'+c.id,sent_at:'2026-09-30T12:00:00Z',direction:'shipping_to_driver',delivery_status:'sent'});
 f.advance(60000);c.session_started_at='2026-10-01T17:01:00Z';
 await f.worker.tick();await createWorker(f.options).tick();
 assert.deepEqual(f.sends.map(m=>m.body),[VERIFY]);assert.equal(f.checkouts.length,0);
 f.advance(180000);await f.worker.tick();assert.equal(f.sends[1].body,SOON);
});

test('delayed processing uses actual arrival time for the initial reply',async()=>{const f=fixture();f.tables.driver_conversations[0].session_started_at='2026-10-01T09:27:00Z';f.advance(-7*60*60*1000+10*60*1000);await f.worker.tick();assert.deepEqual(f.sends.map(m=>m.body),[CLOSED]);});

for(const type of ['pickup','dropoff',null])test('unverified '+type+' visit remains open after thirty minutes',async()=>{
 const f=fixture();f.tables.driver_conversations[0].visit_type=type;
 f.advance(1799999);await f.worker.tick();assert.equal(f.checkouts.length,0);
 f.advance(1);await f.worker.tick();assert.equal(f.checkouts.length,0);
});
test('ended session cannot send reminders',async()=>{const f=fixture();f.tables.driver_conversations[0].session_ended_at='2026-10-01T17:00:00Z';await f.worker.tick();assert.equal(f.sends.length,0)});

test('Both sends no pickup reminders until check-in; then one follow-up at sixty seconds',async()=>{
 const f=fixture();f.tables.driver_conversations[0].visit_type='both';
 await f.worker.tick();f.advance(600000);await f.worker.tick();assert.equal(f.sends.length,0);
 f.tables.shipping_staff_checkins.push({conversation_id:'visit-1',checked_in_at:'2026-10-01T17:10:00Z'});
 f.tables.driver_messages.push({conversation_id:'visit-1',client_message_id:'staff-pickup-checkin:visit-1',sent_at:'2026-10-01T17:10:00Z',delivery_status:'sent',provider_message_id:'SM-checkin',sender_user_id:'staff',direction:'shipping_to_driver'});
 f.advance(59999);await f.worker.tick();assert.equal(f.sends.length,0);
 f.advance(1);await f.worker.tick();assert.deepEqual(f.sends.map(m=>m.body),[REMAIN]);
 await createWorker(f.options).tick();assert.equal(f.sends.length,1);
 f.tables.driver_conversations[0].status='closed';f.advance(3600000);await f.worker.tick();assert.equal(f.sends.length,1);assert.equal(f.checkouts.length,0);
});

test('Both explicit PICK UP starts standard timers without staff takeover',async()=>{
 const f=fixture();const c=f.tables.driver_conversations[0];c.visit_type='both';
 const inbound=(body)=>f.tables.driver_messages.push({conversation_id:c.id,direction:'driver_to_shipping',body,sent_at:new Date(f.options.now()).toISOString()});
 inbound('Both');await f.worker.tick();assert.equal(f.sends.length,0);
 f.advance(600000);inbound('PICK UP');await f.worker.tick();assert.deepEqual(f.sends.map(m=>m.body),[VERIFY]);
 f.advance(179999);await f.worker.tick();assert.equal(f.sends.length,1);
 f.advance(1);await createWorker(f.options).tick();assert.equal(f.sends[1].body,SOON);
 f.advance(300000);await f.worker.tick();assert.equal(f.sends[2].body,ASSIST);
 inbound('PICK UP');await f.worker.tick();assert.equal(f.sends.length,3,'repeat command must not restart or duplicate reminders');
 assert.equal(c.visit_type,'both');assert.equal(f.checkouts.length,0);
});
test('staff reply during Both pickup phase cancels reminders',async()=>{
 const f=fixture();f.tables.driver_conversations[0].visit_type='both';
 f.tables.driver_messages.push({conversation_id:'visit-1',direction:'driver_to_shipping',body:'RECOGER CARGA',sent_at:new Date(f.options.now()).toISOString()});
 await f.worker.tick();f.advance(60000);
 f.tables.driver_messages.push({conversation_id:'visit-1',direction:'shipping_to_driver',sender_user_id:'staff',sent_at:new Date(f.options.now()).toISOString(),delivery_status:'sent'});
 f.advance(300000);await f.worker.tick();assert.deepEqual(f.sends.map(m=>m.body),[VERIFY]);
});
test('Both pickup hours use return time, not earlier unloading arrival time',async()=>{
 const f=fixture();f.tables.driver_conversations[0].visit_type='both';f.advance(5*3600000);
 f.tables.driver_messages.push({conversation_id:'visit-1',direction:'driver_to_shipping',body:'PICK UP',sent_at:new Date(f.options.now()).toISOString()});
 await f.worker.tick();assert.deepEqual(f.sends.map(m=>m.body),[require('./after-hours-reply').BODY]);
});
for(const type of ['pickup','both'])test(type+' command immediately requests missing release and starts consecutive 3 and 5 minute timers',async()=>{
 const f=fixture();const c=f.tables.driver_conversations[0];c.visit_type=type;c.release_number='';
 f.tables.driver_messages.push({conversation_id:c.id,direction:'driver_to_shipping',body:'PICK UP',sent_at:new Date(f.options.now()).toISOString()});
 await f.worker.tick();assert.equal(f.sends[0].body,'Please send your name, release number, and carrier name for verification and further instructions.');
 f.advance(179999);await f.worker.tick();assert.equal(f.sends.length,1);
 f.advance(1);await createWorker(f.options).tick();assert.equal(f.sends[1].body,SOON);
 c.release_number='254571';await f.worker.tick();assert.equal(f.sends.length,2,'Supplying release must not restart timers or repeat prompt');
 f.advance(300000);await f.worker.tick();assert.equal(f.sends[2].body,ASSIST);
});
test('Both details without PICK UP do not start pickup reminders',async()=>{
 const f=fixture();f.tables.driver_conversations[0].visit_type='both';
 f.tables.driver_messages.push({conversation_id:'visit-1',direction:'driver_to_shipping',body:'Lindsey 254571 Tamco',sent_at:new Date(f.options.now()).toISOString()});
 await f.worker.tick();assert.equal(f.sends.length,0);
});
for(const channel of ['sms','app'])test(`${channel} old clerk hold cannot block rejection or valid correction`,async()=>{
 const f=fixture(channel);f.advance(Date.parse('2026-11-06T15:00:00Z')-f.options.now());const c=f.tables.driver_conversations[0];Object.assign(c,{created_at:new Date(f.options.now()).toISOString(),facility_id:'csp-toledo-main',release_number:'1111'});
 f.tables.shipping_release_verifications.push({conversation_id:c.id,session_key:c.id,verified_at:null,attempt_id:'old',release_number:'1111'});
 f.options.chart={from(){const q={select(){return q},or(){return q},ilike(){return q},order(){return q},range:async()=>({data:[{poRel:'968751',scheduleDate:'2026-11-06',location:'PROSPY',unloadingDoor:'MB'}]})};return q}};
 const worker=createWorker(f.options);const add=body=>f.tables.driver_messages.push({id:'in-'+f.tables.driver_messages.length,conversation_id:c.id,body,sent_at:new Date(f.options.now()).toISOString(),direction:'driver_to_shipping'});
 const replies=()=>f.tables.driver_messages.filter(m=>m.direction==='shipping_to_driver').map(m=>m.body);
 add('1111');await worker.tick();await worker.tick();assert.deepEqual(replies(),[require('./release-attempts').INVALID[0]]);
 f.advance(1000);add('968751');await createWorker(f.options).tick();await worker.tick();assert.deepEqual(replies(),[require('./release-attempts').INVALID[0],require('./release-attempts').ACCEPTED]);
 f.advance(180000);await worker.tick();assert.equal(replies().at(-1),require('./release-attempts').ACCEPTED);assert.equal(worker.health.error,null);
});

for(const type of ['pickup','both'])test(`native ${type} validates initial/corrected release in same visit`,async()=>{
 const f=fixture('app');f.advance(Date.parse('2026-10-13T15:05:28Z')-f.options.now());
 const c=f.tables.driver_conversations[0];Object.assign(c,{created_at:new Date(f.options.now()).toISOString(),facility_id:'csp-toledo-main',visit_type:type,release_number:type==='both'?'Drop-off':'72039',arrival_id:480});
 f.tables.driver_arrivals.push({id:480,release_number:c.release_number});
 f.options.sendBothImages=async()=>{};
 f.options.chart={from(){const q={select(){return q},or(){return q},ilike(){return q},order(){return q},range:async()=>({data:[{poRel:'72037',scheduleDate:'2026-10-16',location:'PROSPY',unloadingDoor:'BD'}]})};return q}};
 const worker=createWorker(f.options);
 const add=(body,id,at=f.options.now())=>f.tables.driver_messages.push({id,client_message_id:id,conversation_id:c.id,body,sent_at:new Date(at).toISOString(),direction:'driver_to_shipping'});
 const replies=()=>f.tables.driver_messages.filter(m=>m.direction==='shipping_to_driver').map(m=>m.body);
 add(type==='both'?'Drop-off and pick-up check-in':'Release number: 72039','arrival-test-release',f.options.now()-1200);
 await worker.tick();
 if(type==='both'){
  assert.deepEqual(replies(),[],'no release validation during drop-off');
  f.advance(60000);add('PICK UP','pickup');await worker.tick();assert.deepEqual(replies(),[VERIFY]);
  add('72039','wrong');await worker.tick();
 }
 assert.equal(replies().at(-1),require('./release-attempts').INVALID[0]);
 f.advance(1000);add('72037','correct');await worker.tick();
 await worker.tick();
 assert.equal(replies().at(-1),require('./release-attempts').ACCEPTED);
 assert.equal(c.release_number,'72037');assert.equal(f.tables.driver_arrivals[0].release_number,'72037');
 assert.equal(c.visit_type,type);assert.equal(c.arrival_id,480);assert.equal(f.sends.length,0);
 f.advance(180000);await worker.tick();assert.equal(replies().at(-1),require('./release-attempts').ACCEPTED);
 assert.equal(worker.health.error,null);
});

for(const channel of ['app','sms'])for(const type of ['pickup','both'])test(`${channel} ${type} COIL reminder waits sixty seconds and sends exact wording once`,async()=>{
 const f=checkedFixture();const c=f.tables.driver_conversations[0];c.channel=channel;c.visit_type=type;
 f.tables.driver_messages[0].body=require('./pickup-directions').COIL_CHECKIN;
 const expected='Please remain in your truck. A shipping team member will assist you shortly.';
 f.advance(59999);await f.worker.tick();assert.equal(f.tables.driver_messages.length,1);
 f.advance(1);await f.worker.tick();await createWorker(f.options).tick();
 assert.equal(f.tables.driver_messages.filter(m=>m.body===expected).length,1);
 if(channel==='app')assert.equal(f.sends.length,0);else assert.equal(f.sends[0].body,expected);
});

// Compare observable replies, not transport: SMS uses Twilio; app stores chat messages.
for(const type of ['pickup','both'])for(const scenario of ['timers','closed-hours','invalid-correction','staff-reply','checkout'])test(`app/SMS reply parity: ${type} ${scenario}`,async()=>{
 const transcripts=[];
 for(const channel of ['sms','app']){
  const f=fixture(channel);f.advance(Date.parse('2026-10-13T15:00:00Z')-f.options.now());
  if(scenario==='closed-hours')f.advance(7*3600000);
  const c=f.tables.driver_conversations[0];Object.assign(c,{created_at:new Date(f.options.now()).toISOString(),visit_type:type,release_number:'Drop-off',facility_id:'csp-toledo-main'});
  f.options.sendBothImages=async()=>{};
  f.options.chart={from(){const q={select(){return q},or(){return q},ilike(){return q},order(){return q},range:async()=>({data:[{poRel:'72037',scheduleDate:'2026-10-16',location:'PROSPY',unloadingDoor:'BD'}]})};return q}};
  const worker=createWorker(f.options);
  const add=body=>f.tables.driver_messages.push({id:'in-'+f.tables.driver_messages.length,conversation_id:c.id,direction:'driver_to_shipping',body,sent_at:new Date(f.options.now()).toISOString()});
  const replies=()=>f.tables.driver_messages.filter(m=>m.direction==='shipping_to_driver'&&!m.sender_user_id).map(m=>m.body);
  if(type==='both'){add('Both');await worker.tick();assert.deepEqual(replies(),scenario==='closed-hours'?[require('./after-hours-reply').BODY]:[]);f.advance(60000);}
  add('PICK UP');await worker.tick();
  if(scenario==='invalid-correction'){
   for(const release of ['11111','22222','33333','72037']){f.advance(1000);add(release);await worker.tick();await worker.tick();}
   assert.deepEqual(replies(),[VERIFY,...require('./release-attempts').INVALID,require('./release-attempts').ACCEPTED]);
  }
  if(scenario==='staff-reply')f.tables.driver_messages.push({conversation_id:c.id,direction:'shipping_to_driver',sender_user_id:'staff',delivery_status:'sent',sent_at:new Date(f.options.now()).toISOString()});
  if(scenario==='checkout'){c.status='closed';c.session_ended_at=new Date(f.options.now()).toISOString();}
  f.advance(180000);await worker.tick();f.advance(300000);await createWorker(f.options).tick();await worker.tick();
  if(['staff-reply','checkout','closed-hours'].includes(scenario))assert.equal(replies().length,1);
  else if(scenario==='invalid-correction')assert.equal(replies().at(-1),require('./release-attempts').ACCEPTED);
  else assert.deepEqual(replies().slice(-2),[SOON,ASSIST]);
  assert.equal(worker.health.error,null);
  if(channel==='app')assert.equal(f.sends.length,0);
  transcripts.push(replies());
 }
 assert.deepEqual(transcripts[0],transcripts[1]);
});
test('pending first-visit images cannot block pickup prompt or next release reply',async()=>{
 const f=fixture('app');f.advance(Date.parse('2026-10-13T17:00:00Z')-f.options.now());
 const c=f.tables.driver_conversations[0];Object.assign(c,{visit_type:'both',created_at:new Date(f.options.now()).toISOString()});
 let finishMedia,mediaCalls=0;
 f.options.sendBothImages=()=>{mediaCalls++;return new Promise(resolve=>finishMedia=resolve)};
 f.tables.driver_messages.push({conversation_id:c.id,direction:'driver_to_shipping',body:'PICK UP',sent_at:new Date(f.options.now()).toISOString()});
 const worker=createWorker(f.options);await worker.tick();
 assert.equal(f.tables.driver_messages.at(-1).body,VERIFY);
 f.advance(180000);await worker.tick();assert.equal(f.tables.driver_messages.at(-1).body,SOON);
 assert.equal(mediaCalls,1,'only one media job may run for the session');finishMedia();
});

for(const channel of ['sms','app']) for(const visit_type of ['pickup','both']) test(`${channel} ${visit_type} first pickup reply requests name, release, and carrier`,async()=>{
 const f=fixture(channel);const c=f.tables.driver_conversations[0];Object.assign(c,{visit_type,release_number:''});
 f.tables.driver_messages.push({id:'pickup-command',conversation_id:c.id,direction:'driver_to_shipping',body:'PICK UP',sent_at:new Date(f.options.now()).toISOString()});
 await f.worker.tick();await f.worker.tick();
 const replies=f.tables.driver_messages.filter(m=>m.direction==='shipping_to_driver');
 assert.deepEqual(replies.map(m=>m.body),['Please send your name, release number, and carrier name for verification and further instructions.']);
 assert.equal(f.sends.length,channel==='sms'?1:0);
});

test('active legacy invalid replies remain deduplicated without creating clerk holds',async()=>{
 const f=fixture();f.advance(Date.parse('2026-11-06T16:00:00Z')-f.options.now());const c=f.tables.driver_conversations[0];c.created_at=new Date(f.options.now()).toISOString();
 f.tables.driver_messages.push({id:'legacy-in',conversation_id:c.id,direction:'driver_to_shipping',body:'12345',sent_at:c.created_at});
 f.tables.driver_messages.push({id:'legacy-out',conversation_id:c.id,direction:'shipping_to_driver',body:require('./release-attempts').INVALID[0],client_message_id:`release-wait:invalid-legacy-in:${c.id}`,delivery_status:'delivered',sent_at:c.created_at});
 await f.worker.tick();assert.equal(f.tables.shipping_release_verifications.length,0);assert.equal(f.sends.length,0);assert.equal(f.worker.health.error,null);
});

for(const choice of ['Pick Up','Drop Off','Both'])test(`SMS waits for explicit ${choice} before normal flow`,async()=>{
 const f=fixture();const flow=require('./driver-visit-flow');const next=require('./sms-checkin-details').nextCheckin;const c=f.tables.driver_conversations[0];c.visit_type=null;
 const first=next({body:"This is Sean with center express.I'm dropping a coil from f.C p and then I am loading 967851",conversationCreated:true,now:new Date(f.options.now())});
 assert.equal(first.visitType,null);assert.equal(first.contact.onboarding_step,'awaiting_details');assert.equal(first.reply,'Please TEXT: Drop Off, Pick Up, or Both to begin the check in process.');
 c.release_number=first.contact.last_release_number;f.tables.driver_messages.push({id:'intro',conversation_id:c.id,direction:'driver_to_shipping',body:'Sean, Center Express, 967851',sent_at:new Date(f.options.now()).toISOString()});
 await f.worker.tick();f.advance(300000);await f.worker.tick();assert.equal(f.sends.length,0,'no lookup acknowledgement, check-in, PPE, or timers before a choice');
 const second=next({existing:first.contact,body:'967851'});assert.equal(second.visitType,null);assert.equal(second.reply,flow.TYPE_PROMPT);
 const selected=next({existing:second.contact,body:choice,now:new Date(f.options.now())});c.visit_type=selected.visitType;
 f.tables.driver_messages.push({id:'choice',conversation_id:c.id,direction:'driver_to_shipping',body:choice,sent_at:new Date(f.options.now()).toISOString()});
 await f.worker.tick();
 if(choice==='Pick Up')assert.equal(f.sends.at(-1).body,VERIFY);
 else if(choice==='Both'){assert.equal(selected.reply,'Please call 419-269-9706 and select option 5 for further instructions.');assert.equal(f.sends.length,0);}
 else {assert.match(selected.reply,/Dropping off coils or sheets/);assert.equal(f.sends.length,0);}
 assert.equal(f.worker.health.error,null);
});

test('natural SMS details supplied before Pick Up are validated without another generic prompt',async()=>{
 const {ACCEPTED}=require('./release-attempts');
 for(const [body,name,carrier,release] of [['This is John with JLS here to pick up for Midwest metals. 255489.','John','JLS','255489'],['Is this Sean with center express?My release number is 968463','Sean','center express','968463'],['Bob with center 969425','Bob','center','969425']]){
  const f=fixture();f.advance(Date.parse('2026-11-12T14:00:00Z')-Date.parse('2026-10-01T17:00:00Z'));const c=f.tables.driver_conversations[0];c.created_at='2026-11-12T14:00:00Z';c.facility_id='csp-toledo-main';c.release_number=release;
  f.tables.driver_messages.push({id:20,conversation_id:c.id,direction:'driver_to_shipping',body,sent_at:c.created_at});
  f.tables.driver_sms_contacts.push({phone_e164:c.sms_phone_e164,full_name:name,driver_company:carrier,last_release_number:release});
  if(name!=='John'){f.advance(10000);f.tables.driver_messages.push({id:21,conversation_id:c.id,direction:'driver_to_shipping',body:'Pick Up',sent_at:'2026-11-12T14:00:10Z'});}
  f.options.chart={from(){const q={select(){return q},or(){return q},ilike(){return q},order(){return q},range:async()=>({data:[{poRel:release,scheduleDate:'2026-11-12',location:'PROSPY',unloadingDoor:'BD'}]})};return q}};
  const worker=createWorker(f.options);await worker.tick();await worker.tick();assert.deepEqual(f.sends.map(m=>m.body),[ACCEPTED],name);assert.equal(worker.health.error,null);
 }
});
test('SMS with known name and carrier asks only for release number',async()=>{
 const f=fixture();f.tables.driver_sms_contacts.push({phone_e164:'+15555550100',full_name:'John',driver_company:'JLS',last_release_number:null});await f.worker.tick();assert.equal(f.sends[0].body,'Please send your release number for verification and further instructions.');
});

test('multiline two-load details wait for staff after verification without asking for a name',async()=>{
 const f=fixture();f.advance(46*86400000);const c=f.tables.driver_conversations[0];c.created_at='2026-11-16T17:00:00Z';c.release_number='32381 & 32382';
 const contact={phone_e164:c.sms_phone_e164,full_name:'',driver_company:'Chase freight',last_release_number:c.release_number};f.tables.driver_sms_contacts.push(contact);
 f.tables.driver_messages.push({id:51,conversation_id:c.id,direction:'driver_to_shipping',body:'Pick up\n#32381 & 32382\nChase freight\nTruck 122',sent_at:c.created_at});
 f.options.chart={from(){const q={select(){return q},or(){return q},ilike(){return q},order(){return q},range:async()=>({data:['32381','32382'].map(poRel=>({poRel,scheduleDate:'2026-11-16',scheduleTime:'16:00:00',location:'PROSPY',unloadingDoor:'BD'}))})};return q}};
 c.facility_id='csp-toledo-main';const worker=createWorker(f.options);await worker.tick();await worker.tick();
 assert.deepEqual(f.sends.map(m=>m.body),[require('./release-attempts').ACCEPTED]);
 contact.full_name='Shane';await worker.tick();assert.equal(f.sends.length,1);
});

for(const channel of ['sms','app'])test(channel+' clerk takeover blocks verification, invalid-release replies, details, timers and media before Check In',async()=>{
 const f=fixture(channel);const c=f.tables.driver_conversations[0];
 f.tables.driver_messages.push({conversation_id:c.id,direction:'shipping_to_driver',sender_user_id:'clerk',sent_at:new Date(f.options.now()).toISOString(),delivery_status:'sent',body:'I will help you.'});
 f.tables.driver_messages.push({id:'bad-release',conversation_id:c.id,direction:'driver_to_shipping',sent_at:new Date(f.options.now()).toISOString(),body:'99999'});
 let lookups=0;f.options.chart={from(){lookups++;throw Error('Verification must stay paused');}};
 await createWorker(f.options).tick();f.advance(360000);await createWorker(f.options).tick();
 assert.equal(lookups,0);assert.equal(f.sends.length,0);assert.equal(f.tables.driver_messages.length,2);
});
test('Both pickup command cannot override a clerk pause from its drop-off leg',async()=>{
 const f=fixture();const c=f.tables.driver_conversations[0];c.visit_type='both';
 f.tables.driver_messages.push({conversation_id:c.id,direction:'shipping_to_driver',sender_user_id:'clerk',sent_at:new Date(f.options.now()).toISOString(),delivery_status:'sent'});
 f.advance(60000);f.tables.driver_messages.push({conversation_id:c.id,direction:'driver_to_shipping',body:'Pick up',sent_at:new Date(f.options.now()).toISOString()});
 await f.worker.tick();assert.equal(f.sends.length,0);
});
for(const coil of [false,true])test('Check In resumes the '+(coil?'COIL':'standard')+' reminder despite earlier clerk activity and a draft hold',async()=>{
 const f=checkedFixture();const c=f.tables.driver_conversations[0];require('./manual-reply-pause').begin(c);
 f.tables.driver_messages[0].body=coil?'Please stay to the RIGHT.':'Please stay to the LEFT.';
 f.tables.driver_messages.push({conversation_id:c.id,direction:'shipping_to_driver',sender_user_id:'clerk',sent_at:new Date(f.options.now()).toISOString(),delivery_status:'sent',body:'Checking this for you.'});
 f.advance(60000);await f.worker.tick();await createWorker(f.options).tick();
 assert.deepEqual(f.sends.map(m=>m.body),[coil?'Please remain in your truck. A shipping team member will assist you shortly.':REMAIN]);require('./manual-reply-pause').clear(c);
});
test('typing holds an unclassified visit before any automated media or pickup flow',async()=>{
 const f=fixture();const c=f.tables.driver_conversations[0];c.visit_type=null;require('./manual-reply-pause').begin(c);
 assert.equal(await require('./manual-reply-pause').load(f.options.db,c.id),true);
 await f.worker.tick();assert.equal(f.sends.length,0);require('./manual-reply-pause').clear(c);
});
test('staff takeover suppresses closed notices across worker and webhook restarts',async()=>{
 const f=fixture();const c=f.tables.driver_conversations[0];f.advance(5*3600000+24*60000);
 f.tables.driver_messages.push({conversation_id:c.id,direction:'shipping_to_driver',sender_user_id:'clerk',body:'He will be out shortly',delivery_status:'sent',sent_at:'2026-10-01T22:01:00Z'});
 f.tables.driver_messages.push({conversation_id:c.id,direction:'driver_to_shipping',body:'Are they still coming out?',sent_at:new Date(f.options.now()).toISOString()});
 assert.equal(await f.worker.respondAfterHours(c.id),true);assert.deepEqual(f.sends.map(m=>m.body),[]);
 f.advance(60000);await createWorker(f.options).respondAfterHours(c.id);await f.worker.tick();assert.equal(f.sends.length,0);
 f.advance(10*60000);await createWorker(f.options).tick();assert.equal(f.sends.length,0);
});
test('app after-hours follow-up records the same notice without sending an SMS',async()=>{
 const f=fixture('app');f.advance(6*3600000);f.tables.driver_messages.push({conversation_id:'visit-1',direction:'driver_to_shipping',body:'Hello?',sent_at:new Date(f.options.now()).toISOString()});
 await f.worker.tick();assert.equal(f.sends.length,0);assert.equal(f.tables.driver_messages.at(-1).body,require('./after-hours-reply').BODY);
});
test('official Check In suppresses the closed notice and retains the one-minute reminder',async()=>{
 const f=checkedFixture();f.advance(6*3600000);f.tables.shipping_staff_checkins[0].checked_in_at=new Date(f.options.now()-60000).toISOString();
 f.tables.driver_messages.push({conversation_id:'visit-1',direction:'driver_to_shipping',body:'Still waiting',sent_at:new Date(f.options.now()).toISOString()});
 await f.worker.tick();assert.deepEqual(f.sends.map(m=>m.body),[REMAIN]);
});
test('SMS reminder is translated before delivery while the clerk transcript keeps the English instructions',async()=>{
 const translator=require('./sms-translation'),f=checkedFixture(),c=f.tables.driver_conversations[0];
 translator.remember(c,{original_language:'Spanish'});
 translator.configure(()=>({chat:{completions:{create:async()=>({choices:[{finish_reason:'stop',message:{content:'Permanezca en su camión. Un miembro del equipo de envíos estará con usted en breve.'}}]})}}}));
 try{f.advance(60000);await f.worker.tick();assert.match(f.sends[0].body,/Permanezca/);const stored=f.tables.driver_messages.at(-1);assert.equal(stored.body,REMAIN);assert.equal(stored.shipping_body,REMAIN);assert.equal(stored.translated_body,f.sends[0].body);assert.equal(stored.translated_language,'Spanish');}finally{translator.configure(null);}
});
test('a clerk starting a reply while translation is pending prevents the queued automated SMS from being sent',async()=>{
 const translator=require('./sms-translation'),original=translator.prepareOutgoing,f=fixture();
 translator.prepareOutgoing=async(_db,c,body)=>{f.tables.driver_messages.push({conversation_id:c.id,direction:'shipping_to_driver',sender_user_id:'clerk',sent_at:new Date(f.options.now()).toISOString(),delivery_status:'sent',body:'I will help you.'});return{body,patch:{}};};
 try{await f.worker.tick();assert.equal(f.sends.length,0);assert.equal(f.tables.driver_messages.find(m=>m.client_message_id==='release-wait:verify:visit-1').delivery_status,'failed');}finally{translator.prepareOutgoing=original;}
});

for(const channel of ['sms','app'])test(`Explicit PS outage mode uses staff review for ${channel} without validating release`,async()=>{
 const f=fixture(channel);f.options.releaseValidationEnabled=false;
 f.advance(Date.parse('2026-11-18T15:00:00Z')-f.options.now());
 const c=f.tables.driver_conversations[0];Object.assign(c,{created_at:new Date(f.options.now()).toISOString(),release_number:'969737'});
 f.options.chart={from(){throw Error('stale catalog must not be queried')}};
 f.tables.driver_messages.push({id:'outage-in',conversation_id:c.id,direction:'driver_to_shipping',body:'969737',sent_at:c.created_at});
 const worker=createWorker(f.options);await worker.tick();await createWorker(f.options).tick();
 assert.equal(worker.health.releaseValidationEnabled,false);assert.equal(worker.health.error,null);
 const replies=f.tables.driver_messages.filter(m=>m.direction==='shipping_to_driver');
 assert.equal(replies.length,1);assert.equal(replies[0].body,require('./release-attempts').ACCEPTED);
 assert.match(replies[0].client_message_id,/release-wait:manual-/);
 assert.equal(f.tables.shipping_staff_checkins.length,0,'staff still controls check-in');
});

test('release validation is enabled by default after shipping feed recovery',()=>{
 const f=fixture();delete f.options.releaseValidationEnabled;
 assert.equal(createWorker(f.options).health.releaseValidationEnabled,true);
});

test('matched release supplies missing API carrier without asking the driver again',async()=>{
 const f=fixture();f.advance(Date.parse('2026-11-19T13:00:00Z')-f.options.now());
 const c=f.tables.driver_conversations[0];Object.assign(c,{created_at:new Date(f.options.now()).toISOString(),release_number:'72967',facility_id:'csp-toledo-main'});
 f.tables.driver_sms_contacts.push({phone_e164:c.sms_phone_e164,full_name:'Josue ace Doran',driver_company:'',last_release_number:'72967'});
 f.tables.driver_sms_arrivals.push({conversation_id:c.id,departed_at:null,driver_name:'Josue ace Doran',driver_company:''});
 f.tables.driver_messages.push({id:'carrier-in',conversation_id:c.id,direction:'driver_to_shipping',body:'Josue 72967 ace Doran',sent_at:c.created_at});
 f.options.chart={from(){const q={select(){return q},or(){return q},ilike(){return q},order(){return q},range:async()=>({data:[{poRel:'72967',scheduleDate:'2026-11-19',scheduleTime:'10:00:00',location:'PROSPY',unloadingDoor:'BD',carrierName:'Ace Doran'}]})};return q}};
 const worker=createWorker(f.options);await worker.tick();
 assert.equal(worker.health.error,null);
 assert.equal(f.tables.driver_sms_contacts[0].driver_company,'Ace Doran');assert.equal(f.tables.driver_sms_contacts[0].full_name,'Josue');
 assert.equal(f.tables.driver_sms_arrivals[0].driver_company,'Ace Doran');
 assert.equal(f.tables.driver_messages.some(m=>/Please send.*carrier name/.test(m.body)),false);
 assert.equal(f.tables.shipping_staff_checkins.length,0);
});

for(const channel of ['sms','app'])test(`closed notice stops all follow-ups after early override is off for ${channel}`,async()=>{
 const f=fixture(channel);f.advance(Date.parse('2026-11-19T15:01:00Z')-f.options.now());
 const c=f.tables.driver_conversations[0];c.created_at=new Date(f.options.now()).toISOString();
 f.tables.driver_messages.push({conversation_id:c.id,direction:'shipping_to_driver',body:VERIFY,sent_at:c.created_at,delivery_status:'sent',client_message_id:'release-wait:verify:visit-1'});
 f.advance(1000);const at=f.options.now();
 f.tables.driver_messages.push({conversation_id:c.id,direction:'driver_to_shipping',body:'Pick up test',sent_at:new Date(at).toISOString()});
 f.options.getOfficeOverride=async()=>({closed_on:'2026-11-19',activated_at:new Date(at).toISOString()});
 await createWorker(f.options).tick();
 assert.equal(f.tables.driver_messages.filter(m=>m.body===require('./after-hours-reply').CALL_OFFICE).length,1);
 f.options.getOfficeOverride=async()=>null;f.advance(6*60000);
 await createWorker(f.options).tick();
 assert.equal(f.tables.driver_messages.some(m=>m.body===SOON||m.body===ASSIST),false);
 assert.equal(await createWorker(f.options).respondAfterHours(c.id),true,'inbound handler must not restart the automated flow');
});
test('early override pauses pending reminders even without another incoming message',async()=>{
 const f=fixture();await f.worker.tick();f.advance(3*60000);
 const at=f.options.now();f.options.getOfficeOverride=async()=>({closed_on:'2026-10-01',activated_at:new Date(at).toISOString()});
 await createWorker(f.options).tick();assert.equal(f.sends.length,1);
});

for(const channel of ['sms','app'])for(const early of [false,true])test(`${channel}: checked-in visit never gets office notice through polling or webhook, early=${early}`,async()=>{
 const f=checkedFixture(),c=f.tables.driver_conversations[0];c.channel=channel;
 if(!early)f.advance(6*3600000);
 else f.options.getOfficeOverride=async()=>({closed_on:'2026-10-01',activated_at:new Date(f.options.now()-1000).toISOString()});
 f.tables.shipping_staff_checkins[0].checked_in_at=new Date(f.options.now()).toISOString();
 f.tables.driver_messages.push({conversation_id:c.id,direction:'driver_to_shipping',body:'Hello',sent_at:new Date(f.options.now()).toISOString()});
 const worker=createWorker(f.options);assert.equal(await worker.respondAfterHours(c.id),true);await worker.tick();
 assert.equal(f.sends.length,0);assert(!f.tables.driver_messages.some(m=>m.body===CLOSED||m.body===require('./after-hours-reply').CALL_OFFICE));
 f.advance(60000);await createWorker(f.options).tick();await worker.respondAfterHours(c.id);
 const replies=f.tables.driver_messages.filter(m=>m.client_message_id===`release-wait:remain:${c.id}`);assert.equal(replies.length,1);
});
test('check-in committed during translation cancels an already queued closed notice',async()=>{
 const translator=require('./sms-translation'),f=fixture(),c=f.tables.driver_conversations[0];f.advance(6*3600000);
 f.tables.driver_messages.push({conversation_id:c.id,direction:'driver_to_shipping',body:'Hello',sent_at:new Date(f.options.now()).toISOString()});
 const original=translator.prepareOutgoing;
 translator.prepareOutgoing=async()=>{f.tables.shipping_staff_checkins.push({conversation_id:c.id,checked_in_at:new Date(f.options.now()).toISOString()});return{body:CLOSED,patch:{}}};
 try{await f.worker.tick();assert.equal(f.sends.length,0);assert.equal(f.tables.driver_messages.at(-1).delivery_status,'failed');}finally{translator.prepareOutgoing=original;}
});
test('staff draft begun during translation cancels a queued call-office notice',async()=>{
 const translator=require('./sms-translation'),pause=require('./manual-reply-pause'),f=fixture(),c=f.tables.driver_conversations[0];
 f.options.getOfficeOverride=async()=>({closed_on:'2026-10-01',activated_at:new Date(f.options.now()-1000).toISOString()});
 f.tables.driver_messages.push({conversation_id:c.id,direction:'driver_to_shipping',body:'Hello',sent_at:new Date(f.options.now()).toISOString()});
 const original=translator.prepareOutgoing;translator.prepareOutgoing=async()=>{pause.begin(c);return{body:require('./after-hours-reply').CALL_OFFICE,patch:{}}};
 try{await createWorker(f.options).tick();assert.equal(f.sends.length,0);assert.equal(f.tables.driver_messages.at(-1).delivery_status,'failed');}finally{pause.clear(c);translator.prepareOutgoing=original;}
});

test('turning off the shared early override cancels a call-office message awaiting translation',async()=>{
 const translator=require('./sms-translation'),f=fixture(),c=f.tables.driver_conversations[0];
 let override={closed_on:'2026-10-01',activated_at:new Date(f.options.now()-1000).toISOString()};
 f.options.getOfficeOverride=async()=>override;
 f.tables.driver_messages.push({conversation_id:c.id,direction:'driver_to_shipping',body:'Hello',sent_at:new Date(f.options.now()).toISOString()});
 const original=translator.prepareOutgoing;translator.prepareOutgoing=async()=>{override=null;return{body:require('./after-hours-reply').CALL_OFFICE,patch:{}}};
 try{await createWorker(f.options).tick();assert.equal(f.sends.length,0);assert.equal(f.tables.driver_messages.at(-1).delivery_status,'failed');}finally{translator.prepareOutgoing=original;}
});

for(const channel of ['sms','app'])test(`${channel}: verifying acknowledgement suppresses every later bot reply until official Check In, including restart`,async()=>{
 const f=fixture(channel),c=f.tables.driver_conversations[0],accepted=require('./release-attempts').ACCEPTED;
 f.tables.driver_messages.push({conversation_id:c.id,client_message_id:`release-wait:matched-42:${c.id}`,direction:'shipping_to_driver',body:accepted,sent_at:new Date(f.options.now()).toISOString(),delivery_status:'sent'});
 const baseline=f.tables.driver_messages.length;
 for(const body of ['Rob','99999','Both','Where do I go?']){
  f.advance(1000);f.tables.driver_messages.push({id:'in-'+body,conversation_id:c.id,direction:'driver_to_shipping',body,sent_at:new Date(f.options.now()).toISOString()});
  const worker=createWorker(f.options);await worker.tick();assert.equal(await worker.respondAfterHours(c.id),true);
 }
 f.advance(6*3600000);await createWorker(f.options).tick();
 assert.equal(f.tables.driver_messages.length,baseline+4);assert.equal(f.sends.length,0);
 const at=new Date(f.options.now()).toISOString();f.tables.shipping_staff_checkins.push({conversation_id:c.id,checked_in_at:at});
 f.tables.driver_messages.push({conversation_id:c.id,client_message_id:`staff-pickup-checkin:${c.id}`,direction:'shipping_to_driver',sender_user_id:'staff',body:require('./driver-visit-flow').PICKUP_CHECKIN,sent_at:at,delivery_status:'sent',provider_message_id:'SM-checkin'});
 f.advance(60000);await createWorker(f.options).tick();
 assert.equal(f.tables.driver_messages.at(-1).body,REMAIN);
});

test('one-minute reminder waits until queued check-in instructions have a provider acceptance',async()=>{
 const f=checkedFixture();f.tables.driver_messages[0].delivery_status='queued';delete f.tables.driver_messages[0].provider_message_id;
 f.advance(60000);await f.worker.tick();assert.equal(f.sends.length,0);
 f.tables.driver_messages[0].provider_message_id='SM-accepted';await f.worker.tick();assert.equal(f.sends.length,1);
});

test('stored driver reaction cannot trigger drop-off directions or alter visit state',async()=>{
 const f=fixture('app'),c=f.tables.driver_conversations[0];c.visit_type='dropoff';c.release_number='Drop-off';
 f.options.attachAppMap=async()=>{};
 f.tables.driver_messages.push({id:'reaction',direction:'driver_to_shipping',body:'Liked “Please pull around back and stay to the RIGHT. Once stopped in the drop-off line, unchain your load and open the trailer for unloading.”',sent_at:c.created_at});
 const before=JSON.stringify(c);await createWorker(f.options).tick();assert.equal(f.sends.length,0);assert.equal(f.tables.driver_messages.length,1);assert.equal(JSON.stringify(c),before);
});
test('stored reaction alone does not cause an after-hours auto-response',async()=>{
 const f=fixture();f.advance(10*3600000);const c=f.tables.driver_conversations[0];
 f.tables.driver_messages.push({id:'reaction',direction:'driver_to_shipping',body:'Liked “Pick up 1338438”',sent_at:new Date(f.options.now()).toISOString()});
 assert.equal(await f.worker.respondAfterHours(c.id),false);assert.equal(f.sends.length,0);
});
