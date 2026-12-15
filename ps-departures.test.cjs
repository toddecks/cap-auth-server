const {test}=require('node:test'),assert=require('node:assert/strict');
const {confirmedDeparture,easternTimestamp,createWorker}=require('./ps-departures');
const now=Date.parse('2026-11-11T16:00:00Z');
const visit={arrival_id:1,conversation_id:'thread',facility_id:'csp-toledo-main',visit_type:'pickup',release_number:'255479.',entered_at:'2026-11-11T12:59:00Z',checked_in_at:'2026-11-11T12:59:00Z'};
const load={poRel:'255479',bolNumber:'94804',location:'PROSPY',arrivalDate:'2026-11-11',arrivalTime:'07:59:00',shipDate:'2026-11-11',shipTime:'08:57:00'};
test('uses Eastern standard/daylight time and rejects invalid wall times',()=>{
 assert.equal(easternTimestamp('2026-11-11','08:57:00'),Date.parse('2026-11-11T13:57:00Z'));
 assert.equal(easternTimestamp('2026-07-01','08:57:00'),Date.parse('2026-07-01T12:57:00Z'));
 assert(Number.isNaN(easternTimestamp('2026-03-08','02:30:00')));
 assert(Number.isNaN(easternTimestamp('2026-02-30','08:00:00')));
});
test('real completed PS pickup matches full reference with punctuation',()=>assert.deepEqual(confirmedDeparture(visit,[load],now),{departedAt:'2026-11-11T13:57:00.000Z',bolNumber:'94804'}));
test('full slash/shorthand references match but fragments do not',()=>{
 assert(confirmedDeparture({...visit,release_number:'968310'},[{...load,poRel:'968310/354'}],now));
 assert(confirmedDeparture({...visit,release_number:'968354'},[{...load,poRel:'968310/354'}],now));
 assert.equal(confirmedDeparture({...visit,release_number:'5310'},[{...load,poRel:'968310/354'}],now),null);
});
for(const [name,change] of Object.entries({unshipped:{shipTime:null},future:{shipTime:'16:00:00'},previous_day:{arrivalDate:'2026-11-10'},wrong_facility:{location:'ENTPRS'},cancelled:{cancelLoad:true},missing_BOL:{bolNumber:null},before_checkin:{shipTime:'07:58:00'},stale_arrival:{arrivalTime:'05:00:00'}}))test(`keeps ${name} load visible`,()=>assert.equal(confirmedDeparture(visit,[{...load,...change}],now),null));
test('multiple BOLs and conflicting snapshots remain visible',()=>{
 assert.equal(confirmedDeparture(visit,[load,{...load,bolNumber:'other'}],now),null);
 assert.equal(confirmedDeparture(visit,[load,{...load,shipTime:'09:00:00'}],now),null);
});
test('Both waits until pickup check-in and ignores receiving completion',()=>{
 assert.equal(confirmedDeparture({...visit,visit_type:'both',checked_in_at:null},[load],now),null);
 assert.equal(confirmedDeparture({...visit,visit_type:'both',checked_in_at:'2026-11-11T15:00:00Z'},[load],now),null);
 assert(confirmedDeparture({...visit,visit_type:'both'},[load],now));
 assert.equal(confirmedDeparture({...visit,visit_type:'dropoff'},[load],now),null);
});
function fixture({source='sms',error=false,alreadyDeparted=false,newSession=false,closeFailsOnce=false}={}){
 const writes=[];
 const active={...visit,id:1,user_id:'driver',event_type:'manual_check_in',occurred_at:visit.entered_at,facility_name:'Prosperity Road',profile_snapshot:{name:'John'},departed_at:alreadyDeparted?'2026-11-11T13:57:00.000Z':null};
 const conversation={id:'thread',channel:source,arrival_id:1,status:'open',visit_type:'pickup',release_number:visit.release_number,created_at:visit.entered_at,session_started_at:newSession?'2026-11-11T15:30:00Z':visit.entered_at,session_ended_at:null};
 const tables={driver_sms_arrivals:source==='sms'?[active]:[],driver_conversations:[conversation],driver_arrivals:source==='app'?[active,...(alreadyDeparted?[{id:2,client_event_id:'ps-shipped-1',event_type:'geofence_exit',occurred_at:'2026-11-11T13:57:00.000Z',user_id:'driver',facility_id:visit.facility_id}]:[])]:[],shipping_staff_checkins:[{conversation_id:'thread',checked_in_at:visit.checked_in_at}]};
 let fail=closeFailsOnce;
 const db={from(table){const filters=[];let patch,insert,offset=0,end=Infinity,max=Infinity;
  const rows=()=>tables[table].filter(r=>filters.every(f=>f(r))).slice(offset,Math.min(end+1,max));
  const execute=()=>{
   if(patch){if(table==='driver_conversations'&&fail){fail=false;return {error:Error('temporary close failure')};}
    const selected=rows();for(const row of selected)Object.assign(row,patch);writes.push({table,patch:{...patch}});return {data:selected.map(r=>({id:r.id}))};}
   if(insert){const existing=tables[table].find(r=>r.client_event_id===insert.client_event_id);if(existing)return {data:[]};tables[table].push({...insert,id:2});writes.push({table,patch:insert});return {data:[{id:2}]};}
   return {data:rows()};
  };
  const q={select(){return q},eq(k,v){filters.push(r=>r[k]===v);return q},is(k,v){filters.push(r=>v===null?r[k]==null:r[k]===v);return q},not(k,op,v){filters.push(r=>v===null?r[k]!=null:r[k]!==v);return q},gte(k,v){filters.push(r=>r[k]>=v);return q},gt(k,v){filters.push(r=>r[k]>v);return q},in(k,v){filters.push(r=>v.includes(r[k]));return q},order(){return q},range(a,b){offset=a;end=b;return q},limit(n){max=n;return q},maybeSingle(){const z=execute();return Promise.resolve(z.error?z:{data:z.data[0]||null})},single(){return q.maybeSingle()},update(v){patch=v;return q},upsert(v){insert=v;return q},then(resolve,reject){return Promise.resolve(execute()).then(resolve,reject)}};return q;
 }};
 const worker=createWorker({db,chart:{},now:()=>now,candidates:async()=>{if(error)throw Error('PS offline');return[load]}});return{worker,writes,tables,conversation};
}
for(const source of ['sms','app'])test(`worker records ${source} departure and closes its conversation without deleting history`,async()=>{
 const f=fixture({source});await f.worker.tick();await f.worker.tick();assert.equal(f.writes.length,2);assert.equal(f.worker.health.totalRemoved,1);
 assert.equal(f.writes[0].patch[source==='sms'?'departed_at':'occurred_at'],'2026-11-11T13:57:00.000Z');
 assert.equal(f.conversation.status,'closed');assert.equal(f.conversation.session_ended_at,'2026-11-11T13:57:00.000Z');
 assert.equal(f.tables.driver_conversations.length,1);
 assert(f.writes.every(w=>['driver_sms_arrivals','driver_arrivals','driver_conversations'].includes(w.table)));
});
for(const source of ['sms','app'])test(`repairs an already recorded ${source} PS departure`,async()=>{
 const f=fixture({source,alreadyDeparted:true});await f.worker.tick();assert.equal(f.conversation.status,'closed');assert.equal(f.writes.length,1);assert.equal(f.writes[0].table,'driver_conversations');
});
for(const source of ['sms','app'])test(`does not close a newer ${source} visit session`,async()=>{
 const f=fixture({source,alreadyDeparted:true,newSession:true});await f.worker.tick();assert.equal(f.conversation.status,'open');assert.equal(f.writes.length,0);
});
for(const source of ['sms','app'])test(`retries ${source} conversation closing after a partial failure`,async()=>{
 const f=fixture({source,closeFailsOnce:true});await f.worker.tick();assert.equal(f.conversation.status,'open');assert.equal(f.worker.health.state,'error');await f.worker.tick();assert.equal(f.conversation.status,'closed');assert.equal(f.worker.health.error,null);
});
test('does not close departed SMS thread without matching PS ship time',async()=>{
 const f=fixture({alreadyDeparted:true});f.tables.driver_sms_arrivals[0].departed_at='2026-11-11T14:30:00Z';await f.worker.tick();assert.equal(f.conversation.status,'open');assert.equal(f.writes.length,0);
});
test('PS lookup failure never changes visits or conversations',async()=>{
 const f=fixture({error:true});await f.worker.tick();assert.equal(f.writes.length,0);
});

test('PS arrival window includes 30 minutes before entry through 30 minutes after check-in',()=>{
 const check=arrivalTime=>confirmedDeparture({...visit,checked_in_at:'2026-11-11T13:05:00Z'},[{...load,arrivalTime}],now);
 assert.equal(check('07:28:59'),null);
 assert.ok(check('07:29:00'));
 assert.ok(check('08:35:00'));
 assert.equal(check('08:35:01'),null);
});

test('PS pickups with an early or late recorded arrival clear at shipment time',()=>{
 for(const [bolNumber,poRel,entered,checked,arrivalTime,shipTime] of [
  ['95929','968637','09:27:51.824','09:38:47.044','09:11:00','10:26:00'],
  ['95809','73421','11:10:41.984','11:14:17.141','11:42:00','12:30:00']
 ]){
  const date='2026-12-15', local=time=>date+'T'+time+'-05:00';
  const pickup={...visit,release_number:poRel,entered_at:local(entered),checked_in_at:local(checked)};
  const row={...load,bolNumber,poRel,arrivalDate:date,shipDate:date,arrivalTime,shipTime};
  assert.deepEqual(confirmedDeparture(pickup,[row],Date.parse(local('14:30:00'))),
   {bolNumber,departedAt:new Date(local(shipTime)).toISOString()});
 }
});
