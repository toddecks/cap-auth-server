const {test}=require('node:test'),assert=require('node:assert/strict');
const {pickupInstructions:routeInstructions,COIL_CHECKIN}=require('./pickup-directions');
const pickupInstructions=(db,c,now,door)=>routeInstructions(db,c,now,door,true);
const {PICKUP_CHECKIN}=require('./driver-visit-flow');
const c={release_number:'968751',facility_id:'csp-toledo-main'};
const row={poRel:'968751/510',scheduleDate:'2026-10-09',scheduleTime:'11:00:00',location:'PROSPY',unloadingDoor:'Coil'};
const db=rows=>({from(){const q={select(){return q},or(){return q},ilike(){return q},order(){return q},range:async(a,b)=>({data:rows.slice(a,b+1)})};return q;}});
test('COIL sends RIGHT, ignoring case',async()=>assert.equal(await pickupInstructions(db([row]),c,new Date('2026-10-09T14:00Z')),COIL_CHECKIN));
test('other doors retain existing directions',async()=>assert.equal(await pickupInstructions(db([{...row,unloadingDoor:'MB'}]),c,new Date('2026-10-09T14:00Z')),PICKUP_CHECKIN));
test('facility and newest date determine door',async()=>assert.equal(await pickupInstructions(db([{...row,scheduleDate:'2026-10-08',unloadingDoor:'MB'},row,{...row,location:'ENTPRS',unloadingDoor:'MB'}]),c,new Date('2026-10-09T14:00Z')),COIL_CHECKIN));
test('conflicting doors do not send guessed routing',async()=>assert.rejects(pickupInstructions(db([row,{...row,unloadingDoor:'MB'}]),c,new Date('2026-10-09T14:00Z')),/could not be determined/));

test('unmatched release never defaults to LEFT',async()=>assert.rejects(pickupInstructions(db([]),{...c,release_number:'001288'}),error=>error.code==='LOADING_DOOR_REQUIRED'));
test('missing door never defaults to LEFT',async()=>assert.rejects(pickupInstructions(db([{...row,unloadingDoor:''}]),c),/could not be determined/));
test('explicit clerk COIL routing works for unmatched release and unavailable catalog',async()=>{for(const chart of [db([]),null])assert.equal(await pickupInstructions(chart,{...c,release_number:'001288'},new Date(),'COIL'),COIL_CHECKIN)});
test('explicit other-door routing uses LEFT and invalid choices are rejected',async()=>{assert.equal(await pickupInstructions(null,c,new Date(),'OTHER'),PICKUP_CHECKIN);await assert.rejects(pickupInstructions(null,c,new Date(),'anything'),/Choose COIL/)});
test('COIL confirms check-in with RIGHT and keeps removed PPE text off',()=>assert.equal(COIL_CHECKIN,'You have been successfully checked in. Please pull around back and stay to the RIGHT.'));

test('confirmed PS COIL cannot be overridden by manual OTHER choice',async()=>assert.equal(await pickupInstructions(db([row]),c,new Date(),'OTHER'),COIL_CHECKIN));
test('confirmed PS BD retains standard directions despite manual COIL choice',async()=>assert.equal(await pickupInstructions(db([{...row,unloadingDoor:'BD'}]),c,new Date(),'COIL'),PICKUP_CHECKIN));

test('outage default never looks up or requires a loading door',async()=>{const text=await routeInstructions({from(){throw Error('must not query PS')}},c);assert.match(text,/successfully checked in/);assert.match(text,/LEFT/);});

test('automatic check-in uses first provided release and never guesses a missing or ambiguous door',async()=>{
 const {automaticPickupInstructions:auto,UNKNOWN_CHECKIN}=require('./pickup-directions');
 assert.equal(await auto(db([row,{...row,poRel:'72950',unloadingDoor:'MB'}]),{...c,release_number:'968751 & 72950'}),COIL_CHECKIN);
 assert.equal(await auto(db([]),c),UNKNOWN_CHECKIN);
 assert.equal(await auto(db([row,{...row,unloadingDoor:'MB'}]),c),UNKNOWN_CHECKIN);
 assert.equal(await auto(null,c),UNKNOWN_CHECKIN);
});

test('Gary release 7524 resolves the API 7524-coil reference to RIGHT',async()=>{
 const text=await require('./pickup-directions').automaticPickupInstructions(db([{...row,poRel:'7524-coil',scheduleDate:'2026-11-23',unloadingDoor:'Coil'}]),{...c,release_number:'7524'},new Date('2026-11-24T14:00:00Z'));
 assert.equal(text,COIL_CHECKIN);
});

const {automaticPickupInstructions,UNKNOWN_CHECKIN}=require('./pickup-directions');
const now=new Date('2026-12-16T18:00Z');
const loads=[1,2].map(i=>({...row,poRel:'73741-'+i,bolNumber:String(95967+i),masterBolNumber:'0',
 scheduleDate:'2026-12-16',scheduleTime:(11+i)+':00:00',unloadingDoor:'SkidR'}));
const reply=(rows,release_number='73741')=>automaticPickupInstructions(db(rows),{...c,visit_type:'pickup',release_number},now);
test('73741 gives LEFT for both SkidR appointments without choosing a BOL or validating the base',async()=>{
 assert.equal(await reply(loads),PICKUP_CHECKIN);
 const match=require('./release-doors').doorMatches(loads,['73741'],'2026-12-16')['73741:PROSPY'];
 assert.equal(match.status,'ambiguous');
 assert.equal(match.door,null);
 assert.equal(match.appointment_at,null);
 assert.ok(!match.bol_number);
});
test('each pickup survives corrections regardless of other BOL doors',async()=>{
 const {nextCheckin}=require('./sms-checkin-details');
 for(const texts of [['Pick up','40045','73741'],['Delivery','I am sorry pick up','40047','73741']]){
  let existing;
  for(const body of texts)existing=nextCheckin({existing,body,conversationCreated:!existing,now}).contact;
  assert.equal(existing.visit_type,'pickup');
  assert.equal(existing.last_release_number,'73741');
  for(const doors of [['SkidR','SkidR'],['COIL','COIL'],['COIL','MB'],[null,'COIL'],[null,null]]){
   const rows=loads.map((r,i)=>({...r,unloadingDoor:doors[i]}));
   assert.equal(await automaticPickupInstructions(db(rows),{...c,visit_type:existing.visit_type,release_number:existing.last_release_number},now),PICKUP_CHECKIN);
  }
 }
});
test('a unique COIL appointment still routes independently',async()=>{
 const rows=[loads[0],{...loads[1],unloadingDoor:'COIL'}];
 assert.equal(await reply(rows,'73741-1'),PICKUP_CHECKIN);
 assert.equal(await reply(rows,'73741-2'),COIL_CHECKIN);
 assert.equal(await reply(rows.map(r=>({...r,poRel:'73741',scheduleTime:'12:00:00',unloadingDoor:'COIL'}))),PICKUP_CHECKIN);
});
test('pickup default does not mask an outage or change combined visits',async()=>{
 assert.equal(await automaticPickupInstructions(null,{...c,visit_type:'pickup'},now),UNKNOWN_CHECKIN);
 assert.equal(await automaticPickupInstructions(db([]),{...c,visit_type:'both'},now),UNKNOWN_CHECKIN);
});
