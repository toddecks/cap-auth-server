import {getSupabase,getPersistentSession} from './auth.js';
const client=getSupabase(), $=id=>document.getElementById(id);
const api=document.querySelector('meta[name="monitor-api"]').content;
const dateKey=new Intl.DateTimeFormat('en-CA',{timeZone:'America/New_York',year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date());
$('start').value=$('end').value=dateKey;
const date=value=>value?new Intl.DateTimeFormat('en-US',{timeZone:'America/New_York',dateStyle:'medium',timeStyle:'short'}).format(new Date(value))+' Eastern':'Unknown — not tracked';
function rows(id,data,fields){
 const body=$(id);body.replaceChildren();
 if(!data.length){const tr=document.createElement('tr'),td=document.createElement('td');td.colSpan=fields.length;td.textContent='No records for this period; freshness must be confirmed.';tr.append(td);body.append(tr);return;}
 for(const row of data){const tr=document.createElement('tr');for(const field of fields){const td=document.createElement('td');td.textContent=row[field]??'—';tr.append(td);}body.append(tr);}
}
async function load(){
 $('refresh').disabled=true;$('reports').hidden=true;$('status').textContent='Loading…';$('status').className='';
 try{
  const session=await getPersistentSession();
  if(!session){location.replace('/login.html?next=monitor.html');return;}
  const response=await fetch(api+'/api/monitor/operating?'+new URLSearchParams({start:$('start').value,end:$('end').value}),{headers:{Authorization:'Bearer '+session.access_token},cache:'no-store'});
  const data=await response.json();if(!response.ok)throw new Error(data.error||'Report unavailable.');
  $('period').textContent='Report period: '+data.period.start+' through '+data.period.end+' (inclusive) · '+data.period.timeZone;
  $('productionRefresh').textContent='Last successful data refresh: '+date(data.refresh.production.lastSuccessfulRefresh)+'. '+data.refresh.production.message;
  $('downtimeRefresh').textContent='Last successful data refresh: '+date(data.refresh.downtime.lastSuccessfulRefresh)+'. Latest recorded submission: '+date(data.refresh.downtime.latestSubmission)+'. '+data.refresh.downtime.message;
  rows('production',data.production,['report_date','machine','shift','tons','coil_count']);rows('downtime',data.downtime,['report_date','shift','planned_minutes','unplanned_minutes']);
  $('reports').hidden=false;$('status').textContent='Report retrieved '+date(data.generatedAt)+'. Retrieval time is not a source refresh time.';
 }catch(error){$('status').className='error';$('status').textContent=error.message;}
 finally{$('refresh').disabled=false;}
}
$('filters').addEventListener('submit',event=>{event.preventDefault();load();});
$('signout').addEventListener('click',async()=>{await client.auth.signOut();location.replace('/login.html');});
load();

setInterval(()=>{if(!document.hidden&&!$('refresh').disabled)load();},60000);

const reportTabs=[['Operating overview',null],['Production','newproduction.html'],['Shift Report','newshiftreport.html'],['Shipping','newshipping.html'],['Receiving','newreceiving.html'],['Performance','newperformance.html'],['Records','records.html'],['Customer Summary','newcustomersummary.html'],['Inventory','newinventory.html'],['Bonus Report','newbonusreport.html'],['ISO','newiso.html'],['Alarm Logs','monitor-alarm.html'],['Ad Traffic','web-tracker.html'],['OptiSigns','monitor-optisigns.html']];
for(const [label,path] of reportTabs){const button=document.createElement('button');button.textContent=label;button.setAttribute('aria-selected',String(!path));button.onclick=()=>{for(const peer of $('tabs').children)peer.setAttribute('aria-selected',String(peer===button));$('overview').hidden=!!path;$('reportFrame').hidden=!path;if(path)$('reportFrame').src='/'+path+'?embed=1&viewer=1';};$('tabs').append(button);}
