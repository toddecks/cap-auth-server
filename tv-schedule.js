(function(root){
 const weekdays=['Sun','Mon','Tue','Wed','Thu','Fri','Sat'];
 const formatter=new Intl.DateTimeFormat('en-US',{timeZone:'America/New_York',year:'numeric',month:'2-digit',day:'2-digit',weekday:'short',hour:'2-digit',minute:'2-digit',hourCycle:'h23'});
 function localParts(now){const p={};for(const v of formatter.formatToParts(new Date(now)))if(v.type!=='literal')p[v.type]=v.value;return{date:p.year+'-'+p.month+'-'+p.day,day:weekdays.indexOf(p.weekday),time:(p.hour==='24'?'00':p.hour)+':'+p.minute};}
 function active(schedule,now){const s=schedule||{},p=localParts(now);let date=p.date,day=p.day;const start=s.dailyStart||'00:00',end=s.dailyEnd||'24:00';
  if(end<start){if(p.time>=start){}else if(p.time<end){date=new Date(Date.parse(p.date+'T12:00:00Z')-86400000).toISOString().slice(0,10);day=(day+6)%7;}else return false;}
  else if(p.time<start||p.time>=end)return false;
  if(s.startsOn&&date<s.startsOn||s.endsOn&&date>s.endsOn)return false;
  return(s.weekdays||[0,1,2,3,4,5,6]).includes(day);
 }
 const api={active,localParts};if(typeof module!=='undefined'&&module.exports)module.exports=api;else root.CSP_TV_SCHEDULE=api;
})(typeof globalThis!=='undefined'?globalThis:this);
