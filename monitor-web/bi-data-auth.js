// Route restricted raw BI data through server-side authentication and report-role checks.
// No user password or server secret is stored here. Supabase session stays on the BI origin.
(()=>{
 const original=window.fetch.bind(window);
 const api='https://cap-auth-server-1.onrender.com';
 const protectedTables=new Set(['psdata_loads','psdata_loads_api','psdata_production_tags','psdata_production_tags_api','psdata_iso_complaints','psdata_appt_in','psdata_cust_inv','psdata_cust_inv_active_api','v_iso_complaints','v_production_bonus_metrics','v_production_bonus','v_bonus_calendar_machine_v1','v_bonus_calendar_rbi_v1','v_shift_cycle_machine_v2','psdata_production_records','psdata_active_setups','inbound_weight_variance_api']);
 // Install synchronously, then load the existing BI auth module with the unmodified fetch.
 const auth=import('/auth.js');
 window.fetch=async(input,init={})=>{
  const request=input instanceof Request?input:null;
  const url=new URL(request?request.url:input,location.href);
  const table=url.pathname.match(/^\/rest\/v1\/([A-Za-z_][A-Za-z0-9_]*)$/)?.[1];
  const business=url.origin==='https://wtjrucerrbzwxnwhqgma.supabase.co'&&protectedTables.has(table);
  const chart=['https://cap-auth-server.onrender.com',api,location.origin].includes(url.origin)&&url.pathname==='/api/chart-data';
  const privateApi=url.origin===api&&/^\/api\/(bi-data\/|alarm-feed$|inventory\/current$|iso\/)/.test(url.pathname);
  if(!business&&!chart&&!privateApi)return original(input,init);
  const session=await (await auth).getPersistentSession();
  if(!session?.access_token)return new Response(JSON.stringify({error:'Please sign in to BI again.'}),{status:401,headers:{'Content-Type':'application/json'}});
  const method=String(init.method||request?.method||'GET').toUpperCase();
  if(business&&!['GET','HEAD'].includes(method))return new Response(JSON.stringify({error:'Report data is read-only.'}),{status:403,headers:{'Content-Type':'application/json'}});
  const headers=new Headers(init.headers||request?.headers);headers.delete('apikey');headers.set('Authorization','Bearer '+session.access_token);
  if(business){const target=new URL('/api/bi-data/'+table,api);target.search=url.search;return original(target,{...init,method,headers,signal:init.signal||request?.signal,cache:'no-store'});}
  return original(input,{...init,headers,cache:'no-store'});
 };
})();

(async()=>{const auth=await import('/auth.js');const session=await auth.getPersistentSession();if(!session)return;const roles=await auth.loadRoles(session.user.id);if(!roles.includes('operating_monitor')||roles.includes('admin'))return;document.documentElement.classList.add('monitor-readonly');const forbidden=/\b(export|download|print|save|edit|delete|create|send|connect|sync|settings|manage users|ask ai|ai assistant)\b/i;function clean(){for(const el of document.querySelectorAll('button,a,input[type="submit"]'))if(forbidden.test((el.textContent||el.value||'')+' '+(el.getAttribute('aria-label')||''))){el.hidden=true;el.style.setProperty('display','none','important');el.setAttribute('aria-hidden','true');}}clean();new MutationObserver(clean).observe(document.body,{childList:true,subtree:true});document.addEventListener('click',event=>{const el=event.target.closest('button,a,input[type="submit"]');if(el&&forbidden.test((el.textContent||el.value||'')+' '+(el.getAttribute('aria-label')||''))){event.preventDefault();event.stopImmediatePropagation();}},true);})();
