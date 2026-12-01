'use strict';
const MONITOR_ROLE = 'operating_monitor';
const MONITOR_ROLE_ID = 26;
// Monitoring identities must not inherit the normal employee role or other apps.
function provisionRoleIds(ids) {
  const unique = [...new Set(ids.map(Number))];
  if (!unique.includes(MONITOR_ROLE_ID)) return [...new Set([...unique,20])];
  if (unique.some(id => ![20,MONITOR_ROLE_ID].includes(id))) {
    throw Object.assign(new Error('Monitoring accounts cannot have other roles. Use a separate account for broader access.'),{statusCode:400});
  }
  return [MONITOR_ROLE_ID];
}
function validPeriod(query) {
  if (Object.keys(query).some(key => !['start','end'].includes(key))) return null;
  const {start,end}=query;
  if (![start,end].every(v=>typeof v==='string'&&/^\d{4}-\d{2}-\d{2}$/.test(v)&&Number.isFinite(Date.parse(v+'T00:00:00Z'))&&new Date(v+'T00:00:00Z').toISOString().slice(0,10)===v)) return null;
  const days=(Date.parse(end)-Date.parse(start))/86400000;
  return days>=0&&days<=30 ? {start,end}:null;
}
function register(app,{auth,readRoles,pool,readReport,enabled=false}) {
  app.use('/api/monitor',async(req,res,next)=>{
    res.set('Cache-Control','private, no-store');
    if (!enabled) return res.status(404).json({error:'Monitoring is not enabled.'});
    const token=String(req.headers.authorization||'').match(/^Bearer\s+(.+)$/i)?.[1];
    if (!token) return res.status(401).json({error:'BI sign-in is required.'});
    try {
      const {data,error}=await auth.auth.getUser(token);
      if(error||!data?.user?.id) return res.status(401).json({error:'Please sign in again.'});
      // Live role reads on EVERY request: revocation does not wait for JWT expiry.
      const roles=await readRoles(data.user.id);
      if (!roles.includes(MONITOR_ROLE)&&!roles.includes('admin')) return res.status(403).json({error:'Monitoring access is required.'});
      if(req.method!=='GET')return res.status(403).json({error:'Monitoring is read-only.'});
      req.monitorUser=data.user;
      next();
    }catch {return res.status(503).json({error:'Unable to verify monitoring access.'});}
  });
  app.get('/api/monitor/operating',async(req,res)=>{
    const period=validPeriod(req.query);
    if(!period)return res.status(400).json({error:'Choose a valid date range of at most 31 days. No other filters are accepted.'});
    if(!pool&&!readReport)return res.status(503).json({error:'Monitoring data is not configured.'});
    try{
      const report=readReport?await readReport(period):(await pool.query('select csp_monitor.operating_report($1::date,$2::date) as report',[period.start,period.end])).rows[0].report;
      return res.json(report);
    }catch{return res.status(503).json({error:'Report unavailable; do not interpret missing data as zero.'});}
  });
  app.use('/api/monitor',(_req,res)=>res.status(403).json({error:'Report is outside the approved monitoring scope.'}));
}
function revokeHandler(auth){return async(req,res)=>{
  // Keep the identity; delete only the dedicated permission. No new employee role.
  try{
    const {error}=await auth.from('user_roles').delete().eq('user_id',req.params.id).eq('role_id',MONITOR_ROLE_ID);
    if(error)throw error;
    return res.json({success:true,monitoringAccess:false});
  }catch{return res.status(503).json({error:'Monitoring access could not be revoked. Please retry.'});}
};}
function createPool(connectionString){
  if(!connectionString)return null;
  const {Pool}=require('pg');
  // This URL must use ONLY the dedicated csp_monitor_reader DB login, never postgres/service_role.
  const user=decodeURIComponent(new URL(connectionString).username).split('.')[0];
  if(user!=='csp_monitor_reader')throw new Error('Monitoring requires the dedicated read-only database login.');
  return new Pool({connectionString,max:2,connectionTimeoutMillis:5000,idleTimeoutMillis:10000,statement_timeout:10000,ssl:{rejectUnauthorized:true}});
}
module.exports={revokeHandler,register,provisionRoleIds,validPeriod,createPool,MONITOR_ROLE,MONITOR_ROLE_ID};
