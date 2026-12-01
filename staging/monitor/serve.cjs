// Local staging only. Binds loopback; synthetic data, no production credentials or emails.
const express=require('express'),fs=require('node:fs'),path=require('node:path');
const {PGlite}=require('@electric-sql/pglite');const {register}=require('../../monitoring');
(async()=>{
 const db=new PGlite();await db.exec(fs.readFileSync(path.join(__dirname,'fixture.sql'),'utf8'));
 await db.exec(fs.readFileSync(path.join(__dirname,'../../sql/monitor/operating-monitor.sql'),'utf8'));await db.exec('set role csp_monitor_reader');
 const app=express();
 // Session stub is confined to this standalone loopback test server, never deployed.
 const token=require('crypto').randomBytes(32).toString('hex');
 register(app,{enabled:true,pool:{query:(sql,args)=>db.query(sql,args)},auth:{auth:{getUser:async raw=>raw===token?{data:{user:{id:'synthetic-monitor'}}}:{error:true}}},readRoles:async()=>['operating_monitor']});
 app.get('/auth.js',(_req,res)=>res.type('application/javascript').send(`export const getSupabase=()=>({auth:{signOut:async()=>{}}});export const getPersistentSession=async()=>({access_token:${JSON.stringify(token)}});`));
 app.get(['/','/monitor.html'],(_req,res)=>res.type('html').send(fs.readFileSync(path.join(__dirname,'../../monitor-web/monitor.html'),'utf8').replace('content="https://cap-auth-server.onrender.com"','content=""').replace('<h1>Operating monitor</h1>','<h1>Operating monitor — LOCAL TEST</h1>').replace('</body>','<script>document.getElementById("start").value="2026-11-30";document.getElementById("end").value="2026-11-30";</script></body>')));
 // The browser module defaults to Nov 30 only in this test copy.
 app.get('/monitor.js',(_req,res)=>res.type('application/javascript').send(fs.readFileSync(path.join(__dirname,'../../monitor-web/monitor.js'),'utf8').replace("$('start').value=$('end').value=dateKey;","$('start').value=$('end').value='2026-11-30';")));
 app.listen(4176,'127.0.0.1',()=>console.log('Synthetic staging preview: http://127.0.0.1:4176/monitor.html'));
})();
