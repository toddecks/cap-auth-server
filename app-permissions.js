"use strict";
// App administrators never become system administrators.
const definitions = [
[101,'users_view'],[102,'users_admin'],[103,'bi_view'],[104,'bi_admin'],[105,'hub_admin'],
[106,'forms_view'],[107,'forms_admin'],[108,'tv_view'],[109,'tv_admin'],[110,'documents_view'],[111,'documents_admin'],
[112,'shipping_admin'],[113,'work_order_admin'],[114,'quote_admin'],[115,'pickem_admin'],
[116,'maintenance_view'],[117,'maintenance_admin'],[118,'maintenance_edit'],[119,'maintenance_sad'],[120,'app_permissions_set']
].map(([id,name])=>({id,name}));
const reports=['production','shipping_overview','shipping_performance','receiving','customer_summary','inventory','bonus_report','iso','alarm_logs','ai_assistant','website_leads','todd_requests','live','finance','shipping'];
const catalog={
users:{view:['users_view','users_admin','hr_admin'],admin:['users_admin','hr_admin']},
bi:{view:['bi_view','bi_admin',...reports,'operating_monitor'],admin:['bi_admin']},
hub:{view:['hub','hub_admin'],admin:['hub_admin']},
hr:{view:['employee','hr_admin'],admin:['hr_admin']},
forms:{view:['forms_view','forms_admin','shift_reports'],admin:['forms_admin'],legacy:true},
tv:{view:['tv_view','tv_admin'],admin:['tv_admin'],legacy:true},
documents:{view:['documents_view','documents_admin'],admin:['documents_admin'],legacy:true},
shipping:{view:['shipping_app','shipping_admin','shipping_overview','shipping_performance'],admin:['shipping_admin']},
workOrder:{view:['work_order_pricing','work_order_admin'],admin:['work_order_admin']},
quote:{view:['quote_calculator','quote_admin'],admin:['quote_admin']},
pickem:{view:['pickem','pickem_admin'],admin:['pickem_admin']},
maintenance:{view:['maintenance_view','maintenance','maintenance_admin','maintenance_edit','maintenance_sad','alarm_logs'],admin:['maintenance_admin']}
};
function access(key,roles){const app=catalog[key];if(!app)return{view:false,admin:false};if(roles.includes('operating_monitor'))return{view:key==='bi',admin:false};const admin=roles.includes('admin')||app.admin.some(r=>roles.includes(r));return{admin,view:admin||app.view.some(r=>roles.includes(r))||!!(app.legacy&&!roles.includes('app_permissions_set'))};}
function all(roles){return Object.fromEntries(Object.keys(catalog).map(key=>[key,access(key,roles)]));}
function scopedRoles(roles,path){const result=new Set(roles);if(roles.includes('bi_admin')&&(/bi-reports/.test(path)||/^\/api\/(bi-records|order-entry-performance|ai-chart|ai-analyze|shift-report|website|expansion|web-visits)/.test(path)))reports.forEach(r=>result.add(r));return [...result];}
const dependencies={102:101,104:103,105:27,107:106,109:108,111:110,112:25,113:18,114:17,115:24,117:116,118:116,119:116,23:20};
function provision(ids){if(ids.includes(26))return require('./monitoring').provisionRoleIds(ids);const base=ids.includes(120)?ids:require('./monitoring').provisionRoleIds(ids);return [...new Set([...base,...base.filter(id=>dependencies[id]).map(id=>dependencies[id])])];}
module.exports={definitions,reports,catalog,access,all,scopedRoles,provision};
