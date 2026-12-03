create table public.csp_maintenance_logs (
 id uuid primary key default gen_random_uuid(),
 machine_id text not null check(machine_id in ('prosperity-rbi','enterprise-new-line')),
 component_id text not null check(component_id in ('entry','uncoiler','peeler','straightener','pinch','feed','shear','stretcher','stacker','table','safety','power','tracker','dust','control')),
 occurred_at timestamptz not null,
 recording_started_at timestamptz not null,
 created_at timestamptz not null default now(),
 created_by uuid not null,
 author_name text not null,
 audio_path text not null unique,
 mime_type text not null,
 status text not null check(status in ('awaiting_audio','queued','processing','complete','failed')),
 processing_started_at timestamptz,
 processed_at timestamptz,
 transcript text,
 summary jsonb,
 alarm_context jsonb,
 error_message text,
 search_text text generated always as (coalesce(transcript,'')||' '||coalesce(summary::text,'')) stored
);
create index csp_maintenance_logs_browse on public.csp_maintenance_logs(machine_id,component_id,occurred_at desc);
create index csp_maintenance_logs_queue on public.csp_maintenance_logs(status,created_at) where status in ('queued','processing');
alter table public.csp_maintenance_logs enable row level security;
revoke all on public.csp_maintenance_logs from public,anon,authenticated;
grant select,insert,update on public.csp_maintenance_logs to service_role;
insert into storage.buckets(id,name,public,file_size_limit,allowed_mime_types)
values('csp-maintenance-audio','csp-maintenance-audio',false,12582912,array['audio/webm','audio/mp4','audio/ogg','audio/wav','audio/mpeg','audio/x-m4a','video/mp4']);
create view public.csp_maintenance_audio_metadata with (security_invoker=true) as
select name,(metadata->>'size')::bigint as size from storage.objects where bucket_id='csp-maintenance-audio';
revoke all on public.csp_maintenance_audio_metadata from public,anon,authenticated;
grant select on public.csp_maintenance_audio_metadata to service_role;
create function public.claim_csp_maintenance_log() returns setof public.csp_maintenance_logs
language sql security invoker set search_path='' as $$
 with jobs as (select id from public.csp_maintenance_logs where status='queued' or (status='processing' and processing_started_at<now()-interval '10 minutes') order by created_at for update skip locked limit 1)
 update public.csp_maintenance_logs l set status='processing',processing_started_at=now() from jobs where l.id=jobs.id returning l.*;
$$;
revoke all on function public.claim_csp_maintenance_log() from public,anon,authenticated;
grant execute on function public.claim_csp_maintenance_log() to service_role;
create function public.csp_maintenance_alarm_context(p_component text,p_at timestamptz) returns jsonb
language sql stable security invoker set search_path='' set statement_timeout='8s' as $$
with component as (select case p_component
 when 'entry' then 'entry_coil|coil_stage|coil_car' when 'uncoiler' then 'uncoiler'
 when 'peeler' then 'peeler|thread_hg' when 'straightener' then 'straightener'
 when 'pinch' then 'leveler_pinch' when 'feed' then 'roll_feed' when 'shear' then 'prime_shear'
 when 'stretcher' then 'stretcher' when 'stacker' then 'drop_stacker' when 'table' then 'stack_table|rollout'
 when 'safety' then 'services|twinsafe' when 'power' then 'main_power' when 'tracker' then 'time_tracker|data_server'
 when 'dust' then 'dust_collector' when 'control' then 'main_control|start_stop|hmi' else null end rx),
patterns as materialized (
 select alarm_type,plc_tag,message,count(*) records,min(event_timestamp) first_seen,max(event_timestamp) last_seen,
 min(abs(extract(epoch from (event_timestamp-p_at)))) closest_seconds
 from public.rbi_alarm_all,component
 where event_timestamp>=p_at-interval '15 minutes' and event_timestamp<=p_at+interval '15 minutes' and plc_tag ~* component.rx
 group by alarm_type,plc_tag,message
),picked as (select * from patterns order by closest_seconds,records desc,plc_tag,message limit 60)
select jsonb_build_object('available',true,'window_start',p_at-interval '15 minutes','window_end',p_at+interval '15 minutes','matched_at',now(),
 'basis','Same component and a 15-minute window before/after the reported problem time. Timing alone does not establish cause; source clock alignment requires verification.',
 'total_patterns',(select count(*) from patterns),'total_records',coalesce((select sum(records) from patterns),0),'patterns',coalesce((select jsonb_agg(to_jsonb(p)) from picked p),'[]'::jsonb));
$$;
revoke all on function public.csp_maintenance_alarm_context(text,timestamptz) from public,anon,authenticated;
grant execute on function public.csp_maintenance_alarm_context(text,timestamptz) to service_role;
notify pgrst,'reload schema';
