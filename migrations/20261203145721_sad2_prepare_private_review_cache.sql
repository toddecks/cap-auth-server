create table public.sad_v2_review_cache (
 id boolean primary key default true check(id),
 payload jsonb not null,
 refreshed_at timestamptz not null
);
alter table public.sad_v2_review_cache enable row level security;
revoke all on public.sad_v2_review_cache from public,anon,authenticated;
grant select,insert,update on public.sad_v2_review_cache to service_role;
create or replace function public.sad_v2_alarm_review_build(p_end timestamptz default now()) returns jsonb
language sql stable security invoker set search_path='' set statement_timeout='90s' as $$
with base as materialized (
 select alarm_type,plc_tag,message,event_timestamp,
 (event_timestamp at time zone 'America/New_York')::date as day
 from public.rbi_alarm_all where event_timestamp>=p_end-interval '60 days' and event_timestamp<p_end
), patterns as (
 select alarm_type,plc_tag,message,min(event_timestamp) first_seen,max(event_timestamp) last_seen,
 count(*) filter(where event_timestamp>=p_end-interval '1 day') n1,
 count(*) filter(where event_timestamp>=p_end-interval '2 days' and event_timestamp<p_end-interval '1 day') p1,
 count(*) filter(where event_timestamp>=p_end-interval '7 days') n7,
 count(*) filter(where event_timestamp>=p_end-interval '14 days' and event_timestamp<p_end-interval '7 days') p7,
 count(*) filter(where event_timestamp>=p_end-interval '30 days') n30,
 count(*) filter(where event_timestamp<p_end-interval '30 days') p30
 from base group by 1,2,3
), daily as (
 select alarm_type,plc_tag,message,day,count(*) n from base group by 1,2,3,4
)
select jsonb_build_object('end',p_end,'first', (select min(event_timestamp) from base),'latest',(select max(event_timestamp) from base),
 'patterns',coalesce((select jsonb_agg(to_jsonb(p)) from patterns p),'[]'::jsonb),
 'daily',coalesce((select jsonb_agg(to_jsonb(d)) from daily d),'[]'::jsonb));
$$;

revoke all on function public.sad_v2_alarm_review_build(timestamptz) from public,anon,authenticated;
grant execute on function public.sad_v2_alarm_review_build(timestamptz) to service_role;
create or replace function public.sad_v2_refresh_review_cache() returns timestamptz
language plpgsql security invoker set search_path='' set statement_timeout='90s' as $$
declare result jsonb; stamp timestamptz;
begin
 if not pg_try_advisory_xact_lock(781263040) then return null; end if;
 result:=public.sad_v2_alarm_review_build(clock_timestamp());
 stamp:=clock_timestamp();
 insert into public.sad_v2_review_cache(id,payload,refreshed_at) values(true,result,stamp)
 on conflict(id) do update set payload=excluded.payload,refreshed_at=excluded.refreshed_at;
 return stamp;
end $$;
revoke all on function public.sad_v2_refresh_review_cache() from public,anon,authenticated;
grant execute on function public.sad_v2_refresh_review_cache() to service_role;
