-- STAGING DRAFT ONLY. Run as migration owner after review. No credentials here.
-- Do not grant either role to anon, authenticated, service_role, or application users.
begin;
create role csp_monitor_owner nologin noinherit nosuperuser nobypassrls;
grant csp_monitor_owner to current_user;
create role csp_monitor_reader nologin noinherit nosuperuser nobypassrls;
create schema csp_monitor authorization csp_monitor_owner;
revoke all on schema csp_monitor from public,anon,authenticated;
grant usage on schema csp_monitor to csp_monitor_reader;
grant usage on schema public to csp_monitor_owner;
grant select on public.psdata_production_tags_api, public.psdata_production_tags to csp_monitor_owner;
grant select on public.pro_shift_report_submissions to csp_monitor_owner;
create policy monitor_aggregate_production on public.psdata_production_tags for select to csp_monitor_owner using (true);
create policy monitor_aggregate_downtime on public.pro_shift_report_submissions for select to csp_monitor_owner using (true);
-- The reader cannot select source records. Only this fixed aggregate function is callable.
-- SECURITY DEFINER is intentional: owner has SELECT only; output never includes raw records.
create function csp_monitor.operating_report(p_start date,p_end date) returns jsonb
language plpgsql stable security definer set search_path='' as $$
declare production jsonb; downtime jsonb; latest_submission timestamptz;
begin
 if p_start is null or p_end is null or p_end<p_start or p_end-p_start>30 then
  raise exception 'Invalid report period' using errcode='22023';
 end if;
 select coalesce(jsonb_agg(to_jsonb(g) order by g.report_date,g.machine,g.shift),'[]'::jsonb) into production from (
  select coalesce(production_day::date,processing_start_date) as report_date,
   case when machine_label in ('RBI','1/2','1') then machine_label else 'Other / unassigned' end as machine,
   case when shift_number in (1,2,3) then shift_number::text else 'Unassigned' end as shift,
   sum(tag_tons) as tons,count(*) as coil_count
  from public.psdata_production_tags_api
  where coalesce(production_day::date,processing_start_date) between p_start and p_end
  group by 1,2,3
 )g;
 with latest as (
  select distinct on (report_date,lower(btrim(shift)),lower(btrim(operator)))
   report_date,shift,planned_downtime_minutes,unplanned_downtime_minutes,submitted_at
  from public.pro_shift_report_submissions
  where report_date between p_start and p_end and coalesce(btrim(operator),'')<>'' and operator !~* '\mtest\M'
  order by report_date,lower(btrim(shift)),lower(btrim(operator)),submitted_at desc,submission_id desc
 ), grouped as (
  select report_date,
   case when lower(shift) in ('1','first','1st','1st shift') then '1'
        when lower(shift) in ('2','second','2nd','2nd shift') then '2'
        when lower(shift) in ('3','third','3rd','3rd shift') then '3' else 'Unassigned' end as shift,
   sum(planned_downtime_minutes) as planned_minutes,sum(unplanned_downtime_minutes) as unplanned_minutes
  from latest group by 1,2
 )select coalesce(jsonb_agg(to_jsonb(grouped) order by report_date,shift),'[]'::jsonb) into downtime from grouped;
 select max(submitted_at) into latest_submission from public.pro_shift_report_submissions;
 return jsonb_build_object(
  'period',jsonb_build_object('start',p_start,'end',p_end,'endInclusive',true,'timeZone','America/New_York','basis','Production uses the existing production_day; downtime uses report_date.'),
  'production',production,'downtime',downtime,
  'refresh',jsonb_build_object(
   'production',jsonb_build_object('lastSuccessfulRefresh',null,'status','unknown','message','Production import success is not recorded in an available refresh ledger. Freshness cannot be confirmed.'),
   'downtime',jsonb_build_object('lastSuccessfulRefresh',null,'latestSubmission',latest_submission,'status','manual submissions','message','Latest submission is not a successful import timestamp. Downtime is aggregated by shift; machine is not tracked in this source.')),
  'generatedAt',current_timestamp);
end $$;
alter function csp_monitor.operating_report(date,date) owner to csp_monitor_owner;
revoke all on function csp_monitor.operating_report(date,date) from public,anon,authenticated;
grant execute on function csp_monitor.operating_report(date,date) to csp_monitor_reader;
alter default privileges for role csp_monitor_owner in schema csp_monitor revoke execute on functions from public;
grant usage on schema csp_monitor to service_role;
grant execute on function csp_monitor.operating_report(date,date) to service_role;
create function public.get_operating_monitor_report(p_start date,p_end date) returns jsonb
language sql stable security invoker set search_path='' as $$
 select csp_monitor.operating_report(p_start,p_end);
$$;
revoke all on function public.get_operating_monitor_report(date,date) from public,anon,authenticated;
grant execute on function public.get_operating_monitor_report(date,date) to service_role;
commit;
-- After production approval only: securely enable LOGIN/set a generated password through the
-- database administration interface; save its connection URL in the host's secret environment.
-- Never paste passwords into this file or a command history.
