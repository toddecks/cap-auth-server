create extension if not exists pg_cron with schema pg_catalog;
grant usage on schema cron to postgres;
grant all privileges on all tables in schema cron to postgres;
create or replace function public.sad_v2_alarm_review(p_end timestamptz default now()) returns jsonb
language plpgsql stable security invoker set search_path='' set statement_timeout='90s' as $$
declare result jsonb;
begin
 -- Preserve historical/exact-end calls. Current requests read the ready snapshot.
 if p_end>=clock_timestamp()-interval '2 minutes' and p_end<=clock_timestamp()+interval '1 minute' then
  select payload into result from public.sad_v2_review_cache
  where id=true and refreshed_at>=clock_timestamp()-interval '15 minutes'
    and (payload->>'end')::timestamptz<=p_end;
  if result is not null then return result; end if;
 end if;
 return public.sad_v2_alarm_review_build(p_end);
end $$;
revoke all on function public.sad_v2_alarm_review(timestamptz) from public,anon,authenticated;
grant execute on function public.sad_v2_alarm_review(timestamptz) to service_role;
select cron.schedule('sad2-refresh-review-cache','*/5 * * * *','select public.sad_v2_refresh_review_cache();');
notify pgrst,'reload schema';
