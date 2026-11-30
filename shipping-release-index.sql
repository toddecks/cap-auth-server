-- Candidate search only. Existing release/date/letter/slash matching remains authoritative.
create extension if not exists pg_trgm with schema extensions;
create index if not exists psdata_loads_release_digits_trgm_idx on public.psdata_loads
using gin ((regexp_replace(coalesce(po_rel,''),'[^0-9]','','g')) extensions.gin_trgm_ops);
create or replace function public.shipping_release_candidates(release_input text)
returns setof public.psdata_loads_api
language sql stable security invoker
set search_path = ''
as $function$
 select a.* from public.psdata_loads_api a
 where length(regexp_replace(coalesce(release_input,''),'[^0-9]','','g')) >= 4
 and (
  regexp_replace(coalesce(a."poRel",''),'[^0-9]','','g') like '%' || regexp_replace(release_input,'[^0-9]','','g') || '%'
  or (release_input ~ '^[0-9]{6,12}$' and regexp_replace(coalesce(a."poRel",''),'[^0-9]','','g') like '%' || right(release_input,3) || '%')
 );
$function$;
revoke all on function public.shipping_release_candidates(text) from public, anon, authenticated;
grant execute on function public.shipping_release_candidates(text) to service_role;
-- Use a custom plan for each release so PostgREST's prepared statements retain index use.
create or replace function public.shipping_release_candidates(release_input text)
returns setof public.psdata_loads_api language plpgsql stable security invoker set search_path = ''
as $function$
declare
 digits text := regexp_replace(coalesce(release_input,''),'[^0-9]','','g');
 base_query text := 'select a.* from public.psdata_loads_api a where regexp_replace(coalesce(a."poRel",''''),''[^0-9]'','''',''g'') like $1';
begin
 if length(digits)<4 then return; end if;
 if release_input ~ '^[0-9]{6,12}$' then
  return query execute base_query || ' or regexp_replace(coalesce(a."poRel",''''),''[^0-9]'','''',''g'') like $2'
  using '%'||digits||'%', '%'||right(digits,3)||'%';
 else
  return query execute base_query using '%'||digits||'%';
 end if;
end;
$function$;
revoke all on function public.shipping_release_candidates(text) from public, anon, authenticated;
grant execute on function public.shipping_release_candidates(text) to service_role;
