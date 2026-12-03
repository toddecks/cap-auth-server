alter table public.csp_maintenance_logs
 add column technician_id uuid,
 add column technician_name text,
 add column photos jsonb not null default '[]'::jsonb check(jsonb_typeof(photos)='array' and jsonb_array_length(photos)<=3),
 add column photo_count integer generated always as (jsonb_array_length(photos)) stored;
insert into storage.buckets(id,name,public,file_size_limit,allowed_mime_types)
 values('csp-maintenance-photos','csp-maintenance-photos',false,5242880,array['image/jpeg','image/png','image/webp']);
create view public.csp_maintenance_photo_metadata with (security_invoker=true) as
 select name,(metadata->>'size')::bigint as size from storage.objects where bucket_id='csp-maintenance-photos';
revoke all on public.csp_maintenance_photo_metadata from public,anon,authenticated;
grant select on public.csp_maintenance_photo_metadata to service_role;
notify pgrst,'reload schema';
