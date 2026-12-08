alter table public.csp_maintenance_logs
 add column summary_revision integer not null default 0,
 add column summary_edited_at timestamptz,
 add column summary_edited_by uuid,
 add column summary_edited_by_name text;
create table public.csp_maintenance_log_edits (
 id uuid primary key default gen_random_uuid(),
 log_id uuid not null references public.csp_maintenance_logs(id) on delete cascade,
 revision integer not null,
 edited_at timestamptz not null default now(),
 edited_by uuid not null,
 edited_by_name text not null,
 previous_summary jsonb not null,
 updated_summary jsonb not null,
 unique(log_id,revision)
);
alter table public.csp_maintenance_log_edits enable row level security;
revoke all on public.csp_maintenance_log_edits from public,anon,authenticated;
grant select,insert on public.csp_maintenance_log_edits to service_role;
create function public.edit_csp_maintenance_summary(p_id uuid,p_problem text,p_repair text,p_revision integer,p_editor uuid,p_editor_name text)
returns setof public.csp_maintenance_logs language plpgsql security invoker set search_path='' as $$
declare v_before public.csp_maintenance_logs%rowtype; v_after public.csp_maintenance_logs%rowtype;
begin
 if p_problem is null or p_repair is null or length(btrim(p_problem))=0 or length(btrim(p_repair))=0 or length(p_problem)>4000 or length(p_repair)>4000 then
  raise exception 'Enter a problem and repair, up to 4000 characters each.' using errcode='22023';
 end if;
 select * into v_before from public.csp_maintenance_logs where id=p_id and status='complete' and summary is not null for update;
 if not found or v_before.summary_revision<>p_revision then return; end if;
 update public.csp_maintenance_logs set summary=summary||jsonb_build_object('problem',btrim(p_problem),'repair',btrim(p_repair)),summary_revision=summary_revision+1,summary_edited_at=now(),summary_edited_by=p_editor,summary_edited_by_name=p_editor_name
 where id=p_id returning * into v_after;
 insert into public.csp_maintenance_log_edits(log_id,revision,edited_by,edited_by_name,previous_summary,updated_summary)
 values(p_id,v_after.summary_revision,p_editor,p_editor_name,v_before.summary,v_after.summary);
 return next v_after;
end $$;
revoke all on function public.edit_csp_maintenance_summary(uuid,text,text,integer,uuid,text) from public,anon,authenticated;
grant execute on function public.edit_csp_maintenance_summary(uuid,text,text,integer,uuid,text) to service_role;
notify pgrst,'reload schema';
