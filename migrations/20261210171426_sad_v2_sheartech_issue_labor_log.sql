create table public.sad_v2_sheartech_logs (
 id uuid primary key,
 work_date date not null check(work_date >= date '2000-01-01'),
 technician text not null check(length(btrim(technician)) between 1 and 160),
 issue text not null check(length(btrim(issue)) between 1 and 5000),
 work_performed text not null default '' check(length(work_performed)<=5000),
 labor_hours numeric(5,2) not null check(labor_hours between 0 and 24),
 status text not null default 'open' check(status in ('open','in_progress','resolved')),
 created_by uuid not null,
 created_by_name text not null,
 created_at timestamptz not null default now(),
 revision integer not null default 0 check(revision>=0),
 updated_by uuid,
 updated_by_name text,
 updated_at timestamptz
);
create index sad_v2_sheartech_work_date on public.sad_v2_sheartech_logs(work_date desc,created_at desc,id);
alter table public.sad_v2_sheartech_logs enable row level security;
revoke all on public.sad_v2_sheartech_logs from public,anon,authenticated;
grant select,insert,update on public.sad_v2_sheartech_logs to service_role;
create table public.sad_v2_sheartech_log_edits (
 id bigint generated always as identity primary key,
 log_id uuid not null references public.sad_v2_sheartech_logs(id),
 changed_by uuid not null,
 changed_by_name text not null,
 changed_at timestamptz not null default now(),
 before_record jsonb not null,
 after_record jsonb not null
);
alter table public.sad_v2_sheartech_log_edits enable row level security;
revoke all on public.sad_v2_sheartech_log_edits from public,anon,authenticated;
grant select,insert on public.sad_v2_sheartech_log_edits to service_role;
grant usage,select on sequence public.sad_v2_sheartech_log_edits_id_seq to service_role;
create function public.audit_sad_v2_sheartech_edit() returns trigger language plpgsql security invoker set search_path='' as $$
begin
 if new.revision<>old.revision+1 or new.updated_by is null or new.updated_by_name is null then raise exception 'A revision and editor are required'; end if;
 insert into public.sad_v2_sheartech_log_edits(log_id,changed_by,changed_by_name,before_record,after_record)
 values(new.id,new.updated_by,new.updated_by_name,to_jsonb(old),to_jsonb(new));
 return new;
end $$;
revoke all on function public.audit_sad_v2_sheartech_edit() from public,anon,authenticated;
grant execute on function public.audit_sad_v2_sheartech_edit() to service_role;
create trigger sad_v2_sheartech_edit_audit after update on public.sad_v2_sheartech_logs for each row execute function public.audit_sad_v2_sheartech_edit();
create function public.sad_v2_sheartech_history(p_start date,p_end date,p_offset integer default 0) returns jsonb
language sql stable security invoker set search_path='' as $$
 with filtered as materialized (
  select * from public.sad_v2_sheartech_logs where work_date between p_start and p_end
 ), page as (select * from filtered order by work_date desc,created_at desc,id offset greatest(0,p_offset) limit 50)
 select jsonb_build_object('rows',coalesce((select jsonb_agg(to_jsonb(page)) from page),'[]'::jsonb),
 'totals',jsonb_build_object('entries',(select count(*) from filtered),'hours',coalesce((select sum(labor_hours) from filtered),0),
 'open',(select count(*) from filtered where status<>'resolved')));
$$;
revoke all on function public.sad_v2_sheartech_history(date,date,integer) from public,anon,authenticated;
grant execute on function public.sad_v2_sheartech_history(date,date,integer) to service_role;
