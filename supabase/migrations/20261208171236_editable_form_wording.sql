create table public.csp_form_wording (
 page_key text primary key,
 wording jsonb not null default '{}'::jsonb check (jsonb_typeof(wording) = 'object'),
 revision integer not null default 1 check (revision > 0),
 updated_at timestamptz not null default now(),
 updated_by uuid not null
);
alter table public.csp_form_wording enable row level security;
revoke all on public.csp_form_wording from anon, authenticated;
grant select, insert, update on public.csp_form_wording to service_role;
create table public.csp_form_wording_history (
 id bigint generated always as identity primary key,
 page_key text not null,
 wording jsonb not null,
 revision integer not null,
 updated_at timestamptz not null,
 updated_by uuid not null
);
alter table public.csp_form_wording_history enable row level security;
revoke all on public.csp_form_wording_history from anon, authenticated;
grant select, insert on public.csp_form_wording_history to service_role;
grant usage on sequence public.csp_form_wording_history_id_seq to service_role;
create function public.audit_csp_form_wording() returns trigger
language plpgsql security invoker set search_path = '' as $$
begin
 insert into public.csp_form_wording_history(page_key,wording,revision,updated_at,updated_by)
 values(new.page_key,new.wording,new.revision,new.updated_at,new.updated_by);
 return new;
end; $$;
revoke all on function public.audit_csp_form_wording() from public, anon, authenticated;
grant execute on function public.audit_csp_form_wording() to service_role;
create trigger csp_form_wording_audit after insert or update on public.csp_form_wording
for each row execute function public.audit_csp_form_wording();
