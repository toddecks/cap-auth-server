create table public.csp_custom_forms (
 id uuid primary key,
 draft jsonb not null check(jsonb_typeof(draft)='object'),
 published jsonb check(published is null or jsonb_typeof(published)='object'),
 revision integer not null default 1 check(revision>0),
 published_revision integer,
 created_by uuid not null,
 updated_by uuid not null,
 created_at timestamptz not null default now(),
 updated_at timestamptz not null default now()
);
create table public.csp_custom_form_responses (
 id uuid primary key,
 form_id uuid not null references public.csp_custom_forms(id),
 submission_token uuid not null,
 submitted_by uuid not null,
 submitted_by_email text not null,
 submitted_at timestamptz not null default now(),
 schema_revision integer not null,
 schema_snapshot jsonb not null,
 answers jsonb not null check(jsonb_typeof(answers)='object'),
 unique(form_id,submission_token)
);
create index csp_custom_form_responses_form_date on public.csp_custom_form_responses(form_id,submitted_at desc);
create table public.csp_custom_form_history (
 id bigint generated always as identity primary key,
 form_id uuid not null,
 draft jsonb not null,
 published jsonb,
 revision integer not null,
 updated_by uuid not null,
 updated_at timestamptz not null
);
alter table public.csp_custom_forms enable row level security;
alter table public.csp_custom_form_responses enable row level security;
alter table public.csp_custom_form_history enable row level security;
revoke all on public.csp_custom_forms,public.csp_custom_form_responses,public.csp_custom_form_history from anon,authenticated;
grant select,insert,update on public.csp_custom_forms to service_role;
grant select,insert on public.csp_custom_form_responses,public.csp_custom_form_history to service_role;
grant usage on sequence public.csp_custom_form_history_id_seq to service_role;
create function public.audit_csp_custom_form() returns trigger language plpgsql security invoker set search_path='' as $$
begin
 insert into public.csp_custom_form_history(form_id,draft,published,revision,updated_by,updated_at)
 values(new.id,new.draft,new.published,new.revision,new.updated_by,new.updated_at);
 return new;
end;$$;
revoke all on function public.audit_csp_custom_form() from public,anon,authenticated;
grant execute on function public.audit_csp_custom_form() to service_role;
create trigger csp_custom_form_audit after insert or update on public.csp_custom_forms for each row execute function public.audit_csp_custom_form();
insert into storage.buckets(id,name,public,file_size_limit,allowed_mime_types)
values('csp-form-images','csp-form-images',false,5242880,array['image/jpeg','image/png','image/webp']) on conflict(id) do nothing;
