alter table public.csp_custom_forms add column draft_link_name text, add column published_link_name text;
alter table public.csp_custom_form_history add column link_name text, add column published_link_name text;
create table public.csp_custom_form_links (
 link_name text primary key check (link_name ~ '^[a-z0-9]+(-[a-z0-9]+)*$' and length(link_name) between 3 and 80),
 form_id uuid not null references public.csp_custom_forms(id),
 live boolean not null default false
);
create index csp_custom_form_links_form on public.csp_custom_form_links(form_id);
alter table public.csp_custom_form_links enable row level security;
revoke all on public.csp_custom_form_links from public,anon,authenticated;
grant select,insert,update on public.csp_custom_form_links to service_role;
create or replace function public.audit_csp_custom_form() returns trigger language plpgsql security invoker set search_path='' as $$
begin
 insert into public.csp_custom_form_history(form_id,draft,published,revision,updated_by,updated_at,link_name,published_link_name)
 values(new.id,new.draft,new.published,new.revision,new.updated_by,new.updated_at,new.draft_link_name,new.published_link_name);
 return new;
end;$$;
create function public.save_csp_custom_form_with_link(p_id uuid,p_form jsonb,p_revision integer,p_action text,p_actor uuid,p_link_name text)
returns table(id uuid,revision integer,published_revision integer,link_name text,published_link_name text)
language plpgsql security invoker set search_path='' as $$
declare existing public.csp_custom_forms%rowtype; reserved text;
begin
 if p_link_name is null or p_link_name !~ '^[a-z0-9]+(-[a-z0-9]+)*$' or length(p_link_name) not between 3 and 80 then raise exception 'Invalid link name' using errcode='22023'; end if;
 if p_revision is null or p_revision<0 or p_action not in ('save','publish','unpublish') or p_actor is null then raise exception 'Invalid save request' using errcode='22023'; end if;
 select f.* into existing from public.csp_custom_forms f where f.id=p_id for update;
 if found then
  if existing.revision<>p_revision then raise exception 'Form revision changed' using errcode='40001'; end if;
  update public.csp_custom_forms f set draft=p_form,revision=p_revision+1,updated_by=p_actor,updated_at=now(),draft_link_name=p_link_name,
   published=case when p_action='publish' then p_form when p_action='unpublish' then null else f.published end,
   published_revision=case when p_action='publish' then p_revision+1 when p_action='unpublish' then null else f.published_revision end,
   published_link_name=case when p_action='publish' then p_link_name when p_action='unpublish' then null else f.published_link_name end
   where f.id=p_id;
 else
  if p_revision<>0 then raise exception 'Form revision changed' using errcode='40001'; end if;
  insert into public.csp_custom_forms(id,draft,revision,created_by,updated_by,draft_link_name,published,published_revision,published_link_name)
  values(p_id,p_form,1,p_actor,p_actor,p_link_name,case when p_action='publish' then p_form else null end,case when p_action='publish' then 1 else null end,case when p_action='publish' then p_link_name else null end);
 end if;
 insert into public.csp_custom_form_links as links(link_name,form_id,live) values(p_link_name,p_id,p_action='publish')
 on conflict on constraint csp_custom_form_links_pkey do update set live=links.live or excluded.live where links.form_id=excluded.form_id
 returning links.link_name into reserved;
 if reserved is null then raise exception 'Link name already belongs to another form' using errcode='23505'; end if;
 return query select f.id,f.revision,f.published_revision,f.draft_link_name,f.published_link_name from public.csp_custom_forms f where f.id=p_id;
end;$$;
revoke all on function public.save_csp_custom_form_with_link(uuid,jsonb,integer,text,uuid,text) from public,anon,authenticated;
grant execute on function public.save_csp_custom_form_with_link(uuid,jsonb,integer,text,uuid,text) to service_role;
