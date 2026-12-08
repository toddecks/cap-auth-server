alter table public.csp_custom_form_responses
 add column notification_user_id uuid,
 add column notification_email text,
 add column notification_state text not null default 'none' check(notification_state in ('none','pending','sent','failed')),
 add column notification_attempts integer not null default 0,
 add column notification_next_attempt_at timestamptz not null default now(),
 add column notification_locked_until timestamptz,
 add column notification_started_at timestamptz,
 add column notification_sent_at timestamptz,
 add column notification_provider_id text,
 add column notification_last_error text;
create index csp_custom_form_notification_pending on public.csp_custom_form_responses(notification_next_attempt_at) where notification_state='pending';
grant update(notification_email,notification_state,notification_attempts,notification_next_attempt_at,notification_locked_until,notification_started_at,notification_sent_at,notification_provider_id,notification_last_error) on public.csp_custom_form_responses to service_role;
create function public.claim_csp_custom_form_notifications() returns setof public.csp_custom_form_responses
language sql security invoker set search_path='' as $$
 with pending as (
  select r.id from public.csp_custom_form_responses r
  where r.notification_state='pending' and r.notification_attempts<6 and r.notification_next_attempt_at<=now()
   and (r.notification_locked_until is null or r.notification_locked_until<now())
  order by r.notification_next_attempt_at,r.id for update skip locked limit 10
 )
 update public.csp_custom_form_responses r set notification_locked_until=now()+interval '5 minutes',
  notification_attempts=r.notification_attempts+1,notification_started_at=coalesce(r.notification_started_at,now())
 from pending p where r.id=p.id returning r.*;
$$;
revoke all on function public.claim_csp_custom_form_notifications() from public,anon,authenticated;
grant execute on function public.claim_csp_custom_form_notifications() to service_role;
