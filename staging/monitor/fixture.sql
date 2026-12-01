-- Synthetic records only. Never copy production customer/employee data into staging.
create role anon;
create role authenticated;
create role service_role;
create table public.psdata_production_tags (
 id integer, production_day timestamp,processing_start_date date,machine_label text,shift_number integer,tag_tons numeric,
 customer_number text,control_number bigint
);
alter table public.psdata_production_tags enable row level security;
create view public.psdata_production_tags_api with (security_invoker=true) as select * from public.psdata_production_tags;
create table public.pro_shift_report_submissions (
 submission_id bigint,submitted_at timestamptz,report_date date,operator text,shift text,
 planned_downtime_minutes integer,unplanned_downtime_minutes integer,submitted_by_email text,additional_comments text
);
alter table public.pro_shift_report_submissions enable row level security;
insert into psdata_production_tags values
 (1,'2026-11-30 00:00','2026-11-30','RBI',1,20,'PRIVATE-CUSTOMER',987654),
 (2,'2026-11-30 00:00','2026-11-30','RBI',1,10,'PRIVATE-CUSTOMER',987655),
 (3,'2026-11-29 00:00','2026-11-29','1/2',2,50,'PRIVATE-CUSTOMER',987656);
insert into pro_shift_report_submissions values
 (1,'2026-11-30 12:00Z','2026-11-30','PRIVATE-EMPLOYEE','First',5,10,'private@example.invalid','PRIVATE NOTE'),
 (2,'2026-11-30 13:00Z','2026-11-30','PRIVATE-EMPLOYEE','First',7,12,'private@example.invalid','PRIVATE NOTE');
