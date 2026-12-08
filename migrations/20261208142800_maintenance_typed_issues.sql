alter table public.csp_maintenance_logs add column notes text not null default '' check (char_length(notes)<=10000);
alter table public.csp_maintenance_logs alter column audio_path drop not null, alter column mime_type drop not null;
alter table public.csp_maintenance_logs add constraint maintenance_content_required check (audio_path is not null or length(btrim(notes))>0);
alter table public.csp_maintenance_logs alter column search_text set expression as (coalesce(notes,'')||' '||coalesce(transcript,'')||' '||coalesce(summary::text,''));
notify pgrst,'reload schema';
