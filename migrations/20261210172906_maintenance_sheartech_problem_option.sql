alter table public.csp_maintenance_logs drop constraint csp_maintenance_logs_component_id_check;
alter table public.csp_maintenance_logs add constraint csp_maintenance_logs_component_id_check
 check(component_id in ('entry','uncoiler','peeler','straightener','pinch','feed','shear','stretcher','stacker','table','safety','power','tracker','dust','control','sheartech'));
