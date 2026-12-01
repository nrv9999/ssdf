-- SSDF Framework Installer
-- Apply in order to install the complete framework

\echo Installing schema ssdf...
\i schema_ssdf/01_schema.sql

\echo Installing types...
\i schema_ssdf/01_types/01_point.sql
\i schema_ssdf/01_types/02_exec_status.sql

\echo Installing tables...
\i schema_ssdf/02_tables/01_horizon.sql
\i schema_ssdf/02_tables/02_flow.sql
\i schema_ssdf/02_tables/03_flow_rep_dttm.sql
\i schema_ssdf/02_tables/04_flow_rep_dttm_clc.sql
\i schema_ssdf/02_tables/05_exec_log.sql
\i schema_ssdf/02_tables/06_batch_log.sql
\i schema_ssdf/02_tables/07_dbg.sql
\i schema_ssdf/02_tables/08_setting.sql

\echo Installing views...
\i schema_ssdf/03_views/01_vw_flow_1.sql
\i schema_ssdf/03_views/02_vw_flow_2.sql
\i schema_ssdf/03_views/03_vw_flow.sql
\i schema_ssdf/03_views/04_vw_dest_rep_dttm.sql

\echo Installing functions...
\i schema_ssdf/04_functions/03_list_running.sql
\i schema_ssdf/04_functions/04_close_running.sql

\echo Installing procedures...
\i schema_ssdf/05_procedures/01_exec_id.sql
-- 02_exec_batch_from_id / 03_exec_flow live in 05_procedures/!ARCHIVE:
-- superseded by the Python launcher (framework/python/ssdf.py), kept for reference only
-- get_for_resource / wait_for_resource stubs removed: the parallelism limit lives
-- in the Python launcher (ssdf.setting: max_parallel_points, max_parallel_points_polling)

\echo SSDF framework installed successfully.
