# ssdf
## super SQL data flow

tool/framework for realization of the SQL data flow (ETL): the flow is described in SQL tables, the execution logic is SQL, and the launcher is Python[^1]. It uses PostgreSQL.

### Requirements
- PostgreSQL (tested on 18).
- Python 3.11+ with [psycopg](https://www.psycopg.org/) (v3) - the PostgreSQL driver for Python. Install it however you prefer (system package manager, pip, etc.). 3.11+ is for tomllib - the launcher reads its default connection from `ssdf.toml`.

### deploying
**SQL part - apply install.sql via psql yourself.** The installers use `\i` with relative paths, so run them from their own directories ("demo" is just the example name).
framework:
```
cd framework
psql -d demo -f install.sql
```
example (sample DWH and ETL. No real-like data - only for test framework): 
```
cd ../example
psql -d demo -f install.sql
```
Notice: probably you will need provide special authorization to psql, by options or other way.

Uninstall SQL: `example/uninstall.sql` first (removes the example flow/horizon rows and drops `smpl_dwh`), then `framework/uninstall.sql` (drops `ssdf` — all logs and history go with it, irreversible).

**Python launcher** - `install.sh` puts executable `.py` scripts into `/opt/ssdf/<instance>` (they carry a `#!/usr/bin/env python3` shebang and the exec bit, so they run directly, no wrappers). No instance name means `default`; several instances can coexist, each with its own default connection in `ssdf.toml` next to the scripts. It does not touch the database.
```
chmod +x install.sh           # make the installer executable
sudo ./install.sh             # call as /opt/ssdf/default/ssdf.py
sudo ./install.sh --path      # + symlinks in /usr/local/bin: ssdf.py callable from any folder
sudo ./install.sh prod --dbname dwh --host db2         # another instance: run from /opt/ssdf/prod
```
Connection flags (`--dbname/--host/--port/--user`) write the instance `ssdf.toml` non-interactively. Without flags the installer asks for dbname/host/port/user: Enter skips a value (the current one, shown in brackets, is kept); skipping everything keeps the existing config or copies the commented template `framework/python/ssdf.toml`; non-TTY stdin skips the step. Edit `ssdf.toml` by hand anytime. Only one installation can own the `/usr/local/bin` symlinks (`ssdf.py`, `ssdf_admin_clean_err_tail.py`): `--path` is refused while another instance owns them; other instances run from their own folder (`cd /opt/ssdf/prod && ./ssdf.py ...`).
Uninstall: `chmod +x uninstall.sh` then `sudo ./uninstall.sh [instance]` (no name - `default`, `--all` - every instance); removes the instance folder and its `/usr/local/bin` symlinks.
Without install, from the project: `python3 framework/python/ssdf.py ...` (psycopg must be importable; an optional `framework/python/ssdf.toml` gives the default connection).

### short description
project includes SQL/Python code of the tool, sample data flow, and sample DWH for sample data flow.\
Project have 2 main features:
1) describing points of SQL data flow in setting table, where your have source and destination and code generation for them.
2) describing dependencies between points of SQL data flow directly as is and calculating fact order of execution at the moment of execution.
3) also I hope that SQL realization of the tool quite tranparent (see ssdf.exec_id proc) and it could be modified for various needs, for example, types of points of data flow.

how it looks:\
![ssdf](screenshot_dataflow.png)

### description
so, we have table for describing SQL data flow:
```sql
select * from ssdf.flow
```
If you want to do changes in flow, you should directly insert/update to `ssdf.flow`.\
\
Point types\
\"P\" - procedure. It works as call \_source\_(id_batch)\
\"V\" - view. It works as insert into dest select from view in source. Column names of view must match dest (order not important).\
\"StrtF\" - starting function. It suppose to use for waiting a source and returning its rep date.\
Call looks like:
```sql
select smpl_dwh.uf_sa_wait_contact_collection_event()
--2026-11-24 00:00:00.000
```
so, as you see, function should return apropriate REP DATE; `ssdf.exec_id` stores it in `ssdf.flow_rep_dttm`. Destination of a StrtF point is the sources of the next-in-chain points of the flow; it needed for passing REP DATE higher by flow.
\
The horizon table `ssdf.horizon`\. `ssdf.exec_id` uses it for constructing the filter condition (`cond_col between ... and ...`) on target SQL of V-points. Datetime bounds `dttm`/`dttm_end` by default (null side: 1900-01-01 / 2220-01-01). If `id` or `id_end` is set - it is an id-horizon: numeric bounds `id`/`id_end` are used instead of dates (null side opens to bigint min/max); id wins over datetimes.
\
Also, as you can see, tool have one mini feature - tier of the point of data flow. What is this?\
For example, you have big table, which builds for many stages. Tier of the point uses special type - `ssdf.point` - with 2 fields - name of table and building stage of it. So, you can address each stage of building of the table for further using it as dependencie. If you want address final stage, use "f" (only in dependencies, in targets you only use numbers, because "f" calculates at moment (as last existing stage).\
\
A point is uniquely its NAME:TIER (`ssdf.flow` has `UNIQUE (dest, dest_tier)` - one builder per stage), so NAME:TIER addresses it unambiguously (including "f"). Each stage is an independent point and lists its deps explicitly; for economy the flag `sync_object` (default false) makes all previous stages of the same dest implicit deps - they may be omitted at registration, `ssdf.vw_flow_1` adds them dynamically.\
\
In tool, presents one thing - rep date. Each point when executing, rep date calculating for. It uses for information, and, for calculating points of dataflow will executed (further will be about). See table `ssdf.flow_rep_dttm` - one row per point of flow, with rep date, up to that the point is loaded. Rep date of a destination (stage) is min of rep dates of points, building it, and it is known only when all of them reported - see view `ssdf.vw_dest_rep_dttm`. Also table `ssdf.flow_rep_dttm_clc` keeps contributions of points per batch, for multi-tier readiness of a destination.\
\
and we have a view, calculating order of executing data flow:
```sql
select * from ssdf.vw_flow;
```
view has following calculated fields:
- `dest_tier_f` - replaces value of dest_tier by "f" if it last point(s) for building destination.
- `vw_ordr` - first number, at that point can be already executed.
- `vw_ordr_max` - last number, at that point can be executed.

So we can see, order of execution is undefined. On the idea, it resolves at moment of execution by the available resources/priorites of the points. Degree of parallelism is set by `ssdf.setting` (`max_parallel_points`, default 4; the limit is global over all running batches)\
`priority` using in case when we can launch, 2 points for example, but have only 1 free thread - so point with higher 'priority' will be.\

Reload policy ("clean model"). A point is always loaded when its rep date would increase (any input watermark is ahead of the point's output watermark) - regardless of policy. When the date does not increase, the per-point reload policy decides: "complete" - all of its dependencies are in the current batch; "any" - at least one; or a quorum - a sufficient subset of deps. The global default is `--reload-mode` ("complete" or "any"); `--override` sets the policy per point, so different points can use different policies in one run.\
Handling errors: errors handles as excluded from flow points - dependents are disabled according to the same per-point policy (complete disables on any failed dep, any only when all deps failed, quorum on any failed quorum dep).

### Python launcher
`framework/python/ssdf.py`_/opt/ssdf/default/ssdf.py

Parameters:
- `--reload-mode` - "complete" or "any", the default reload policy (see Reload policy above).
- `--procs` - array of names of processes. Process, here (in tool) is conditional way for separate different workload, but by default, data flow consider at all. So, if it null, data flow consider at all, if it given, data flow limits by given processes.
- `--start-ids`. If it null, data flow starts by points having no dependencies, if it given - by then.
- `--dests` - destinations (name:tier), that is will not generate data flow after them.
- `--excls` - points (name:tier), to be excluded from executing data flow.
- `--override` - JSON, per-point reload policy: `[{"point": <id or "NAME:TIER">, "policy": "complete"|"any"|[deps...]}]`. A quorum (the deps array) is also addressed by id or NAME:TIER and must be a subset of the point's real deps. Example: `[{"point": "smpl_dwh.dwh_debt:f", "policy": "any"}]`.
- `--no-rep-dttm` - do not use rep date for calculating dependecies (if given, it will be considered only dependencies, runned in the batch). Rep dates are still recorded - the flag only excludes them from the calculation.
- connection options: `--dbname`, `--host`, `--port`, `--user` - all optional. Resolution: CLI flags > `ssdf.toml` (`[connection]`, next to the scripts) > libpq environment/defaults (`PGDATABASE`, `PGSERVICE`, ...).

some internals\
the launcher calculates the closure of points to run (by dependencies and rep dates) and writes the plan into table `ssdf.batch_log` for current batch.\
Then it executes points: each point runs in its own thread with its own client connection, via `ssdf.exec_id`. A point starts when all its inputs inside the batch are finished; after every completion the launcher re-checks pending points (tails and newly ready ones, ordered by priority) and launches as many as the global limit allows (`ssdf.setting`: `max_parallel_points`, default 4, counted over all batches; when the limit is hit and nothing of its own runs anymore, it waits `max_parallel_points_polling` seconds, default 5, and re-checks).\
In case when the launcher see the error in runned code - it disables all related points of data flow (according to load mode politics - complete or any).\
Batch state transitions are serialized with a PostgreSQL advisory lock; the points themselves execute outside the lock, in parallel.\
\
`ssdf.exec_id(in _id_batch bigint, in _id int, out _strt_dt timestamp)` - procedure, which executes given point of data flow. The launcher calls it for every point; it can be called also when you test created point in development.\
Logs:
- `select * from ssdf.exec_log el order by startdate desc;` - log of SQL code execution
- `select * from ssdf.batch_log order by id_batch desc, vw_ordr, priority, id;` - plan and state of points per batch
- `select * from ssdf.dbg order by msg;` - trace of the dispatcher

### examples
adding horizon:
```sql
insert into ssdf.horizon (name, dttm, dttm_end, dttm_type, id, id_end)
select 'Collection', '2025-01-01', null, 'DTTM', null, null;
```
adding point of data flow:
```sql
insert into ssdf.flow (type, process, horizon, deps, priority, source, dest, dest_tier, cond_col, rep_dttm_col)
select 'StrtF', 'Collection', null, null, 100, 'smpl_dwh.uf_sa_wait_contact_collection_event', 'smpl_dwh.usp_sa_load_contact_collection_event'
	, 1, null, null;
```
executing point (development test):
```sql
do $$
declare _d timestamp;
begin
call ssdf.exec_id(0, 25, _d);
end
$$;
```
executing flow (with `--path`; otherwise `/opt/ssdf/default/ssdf.py`, or from the project `python3 framework/python/ssdf.py`):
```
# full flow in complete mode
ssdf.py --reload-mode complete
# full flow in any mode
ssdf.py --reload-mode any
# full flow starting from point id=4 in complete mode
ssdf.py --reload-mode complete --start-ids 4
# process "Collection" in any mode
ssdf.py --reload-mode any --procs Collection
# process "Collection" in complete mode
ssdf.py --reload-mode complete --procs Collection
# per-point override: ams reloads on any input, dwh_debt (id=12) on a quorum of deps
ssdf.py --reload-mode complete --override '[{"point": "smpl_dwh.ams_collection_event:f", "policy": "any"}, {"point": 12, "policy": ["smpl_dwh.srs_debt:f", "smpl_dwh.glb_debt:f"]}]'
```
test scenarios (need the example DWH): `example/test/python/all_execs.py`, installed as `/opt/ssdf/default/test/example/all_execs.py`:
```
/opt/ssdf/default/test/example/all_execs.py             # resets ssdf log tables between runs
/opt/ssdf/default/test/example/all_execs.py --no-reset  # keep state between runs (for inspection; expectations assume a clean state)
```
The test script finds `ssdf.py` both in the repo layout and in `/opt/ssdf/<instance>` (test in `<instance>/test/example`). The test connects like the launcher: `ssdf.toml` next to the found `ssdf.py`, else `demo`.

### admin: cleaning stuck points
User errors in SQL workload are handled by `ssdf.exec_id` itself (the point becomes error and dependents are disabled). But a system fault (network drop, server reboot, launcher crash) can leave points in `ssdf.batch_log.executed='running'` without a live thread. Such tails are closed manually, as error with 'system fault'.

Python script (interactive):
```
ssdf_admin_clean_err_tail.py   # lists running points with numbers, asks which to close (0 - all, empty - cancel)
```
SQL functions (same numbering):
```sql
select * from ssdf.list_running();               -- running points with numbers
select * from ssdf.close_running(array[1, 2]);   -- close selected; array[0] - all
```
Closed points become error with `_sqlerrm='system fault'` in `ssdf.batch_log`; phantom 'running' rows in `ssdf.exec_log` are closed too (real done/error history is preserved). Closing only fixes the state - it does not disable dependents and does not continue the batch.


[^1]: idea was in clean SQL, but during of the technical characteristic of the Postgres tools, providing threading capability - preffered the Python using clients connection pool. 