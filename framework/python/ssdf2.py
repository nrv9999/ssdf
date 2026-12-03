#!/usr/bin/env python3
"""Client-thread dispatcher for the SSDF data flow (version 2).

Отличие от ssdf.py: глубина/порядок точек (vw_ordr, vw_ordr_max) считается
в Python — graphlib.TopologicalSorter (алгоритм Кана) + DP за O(V+E) — вместо
рекурсивного ssdf.vw_flow, который перечисляет все пути от корней (~2^N на
плотных зависимостях). PLAN_ORDER_SQL берёт глубину из temp-таблицы tmp_depth;
EXCLUDE_NEXT_SQL / READY_CANDIDATES_SQL / финальный select переведены на
ssdf.vw_flow_1 (им нужны только dest/deps/priority, глубина там не требуется,
а vw_ordr уже хранится в batch_log). Семантика vw_flow сохранена (достижимость
от корней, vw_ordr = макс. путь, vw_ordr_max = min глубины потомков - 1).
Цикл в зависимостях -> fail-fast ValueError вместо бесконечной рекурсии вью.

Python replacement for ssdf.exec_flow / ssdf.exec_batch_from_id: the planning
and error-propagation SQL below is the original framework logic, but points
are launched as threads, each with its own client connection, instead of
pg_cron jobs. ssdf.exec_id is still called as SQL. Scheduling is
readiness-based: a point starts when all its inputs inside the batch are
done; after every completion the dispatcher re-checks pending points and
launches the highest-priority ones within the global parallelism limit
(ssdf.setting: max_parallel_points, max_parallel_points_polling).

Reload policy ("clean model"): a point is always loaded when its rep date
would increase (any input watermark ahead of the point's output watermark);
otherwise the per-point reload policy decides — complete (all deps in the
batch), any (any dep in the batch), or a quorum (a sufficient subset of
deps). --reload-mode is the default policy; --override sets it per point.

Usage:
    python ssdf2.py --reload-mode complete
    python ssdf2.py --reload-mode any --procs Collection
"""

import argparse
import json
import logging
import threading
import time
from graphlib import CycleError, TopologicalSorter

import psycopg

from ssdf_conn import load_conninfo

log = logging.getLogger("ssdf2")

LOCK_NAME = "ssdf_exec_batch_from_id_lock"
BATCH_LOCK_NAME = "ssdf_batch_id"

# excls is a true exclusion here; the original ssdf.exec_flow still has the inverted <@ condition
PLAN_START_SQL = """
create temp table tmp_plan_list
as
select *
from ssdf.vw_flow_1
where (%(procs)s::varchar[] is null or process in (select unnest(%(procs)s::varchar[]))) and ((deps is null and %(start_ids)s::int[] is null)
        or id in (select unnest(%(start_ids)s::int[])))
    and (%(excls)s::ssdf.point[] is null or not (array[(dest, dest_tier_f)::ssdf.point] <@ %(excls)s::ssdf.point[]))
"""

# per-point reload policy, resolved by the launcher into jsonb:
# [{"id": <flow id>, "policy": "complete"|"any"|"quorum", "quorum": [[name,tier],...] | null}]
OVERRIDE_CTE = """
    select (e->>'id')::int as id,
           e->>'policy' as policy,
           case when jsonb_typeof(e->'quorum') = 'array'
                then (select array_agg((x->>0, x->>1)::ssdf.point)
                      from jsonb_array_elements(e->'quorum') x)
                else null end as quorum
    from jsonb_array_elements(%(override)s::jsonb) e
"""

# clean model: force-load when the rep date would increase (any input ahead
# of the point's output watermark); otherwise apply the per-point policy to
# the batch frontier. One builder per stage (flow dest_tier_uniq) -> no eff_cnt gate.
PLAN_NEXT_SQL = """
insert into tmp_plan_list
with ov as (
""" + OVERRIDE_CTE + """
)
select f2.*
from (
    select array_agg((f.dest, f.dest_tier_f)::ssdf.point) dests
    from tmp_plan_list f
    where (%(dests)s::ssdf.point[] is null or not (array[(f.dest, f.dest_tier_f)::ssdf.point] <@ %(dests)s::ssdf.point[]))
) fa
join ssdf.vw_flow_1 f2 on true
left join ov o on o.id = f2.id
where f2.id not in (select id from tmp_plan_list)
    and (%(procs)s::varchar[] is null or f2."process" in (select unnest(%(procs)s::varchar[])))
    and (%(excls)s::ssdf.point[] is null or not (array[(f2.dest, f2.dest_tier_f)::ssdf.point] <@ %(excls)s::ssdf.point[]))
    and (
        exists (
            select 1 from ssdf.vw_dest_rep_dttm rd
            where %(use_rep_dttm)s and rd.p = any(f2.deps)
                and rd.dttm > (select dttm from ssdf.vw_dest_rep_dttm rd2
                               where rd2.p = (f2.dest, f2.dest_tier_f)::ssdf.point)
        )
        or (
            case coalesce(o.policy, %(reload_mode)s)
                when 'complete' then fa.dests @> f2.deps
                when 'any' then fa.dests && f2.deps
                else fa.dests @> o.quorum
            end
        )
    )
"""

PLAN_ORDER_SQL = """
create temp table tmp_plan as
select l.id, d.vw_ordr, d.vw_ordr_max, f.priority
from tmp_plan_list l
    join ssdf.vw_flow_1 f on f.id = l.id
    join tmp_depth d on d.id = l.id
"""

BATCH_INSERT_SQL = """
insert into ssdf.batch_log (id_batch, id, vw_ordr, vw_ordr_max, priority, LoadDate)
select %(batch)s, id, vw_ordr, vw_ordr_max, priority, CURRENT_TIMESTAMP
from tmp_plan
"""

UPDATE_EXECUTED_SQL = """
UPDATE ssdf.batch_log as b
SET executed = l.executed
FROM ssdf.exec_log l
WHERE l.id_batch = %(batch)s and l.id = %(id)s and l.startdate = %(strt_dt)s
    AND b.id_batch = l.id_batch and b.id = l.id
"""

# error propagation follows the same per-point policy: complete disables on
# any failed dep, any only when all deps failed/stale, quorum on any failed
# quorum dep. The date-increase force does NOT apply here.
EXCLUDE_NEXT_SQL = """
insert into tmp_exclude
with ov as (
""" + OVERRIDE_CTE + """
)
select f2.id from
    (select array_agg((f.dest, f.dest_tier_f)::ssdf.point) dests from
        (select distinct f.dest, f.dest_tier_f from ssdf.batch_log as b
            join ssdf.vw_flow_1 f
                on f.id = b.id
        where b.executed = 'error' and b.id_batch = %(batch)s
        union
        select distinct f.dest, f.dest_tier_f from tmp_exclude
            join ssdf.vw_flow_1 f
                on f.id = tmp_exclude.id) f) f
    join ssdf.vw_flow_1 f2
        on f2.deps && f.dests
    left join ov o on o.id = f2.id
where f2.id in (select id from ssdf.batch_log where id_batch = %(batch)s and executed is null)
    and not exists (select 1 from tmp_exclude where tmp_exclude.id = f2.id)
    and (
        case coalesce(o.policy, %(reload_mode)s)
            when 'complete' then true
            when 'any' then (select array_agg(p) from (select unnest(f.dests) p
                union all
                (select p from ssdf.vw_dest_rep_dttm rd where %(use_rep_dttm)s and rd.dttm
                    <= (select dttm from ssdf.vw_dest_rep_dttm rd2 where rd2.p = (f2.dest, f2.dest_tier_f)::ssdf.point)))) @> f2.deps
            else f.dests && o.quorum
        end
    )
"""

READY_CANDIDATES_SQL = """
select b.id
from ssdf.batch_log b
    join ssdf.vw_flow_1 f on f.id = b.id
where b.id_batch = %(batch)s and b.executed is null and b.enabled = true
    and not exists (
        select 1 from ssdf.vw_flow_1 fd
            join ssdf.batch_log bd on bd.id_batch = %(batch)s and bd.id = fd.id
        where (fd.dest, fd.dest_tier_f)::ssdf.point = any(f.deps)
            and bd.enabled = true and (bd.executed is null or bd.executed = 'running')
    )
order by b.priority, b.vw_ordr, b.id
"""

# global limit: running points of ALL batches (parallel dispatchers share it)
RUNNING_COUNT_SQL = """
select count(*) from ssdf.batch_log where executed = 'running'
"""

CLAIM_SQL = """
update ssdf.batch_log
set executed = 'running', startdate = CURRENT_TIMESTAMP
where id_batch = %(batch)s and id = %(id)s
"""


def _connect(conninfo):
    return psycopg.connect(**conninfo, autocommit=True)


def _point_array(points):
    if points is None:
        return None
    elems = []
    for name, tier in points:
        comp = "(" + ",".join('"' + f.replace("\\", "\\\\").replace('"', '\\"') + '"' for f in (name, tier)) + ")"
        elems.append('"' + comp.replace("\\", "\\\\").replace('"', '\\"') + '"')
    return "{" + ",".join(elems) + "}"


def _dbg(cur, id_batch, id, msg):
    cur.execute("insert into ssdf.dbg select %s, %s, CURRENT_TIMESTAMP::text || %s", (id_batch, id, msg))


def _resolve_override(cur, override):
    """Resolve --override (point and deps as id or NAME:TIER) into jsonb for SQL.

    Validates that a quorum is a subset of the point's real deps. bpchar tiers
    are stripped so Python membership checks ignore the padding.
    """
    if not override:
        return "[]"
    # deps fetched as text[] of name:tier — psycopg returns the composite
    # ssdf.point[] as raw text unless the type is registered
    cur.execute("""
        select id, dest, dest_tier_f,
               (select coalesce(array_agg(d.name || ':' || rtrim(d.tier)), ARRAY[]::text[])
                from unnest(deps) d)
        from ssdf.vw_flow_1
    """)
    rows = cur.fetchall()
    id_to_point = {r[0]: (r[1], r[2].strip()) for r in rows}
    point_to_id = {(r[1], r[2].strip()): r[0] for r in rows}
    id_to_deps = {r[0]: {tuple(s.rsplit(":", 1)) for s in (r[3] or [])} for r in rows}

    def resolve(ref):
        if isinstance(ref, int):
            if ref not in id_to_point:
                raise ValueError(f"override: неизвестная точка id={ref}")
            return ref
        name, tier = str(ref).rsplit(":", 1)
        pid = point_to_id.get((name, tier.strip()))
        if pid is None:
            raise ValueError(f"override: неизвестная точка {ref}")
        return pid

    out = []
    for entry in override:
        pid = resolve(entry["point"])
        pol = entry["policy"]
        if pol in ("complete", "any"):
            out.append({"id": pid, "policy": pol, "quorum": None})
        elif isinstance(pol, list):
            quorum = []
            for ref in pol:
                pt = id_to_point[resolve(ref)]
                if pt not in id_to_deps[pid]:
                    raise ValueError(f"override: {ref} не входит в deps точки {entry['point']}")
                quorum.append([pt[0], pt[1]])
            out.append({"id": pid, "policy": "quorum", "quorum": quorum})
        else:
            raise ValueError(f"override: неизвестная политика {pol!r}")
    return json.dumps(out)


def _compute_depth(cur):
    """Глубина точек (vw_ordr, vw_ordr_max) в Python: graphlib Кан + DP, O(V+E).

    Замена рекурсивного ssdf.vw_flow_1 (перечисление всех путей, экспоненциально).
    Читает effective deps из ssdf.vw_flow_1 (с sync_object). Семантика vw_flow:
    только достижимые от корней (deps is null) точки; deps на несуществующие
    точки игнорируются; vw_ordr = длина максимального пути от корня;
    vw_ordr_max = min глубины потомков - 1 (глобальный max для листьев).
    Цикл -> ValueError (fail-fast). Возвращает dict id -> (vw_ordr, vw_ordr_max).
    """
    cur.execute("""
        select id, dest, rtrim(dest_tier_f),
               coalesce((select array_agg(d.name || ':' || rtrim(d.tier))
                         from unnest(deps) d), array[]::text[]),
               deps is null
        from ssdf.vw_flow_1
    """)
    node_of_id, id_of_node, deps_of, roots = {}, {}, {}, []
    for pid, dest, tier_f, deps, is_root in cur.fetchall():
        k = dest + ":" + tier_f
        node_of_id[pid] = k
        id_of_node[k] = pid
        deps_of[k] = set(deps)
        if is_root:
            roots.append(k)

    graph = {k: {d for d in ds if d in id_of_node} for k, ds in deps_of.items()}
    succ = {k: set() for k in graph}
    for k, ds in graph.items():
        for d in ds:
            succ[d].add(k)

    reach, stack = set(), list(roots)
    while stack:
        k = stack.pop()
        if k in reach:
            continue
        reach.add(k)
        stack.extend(succ[k])

    sub = {k: graph[k] for k in reach}
    depth = {}
    try:
        for k in TopologicalSorter(sub).static_order():
            depth[k] = 1 + max((depth[d] for d in sub[k]), default=0)
    except CycleError as e:
        cycle = e.args[1] if len(e.args) > 1 else e
        raise ValueError(f"цикл в зависимостях потока: {cycle}") from e
    gmax = max(depth.values(), default=0)

    out = {}
    for pid, k in node_of_id.items():
        if k not in reach:
            continue
        ss = succ[k]
        out[pid] = (depth[k], (min(depth[s] for s in ss) - 1) if ss else gmax)
    return out


class _Workers:
    def __init__(self):
        self._cond = threading.Condition()
        self._active = 0

    def spawn(self, fn, *args):
        with self._cond:
            self._active += 1
        threading.Thread(target=self._run, args=(fn, args), daemon=True).start()

    def _run(self, fn, args):
        try:
            fn(*args)
        except Exception:
            log.exception("worker failed")
        finally:
            with self._cond:
                self._active -= 1
                self._cond.notify_all()

    def wait(self):
        with self._cond:
            while self._active:
                self._cond.wait()


def _read_settings(cur):
    cur.execute("""
        select settng, value from ssdf.setting
        where settng in ('max_parallel_points', 'max_parallel_points_polling')
    """)
    s = dict(cur.fetchall())
    limit = max(int(s.get("max_parallel_points", 4)), 1)
    poll = max(int(s.get("max_parallel_points_polling", 5)), 1)
    return limit, poll


def _schedule(cur, conninfo, id_batch, reload_mode, use_rep_dttm, workers, limit, poll, override):
    """Launch ready points up to the global limit; called under LOCK_NAME.

    Returns True when tails remain and nothing of this batch runs anymore:
    slots may be held by another dispatcher, the caller must poll.
    """
    cur.execute(READY_CANDIDATES_SQL, {"batch": id_batch})
    candidates = [r[0] for r in cur.fetchall()]
    if not candidates:
        return False
    cur.execute(RUNNING_COUNT_SQL)
    slots = max(limit - cur.fetchone()[0], 0)
    for curid in candidates[:slots]:
        _dbg(cur, id_batch, curid, " launch")
        _launch(cur, conninfo, id_batch, curid, reload_mode, use_rep_dttm, workers, limit, poll, override)
    if len(candidates) <= slots:
        return False
    cur.execute("select 1 from ssdf.batch_log where id_batch = %(batch)s and executed = 'running'",
                {"batch": id_batch})
    return cur.fetchone() is None


def _schedule_loop(cur, conninfo, id_batch, reload_mode, use_rep_dttm, workers, limit, poll, override):
    while True:
        cur.execute("select pg_advisory_lock(hashtext(%s)::bigint)", (LOCK_NAME,))
        try:
            need_poll = _schedule(cur, conninfo, id_batch, reload_mode, use_rep_dttm, workers, limit, poll, override)
        finally:
            cur.execute("select pg_advisory_unlock(hashtext(%s)::bigint)", (LOCK_NAME,))
        if not need_poll:
            return
        # never sleep under the state lock: siblings must be able to finish
        time.sleep(poll)


def _launch(cur, conninfo, id_batch, id, reload_mode, use_rep_dttm, workers, limit, poll, override):
    # claim before spawning: siblings check batch_log under the same lock
    cur.execute(CLAIM_SQL, {"batch": id_batch, "id": id})
    workers.spawn(exec_batch_from_id, conninfo, id_batch, id, reload_mode, use_rep_dttm, workers, limit, poll, override)


def exec_batch_from_id(conninfo, id_batch, id, reload_mode, use_rep_dttm, workers, limit, poll, override):
    params = {"batch": id_batch, "id": id, "reload_mode": reload_mode, "use_rep_dttm": use_rep_dttm, "override": override}
    with _connect(conninfo) as conn:
        cur = conn.cursor()
        _dbg(cur, id_batch, id, " start")

        # outside the lock: this is what lets sibling points run in parallel
        cur.execute("CALL ssdf.exec_id(%s, %s, NULL)", (id_batch, id))
        strt_dt = cur.fetchone()[0]
        log.info("batch %s point %s executed", id_batch, id)

        cur.execute("select pg_advisory_lock(hashtext(%s)::bigint)", (LOCK_NAME,))
        _dbg(cur, id_batch, id, " lock")
        try:
            cur.execute(UPDATE_EXECUTED_SQL, {**params, "strt_dt": strt_dt})

            cur.execute("select executed from ssdf.batch_log where id_batch = %(batch)s and id = %(id)s", params)
            if cur.fetchone()[0] == "error":
                cur.execute("create temp table tmp_exclude (id int)")
                while True:
                    cur.execute(EXCLUDE_NEXT_SQL, params)
                    if cur.rowcount == 0:
                        break
                cur.execute("""
                    update ssdf.batch_log as b
                    set enabled = false
                    where id_batch = %(batch)s and id in (select id from tmp_exclude)
                """, params)
                cur.execute("drop table if exists tmp_exclude")
        finally:
            cur.execute("select pg_advisory_unlock(hashtext(%s)::bigint)", (LOCK_NAME,))

        # reconsider tails and newly ready points after every completion
        _schedule_loop(cur, conninfo, id_batch, reload_mode, use_rep_dttm, workers, limit, poll, override)

        _dbg(cur, id_batch, id, " end")


def exec_flow(conninfo, reload_mode, procs=None, start_ids=None, dests=None, excls=None, use_rep_dttm=True, override=None):
    if reload_mode not in ("complete", "any"):
        raise ValueError("reload_mode could be only complete and any")

    workers = _Workers()

    with _connect(conninfo) as conn:
        cur = conn.cursor()
        override_json = _resolve_override(cur, override)
        params = {
            "reload_mode": reload_mode,
            "procs": procs,
            "start_ids": start_ids,
            "dests": _point_array(dests),
            "excls": _point_array(excls),
            "use_rep_dttm": use_rep_dttm,
            "override": override_json,
        }
        cur.execute("drop table if exists tmp_plan_list")
        cur.execute("drop table if exists tmp_plan")
        cur.execute("drop table if exists tmp_depth")

        cur.execute(PLAN_START_SQL, params)
        while True:
            cur.execute(PLAN_NEXT_SQL, params)
            if cur.rowcount == 0:
                break

        depth = _compute_depth(cur)
        cur.execute("create temp table tmp_depth (id int primary key, vw_ordr int, vw_ordr_max int)")
        cur.executemany("insert into tmp_depth values (%s, %s, %s)",
                        [(pid, o, m) for pid, (o, m) in depth.items()])
        cur.execute(PLAN_ORDER_SQL)

        # parallel dispatchers must not pick the same max+1; released right
        # after the plan insert, never held during point execution
        cur.execute("select pg_advisory_lock(hashtext(%s)::bigint)", (BATCH_LOCK_NAME,))
        try:
            cur.execute("select coalesce(max(id_batch), 0::bigint) + 1 from ssdf.batch_log")
            id_batch = cur.fetchone()[0]
            cur.execute(BATCH_INSERT_SQL, {**params, "batch": id_batch})
        finally:
            cur.execute("select pg_advisory_unlock(hashtext(%s)::bigint)", (BATCH_LOCK_NAME,))

        cur.execute("select id, vw_ordr from tmp_plan order by vw_ordr, priority")
        for pid, ordr in cur.fetchall():
            log.info("(id,vw_ordr): (%s,%s)", pid, ordr)

        limit, poll = _read_settings(cur)
        _schedule_loop(cur, conninfo, id_batch, reload_mode, use_rep_dttm, workers, limit, poll, override_json)

        cur.execute("drop table tmp_plan_list")
        cur.execute("drop table tmp_plan")
        cur.execute("drop table if exists tmp_depth")

    workers.wait()

    with _connect(conninfo) as conn:
        cur = conn.cursor()
        cur.execute("""
            select b.id, f.dest, b.executed, b.enabled
            from ssdf.batch_log b
                join ssdf.vw_flow_1 f on f.id = b.id
            where b.id_batch = %s
            order by b.vw_ordr, b.priority, b.id
        """, (id_batch,))
        for pid, dest, executed, enabled in cur.fetchall():
            log.info("batch %s result: id=%s dest=%s executed=%s enabled=%s", id_batch, pid, dest, executed, enabled)

    return id_batch


def _parse_points(values):
    if values is None:
        return None
    points = []
    for v in values:
        name, tier = v.rsplit(":", 1)
        points.append((name, tier))
    return points


def main():
    p = argparse.ArgumentParser(description="SSDF data flow dispatcher")
    p.add_argument("--reload-mode", required=True, choices=("complete", "any"))
    p.add_argument("--procs", nargs="+", help="process names to limit the flow")
    p.add_argument("--start-ids", nargs="+", type=int, help="flow point ids to start from")
    p.add_argument("--dests", nargs="+", metavar="NAME:TIER", help="destinations not to generate the flow after")
    p.add_argument("--excls", nargs="+", metavar="NAME:TIER", help="points to exclude")
    p.add_argument("--no-rep-dttm", action="store_true", help="do not use rep dates for dependency calculation")
    p.add_argument("--override", metavar="JSON",
                   help='per-point reload policy, e.g. [{"point": "smpl_dwh.dwh_debt:f", "policy": "any"}]; '
                        'point/deps as id or NAME:TIER; policy: complete | any | [deps...] (quorum)')
    p.add_argument("--dbname", help="target database (default: ssdf.toml next to the script, else libpq environment)")
    p.add_argument("--host")
    p.add_argument("--port", type=int)
    p.add_argument("--user")
    args = p.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(threadName)s %(levelname)s %(message)s")

    conninfo = load_conninfo(args)
    override = json.loads(args.override) if args.override else None

    exec_flow(conninfo, args.reload_mode, args.procs, args.start_ids,
              _parse_points(args.dests), _parse_points(args.excls), not args.no_rep_dttm, override)


if __name__ == "__main__":
    main()
