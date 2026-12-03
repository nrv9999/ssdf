#!/usr/bin/env python3
"""Версия 2 (вариант 1): глубина/порядок в Python, O(V+E).

graphlib.TopologicalSorter (стандартная библиотека, алгоритм Кана) даёт
топологический порядок; поверх него DP: depth(p) = 1 + max(depth(deps)).
Читает ssdf.vw_flow_1 (effective deps с sync_object), как и лаунчер.
Повторяет семантику vw_flow: только точки, достижимые от корней (deps is null);
deps на несуществующие точки игнорируются; vw_ordr = длина макс. пути от корня;
vw_ordr_max = min(depth потомков) - 1, либо глобальный max для листьев.
Цикл -> graphlib.CycleError (fail-fast вместо бесконечной рекурсии вью).
Результат: dict id -> (vw_ordr, vw_ordr_max, deps:set[(name,tier)]).
"""
import argparse
import time
from graphlib import TopologicalSorter

import psycopg

SQL = """
select id, dest, rtrim(dest_tier_f),
       coalesce((select array_agg(d.name || ':' || rtrim(d.tier))
                 from unnest(deps) d), array[]::text[]),
       deps is null
from ssdf.vw_flow_1
"""


def compute(conn):
    node_of_id, id_of_node, deps_of, roots = {}, {}, {}, []
    for pid, dest, tier_f, deps, is_root in conn.execute(SQL).fetchall():
        k = dest + ":" + tier_f
        node_of_id[pid] = k
        id_of_node[k] = pid
        deps_of[k] = set(deps)
        if is_root:
            roots.append(k)

    # рёбра только на существующие точки (вью молча игнорирует отсутствующие deps)
    graph = {k: {d for d in ds if d in id_of_node} for k, ds in deps_of.items()}
    succ = {k: set() for k in graph}
    for k, ds in graph.items():
        for d in ds:
            succ[d].add(k)

    # достижимость от корней
    reach, stack = set(), list(roots)
    while stack:
        k = stack.pop()
        if k in reach:
            continue
        reach.add(k)
        stack.extend(succ[k])

    sub = {k: graph[k] for k in reach}
    depth = {}
    for k in TopologicalSorter(sub).static_order():
        depth[k] = 1 + max((depth[d] for d in sub[k]), default=0)
    gmax = max(depth.values(), default=0)

    out = {}
    for pid, k in node_of_id.items():
        if k not in reach:
            continue
        ss = succ[k]
        ordr_max = (min(depth[s] for s in ss) - 1) if ss else gmax
        out[pid] = (depth[k], ordr_max, frozenset(tuple(d.rsplit(":", 1)) for d in graph[k]))
    return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--dbname", default="ssdf_vw_bench")
    args = p.parse_args()
    with psycopg.connect(dbname=args.dbname) as conn:
        t0 = time.perf_counter()
        res = compute(conn)
        print(f"python Kahn+DP: {len(res)} точек за {time.perf_counter() - t0:.3f}s")


if __name__ == "__main__":
    main()
