#!/usr/bin/env python3
"""Корректность: depth_py (Кан+DP) против depth_sql (текущее vw_flow).

Сравнение на малых графах (вью не тянет плотные >~19): цепочка, prev5,
all_prev, случайные DAG, ромб, sync_object. Сверяются: набор id, vw_ordr,
vw_ordr_max, deps (как множества — вью возвращает deps с дублями по путям).
"""
import random

import psycopg

import depth_py
import depth_sql

CONN = "dbname=ssdf_vw_bench"

INSERT_SERIES = """
insert into ssdf.flow(type, process, priority, source, dest, dest_tier, deps)
select 'V', 'bench', 1, 'src'||i, 'dst'||i, 1,
       case when i > 1 then ({deps_expr}) end
from generate_series(1, %(n)s) i
"""
DEPS_EXPR = {
    "chain": "array[('dst'||(i-1), 'f')::ssdf.point]",
    "prev5": "(select array_agg(('dst'||j,'f')::ssdf.point order by j) from generate_series(greatest(1,i-5), i-1) j)",
    "all_prev": "(select array_agg(('dst'||j,'f')::ssdf.point order by j) from generate_series(1, i-1) j)",
}


def load_series(conn, topo, n):
    conn.execute("truncate ssdf.flow restart identity cascade")
    conn.execute(INSERT_SERIES.format(deps_expr=DEPS_EXPR[topo]), {"n": n})


def load_rows(conn, rows):
    conn.execute("truncate ssdf.flow restart identity cascade")
    for dest, tier, deps, sync in rows:
        conn.execute(
            "insert into ssdf.flow(type,process,priority,source,dest,dest_tier,deps,sync_object) "
            "values ('V','bench',1,%s,%s,%s,%s,%s)",
            ("src_" + dest + str(tier), dest, tier, deps, sync))


def check(name, conn):
    ref = depth_sql.compute(conn)
    got = depth_py.compute(conn)
    problems = []
    if set(ref) != set(got):
        problems.append(f"id set: ref={sorted(ref)} got={sorted(got)}")
    for pid in sorted(set(ref) & set(got)):
        r, g = ref[pid], got[pid]
        if r[0] != g[0]:
            problems.append(f"id={pid} vw_ordr ref={r[0]} got={g[0]}")
        if r[1] != g[1]:
            problems.append(f"id={pid} vw_ordr_max ref={r[1]} got={g[1]}")
        if r[2] != g[2]:
            problems.append(f"id={pid} deps ref={sorted(r[2])} got={sorted(g[2])}")
    status = "PASS" if not problems else "FAIL"
    print(f"{status}  {name}  ({len(ref)} точек)")
    for pr in problems[:8]:
        print("      " + pr)
    return not problems


def main():
    ok = True
    with psycopg.connect(CONN, autocommit=True) as conn:
        for topo, ns in (("chain", [1, 2, 5, 20, 40]),
                         ("prev5", [1, 5, 10, 12]),
                         ("all_prev", [1, 5, 10, 12])):
            for n in ns:
                load_series(conn, topo, n)
                ok &= check(f"{topo} N={n}", conn)

        # случайные DAG: несколько корней, <=2 deps на точку
        for seed in (1, 2, 3):
            rnd = random.Random(seed)
            n = 16
            rows = []
            for i in range(1, n + 1):
                k = rnd.randint(0, min(2, i - 1))
                deps = [("dst" + str(j), "f") for j in rnd.sample(range(1, i), k)] if k else None
                rows.append(("dst" + str(i), 1, deps, False))
            load_rows(conn, rows)
            ok &= check(f"random DAG seed={seed} N={n}", conn)

        # ромб: root -> a,b -> c
        load_rows(conn, [
            ("r", 1, None, False),
            ("a", 1, [("r", "f")], False),
            ("b", 1, [("r", "f")], False),
            ("c", 1, [("a", "f"), ("b", "f")], False),
        ])
        ok &= check("diamond", conn)

        # sync_object: 3 стадии одного dest + отдельный корень
        load_rows(conn, [
            ("X", 1, None, True),
            ("X", 2, None, True),
            ("X", 3, None, True),
            ("Y", 1, None, False),
        ])
        ok &= check("sync_object 3-stage", conn)

        # deps на несуществующую точку игнорируются (точка достижима через существующий dep)
        load_rows(conn, [
            ("r", 1, None, False),
            ("p", 1, [("r", "f"), ("ghost", "f")], False),
        ])
        ok &= check("missing dep ignored", conn)

    print("ИТОГ:", "ALL PASS" if ok else "ЕСТЬ FAIL")


if __name__ == "__main__":
    main()
