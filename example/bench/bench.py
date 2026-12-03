#!/usr/bin/env python3
"""Сколько точек успевает вычислить ssdf.vw_flow за 5 секунд.

Топологии:
  chain   — каждая зависит от 1 предыдущей (путей по одному на точку, ~N^2);
  prev5   — каждая зависит от 5 предыдущих (путей ~1.966^N, почти 2^N);
  all_prev— каждая зависит от всех предыдущих (~2^N).
Процедура: спуск 100 -25 до первого успеха, затем подъём +10 до первой неудачи.
БД: временная ssdf_vw_bench (framework без example).
"""
import time

import psycopg

CONN = "dbname=ssdf_vw_bench"
TIMEOUT_MS = 5000

LOAD = {
    "all_prev": """
        INSERT INTO ssdf.flow(type, process, priority, source, dest, dest_tier, deps)
        SELECT 'V', 'bench', 1, 'src'||i, 'dst'||i, 1,
               CASE WHEN i > 1 THEN (
                   SELECT array_agg(('dst'||j, 'f')::ssdf.point ORDER BY j)
                   FROM generate_series(1, i-1) AS j
               ) END
        FROM generate_series(1, %(n)s) AS i;
    """,
    "prev5": """
        INSERT INTO ssdf.flow(type, process, priority, source, dest, dest_tier, deps)
        SELECT 'V', 'bench', 1, 'src'||i, 'dst'||i, 1,
               CASE WHEN i > 1 THEN (
                   SELECT array_agg(('dst'||j, 'f')::ssdf.point ORDER BY j)
                   FROM generate_series(greatest(1, i-5), i-1) AS j
               ) END
        FROM generate_series(1, %(n)s) AS i;
    """,
    "chain": """
        INSERT INTO ssdf.flow(type, process, priority, source, dest, dest_tier, deps)
        SELECT 'V', 'bench', 1, 'src'||i, 'dst'||i, 1,
               CASE WHEN i > 1 THEN
                   ARRAY[('dst'||(i-1), 'f')::ssdf.point]
               END
        FROM generate_series(1, %(n)s) AS i;
    """,
}


def probe(n, topology, view):
    with psycopg.connect(CONN, autocommit=True) as c:
        c.execute("TRUNCATE ssdf.flow RESTART IDENTITY CASCADE")
        c.execute(LOAD[topology], {"n": n})
    with psycopg.connect(CONN, options=f"-c statement_timeout={TIMEOUT_MS}") as c:
        t0 = time.perf_counter()
        try:
            rows = c.execute(f"SELECT * FROM ssdf.{view}").fetchall()
            return True, time.perf_counter() - t0, len(rows)
        except psycopg.errors.QueryCanceled:
            return False, time.perf_counter() - t0, None


def report(n, topology, ok, dt, cnt):
    mark = "OK  " if ok else "FAIL"
    extra = f", rows={cnt}" if ok else " (statement_timeout 5s)"
    print(f"{topology:8s} N={n:<5d} {mark} {dt:7.3f}s{extra}", flush=True)


def run_series(topology, dual=False):
    print(f"== серия: {topology} ==", flush=True)
    n, phase, last_ok = 100, "down", None
    for _ in range(250):
        ok, dt, cnt = probe(n, topology, "vw_flow")
        report(n, topology, ok, dt, cnt)
        if dual:
            ok2, dt2, cnt2 = probe(n, topology, "vw_flow_2")
            report(n, "vw_flow_2", ok2, dt2, cnt2)
        if phase == "down":
            if ok:
                last_ok, phase = n, "up"
                n += 10
            else:
                n = max(0, n - 25)
        else:
            if ok:
                last_ok = n
                n += 10
            else:
                break
    print(f"ИТОГ {topology}: последний успех N={last_ok}, первая неудача на подъёме N={n}", flush=True)


def main():
    run_series("chain")
    run_series("prev5", dual=True)


if __name__ == "__main__":
    main()
