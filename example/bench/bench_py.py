#!/usr/bin/env python3
"""Предел depth_py (Кан+DP) на prev5 под 5-секундным бюджетом.

Процедура: подъём от 0 шагом +5000 до первой неудачи, затем спуск −1000 до
первого успеха. Бюджет 5 с покрывает fetch vw_flow_1 + Кан + DP (signal.alarm),
загрузка данных в бюджет не входит (инкрементальная: ascent добавляет строки,
descent удаляет хвост). БД: временная ssdf_vw_bench.
--pilot: несколько проб для оценки скорости без полной процедуры.
"""
import argparse
import signal
import time

import psycopg

import depth_py

CONN = "dbname=ssdf_vw_bench"
BUDGET_S = 5

INSERT_PREV5 = """
insert into ssdf.flow(type, process, priority, source, dest, dest_tier, deps)
select 'V', 'bench', 1, 'src'||i, 'dst'||i, 1,
       case when i > 1 then
           (select array_agg(('dst'||j,'f')::ssdf.point order by j)
            from generate_series(greatest(1,i-5), i-1) j) end
from generate_series(%(a)s::int, %(b)s::int) i
"""


class Budget(Exception):
    pass


def _alarm(signum, frame):
    raise Budget()


signal.signal(signal.SIGALRM, _alarm)


def ensure_loaded(conn, cur, target):
    if target > cur:
        conn.execute(INSERT_PREV5, {"a": cur + 1, "b": target})
    elif target < cur:
        conn.execute("delete from ssdf.flow where id > %s", (target,))
    return target


def probe(conn, cur, target):
    cur = ensure_loaded(conn, cur, target)
    with psycopg.connect(CONN) as c:
        signal.alarm(BUDGET_S)
        t0 = time.perf_counter()
        try:
            res = depth_py.compute(c)
            dt = time.perf_counter() - t0
            return cur, True, dt, len(res)
        except Budget:
            return cur, False, float(BUDGET_S), None
        finally:
            signal.alarm(0)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--pilot", action="store_true")
    args = p.parse_args()

    with psycopg.connect(CONN, autocommit=True) as conn:
        conn.execute("truncate ssdf.flow restart identity cascade")
        cur = 0
        if args.pilot:
            for target in (100, 1000, 5000, 20000, 50000):
                cur, ok, dt, cnt = probe(conn, cur, target)
                print(f"pilot N={target:<7d} {'OK  ' if ok else 'FAIL'} {dt:7.3f}s rows={cnt}", flush=True)
            return

        n, phase, last_ok, first_fail = 0, "up", None, None
        for _ in range(3000):
            cur, ok, dt, cnt = probe(conn, cur, n)
            print(f"N={n:<7d} {'OK  ' if ok else 'FAIL'} {dt:7.3f}s rows={cnt}", flush=True)
            if phase == "up":
                if ok:
                    last_ok = n
                    n += 5000
                else:
                    first_fail = n
                    phase = "down"
                    n -= 1000
            else:
                if ok:
                    last_ok = n
                    break
                n -= 1000
        print(f"ИТОГ prev5/python: последний успех N={last_ok}, первая неудача N={first_fail}", flush=True)


if __name__ == "__main__":
    main()
