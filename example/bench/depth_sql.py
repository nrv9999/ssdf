#!/usr/bin/env python3
"""Версия 1 (текущая): глубина/порядок через SQL-вью ssdf.vw_flow.

Рекурсия vw_flow_2 перечисляет все пути от корней (~2^N на плотных deps),
vw_flow исполняет её дважды. Это образец для сравнения корректности.
Результат: dict id -> (vw_ordr, vw_ordr_max, deps:set[(name,tier)]).
"""
import argparse
import time

import psycopg

SQL = """
select v.id, v.vw_ordr, v.vw_ordr_max,
       coalesce((select array_agg(d.name || ':' || rtrim(d.tier))
                 from unnest(v.deps) d), array[]::text[])
from ssdf.vw_flow v
"""


def compute(conn):
    out = {}
    for pid, ordr, ordr_max, deps in conn.execute(SQL).fetchall():
        out[pid] = (ordr, ordr_max, frozenset(tuple(s.rsplit(":", 1)) for s in deps if s is not None))
    return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--dbname", default="ssdf_vw_bench")
    args = p.parse_args()
    with psycopg.connect(dbname=args.dbname) as conn:
        t0 = time.perf_counter()
        res = compute(conn)
        print(f"vw_flow: {len(res)} точек за {time.perf_counter() - t0:.3f}s")


if __name__ == "__main__":
    main()
