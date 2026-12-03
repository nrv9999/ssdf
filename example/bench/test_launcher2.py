#!/usr/bin/env python3
"""Базовый тест лаунчера v2 (ssdf2.py, Python-глубина вместо vw_flow).

Прогоняет сценарии example/test/python/all_execs.py с подменой диспетчера на
ssdf2 — те же ожидания, что и для оригинального ssdf.py. Требует БД с
установленными framework + example (framework/install.sql + example/install.sql).

Запуск из корня репозитория:
    python3 example/bench/test_launcher2.py [--dbname DB] [--no-reset]
Подключение как у лаунчера (CLI > ssdf.toml > libpq), по умолчанию demo.
Для изоляции от рабочей demo: --dbname ssdf_vw_bench ( временная БД с example).
"""
import argparse
import logging
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_ROOT / "framework" / "python"))
sys.path.insert(0, str(_ROOT / "example" / "test" / "python"))

import ssdf2
import all_execs
from ssdf_conn import load_conninfo


def main():
    p = argparse.ArgumentParser(description="Базовый тест ssdf2.py на сценариях all_execs")
    p.add_argument("--dbname")
    p.add_argument("--host")
    p.add_argument("--port", type=int)
    p.add_argument("--user")
    p.add_argument("--no-reset", action="store_true")
    args = p.parse_args()

    conninfo = load_conninfo(args)
    conninfo.setdefault("dbname", "demo")
    all_execs.ssdf = ssdf2
    all_execs.CONNINFO = conninfo
    all_execs.RESET = not args.no_reset
    logging.basicConfig(level=logging.WARNING)

    failed = []
    for fn in all_execs.SCENARIOS:
        all_execs.reset()
        try:
            fn()
        except (AssertionError, KeyError) as e:
            failed.append(fn.__name__)
            print(f"FAIL {fn.__name__}: {e}")
        else:
            print(f"PASS {fn.__name__}")
    print(f"{len(all_execs.SCENARIOS) - len(failed)}/{len(all_execs.SCENARIOS)} PASS (ssdf2)")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
