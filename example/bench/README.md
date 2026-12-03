# example/bench — масштабируемость vw_flow и Python-глубина

Эксперименты (2026-12-04) вокруг замены рекурсивного `ssdf.vw_flow` на
линейный расчёт глубины в Python (вариант 1, интегрирован в `framework/python/ssdf2.py`).

## Подготовка БД

Скрипты работают на **временной** БД (они truncate-ят `ssdf.flow` — не запускать
на prod/рабочей demo). По умолчанию `dbname=ssdf_vw_bench`:

```
createdb ssdf_vw_bench
cd framework && psql -v ON_ERROR_STOP=1 -d ssdf_vw_bench -f install.sql
cd ../example && psql -v ON_ERROR_STOP=1 -d ssdf_vw_bench -f install.sql   # нужно для test_launcher2
```

## Скрипты

- `depth_sql.py` / `depth_py.py` — две версии расчёта глубины рядом, общий
  интерфейс `compute(conn) -> {id: (vw_ordr, vw_ordr_max, deps:set)}`.
  v1 читает `ssdf.vw_flow` (образец); v2 — `graphlib.TopologicalSorter` (Кан,
  stdlib) + DP поверх `ssdf.vw_flow_1`, O(V+E).
- `test_correctness.py` — корректность v2 против v1 на малых графах (цепочка,
  prev5, all_prev, случайные DAG, ромб, sync_object, игнор несуществующих deps).
  `python3 example/bench/test_correctness.py` → 19/19 PASS.
- `bench.py` — предел SQL-вью `vw_flow` под `statement_timeout=5s`; топологии
  chain / prev5 / all_prev; процедура спуск −25 / подъём +10.
- `bench_py.py` — предел Python-версии (prev5) под бюджетом 5 с (fetch + Кан + DP,
  загрузка данных исключена); подъём +5000 / спуск −1000; `--pilot` — быстрая оценка.
- `test_launcher2.py` — базовый тест лаунчера `ssdf2.py`: прогон сценариев
  `example/test/python/all_execs.py` с подменой диспетчера на ssdf2.
  `python3 example/bench/test_launcher2.py --dbname ssdf_vw_bench` → 18/18 PASS.

## Результаты (ПК, Xeon E5-2667 v4, бюджет 5 с)

| Топология | SQL-вью `vw_flow` | Python Кан+DP |
|---|---|---|
| цепочка (1 dep) | ~1030 точек | — |
| prev5 (5 deps) | ~19–20 | ~136 000 |
| all_prev (все предыдущие) | ~19–20 | — |

Вью перечисляет **все пути от корней** (~2^N на плотных deps) и исполняет
рекурсию дважды (`vw_ordr_max` self-join) — экспоненциальный рост. Python-версия
линейна (~3.4·10⁻⁵ с/точку); предел упирается в передачу/разбор строк, а не в алгоритм.