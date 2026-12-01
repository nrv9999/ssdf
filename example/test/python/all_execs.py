#!/usr/bin/env python3
"""Прогоны диспетчера ssdf.py на demo-легенде.

Запуск из корня репозитория:
    python3 example/test/python/all_execs.py [--no-reset]
или после установки в /opt/ssdf/<instance> (см. install.sh в корне репозитория):
    python3 /opt/ssdf/<instance>/test/example/all_execs.py [--no-reset]

Подключение — как у лаунчера: ssdf.toml рядом с найденным ssdf.py, иначе demo.

По умолчанию каждый сценарий сбрасывает лог-таблицы ssdf; --no-reset оставляет состояние
между прогонами (для инспекции/отладки — ожидания сценариев рассчитаны на чистое состояние,
с накопленными watermarks часть проверок может не совпасть).
Точки именуются source -> destination.
Ожидаемые error из-за дыр легенды: vw_main_dwh_payment -> smpl_dwh.dwh_payment (нет объектов)
и vw_dwh_debt -> smpl_dwh.dwh_debt (нет cond_col).
"""

import argparse
import logging
import sys
import threading
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

# repo layout: <root>/framework/python/ssdf.py; installed: /opt/ssdf/<instance>/ssdf.py (test in <instance>/test/example)
_HERE = Path(__file__).resolve()
for _cand in (_HERE.parents[3] / "framework" / "python", _HERE.parents[2], _HERE.parents[1]):
    if (_cand / "ssdf.py").exists():
        sys.path.insert(0, str(_cand))
        break
else:
    raise SystemExit("ssdf.py не найден ни в layout репозитория, ни рядом с test/")
import ssdf
import ssdf_admin_clean_err_tail
from ssdf_conn import load_conninfo

CONNINFO = {"dbname": "demo"}
RESET = True

STRT_CE = "smpl_dwh.usp_sa_load_contact_collection_event"
STRT_DEBT = "smpl_dwh.usp_sa_load_contact_debt"
SA_CE = "smpl_dwh.sa_collection_event"
SA_DEBT = "smpl_dwh.sa_debt"
H_CE = "smpl_dwh.h_collection_event"
H_DEBT = "smpl_dwh.h_debt"
SRS_CE = "smpl_dwh.srs_collection_event"
GLB_CE = "smpl_dwh.glb_collection_event"
SRS_DEBT = "smpl_dwh.srs_debt"
GLB_DEBT = "smpl_dwh.glb_debt"
DWH_CE = "smpl_dwh.dwh_collection_event"
DWH_DEBT = "smpl_dwh.dwh_debt"
PAYMENT = "smpl_dwh.dwh_payment"
AMS = "smpl_dwh.ams_collection_event"
ALL = {STRT_CE, STRT_DEBT, SA_CE, SA_DEBT, H_CE, H_DEBT, SRS_CE, GLB_CE,
       SRS_DEBT, GLB_DEBT, DWH_CE, DWH_DEBT, PAYMENT, AMS}

STRT_CE_ID = 1    # uf_sa_wait_contact_collection_event -> usp_sa_load_contact_collection_event
STRT_DEBT_ID = 2  # uf_sa_wait_contact_debt -> usp_sa_load_contact_debt
SA_DEBT_ID = 4    # usp_sa_load_contact_debt -> sa_debt


def _conn():
    return psycopg.connect(**CONNINFO, autocommit=True, row_factory=dict_row)


def reset():
    if not RESET:
        return
    with _conn() as conn:
        conn.execute("truncate ssdf.batch_log, ssdf.exec_log, ssdf.dbg, ssdf.flow_rep_dttm, ssdf.flow_rep_dttm_clc")
        conn.execute("delete from ssdf.setting where settng in ('max_parallel_points', 'max_parallel_points_polling')")


def run(reload_mode, **kwargs):
    return ssdf.exec_flow(CONNINFO, reload_mode, **kwargs)


def results(id_batch):
    with _conn() as conn:
        cur = conn.execute("""
            select f.source, f.dest, b.executed, b.enabled,
                (select count(*) from ssdf.exec_log l where l.id_batch = b.id_batch and l.id = b.id) as log_rows
            from ssdf.batch_log b
                join ssdf.flow f on f.id = b.id
            where b.id_batch = %s
        """, (id_batch,))
        return {r["dest"]: r for r in cur.fetchall()}


def plan_is(d, dests):
    diff = set(d) ^ set(dests)
    assert not diff, f"расхождение плана: {sorted(diff)}"


def expect(d, dest, executed, enabled, log_rows=None):
    assert dest in d, f"{dest} нет в плане"
    r = d[dest]
    label = f"{r['source']} -> {dest}"
    assert r["executed"] == executed and r["enabled"] == enabled, \
        f"{label}: executed={r['executed']} enabled={r['enabled']}, ожидалось {executed}/{enabled}"
    if log_rows is not None:
        assert r["log_rows"] == log_rows, f"{label}: записей в exec_log {r['log_rows']}, ожидалось {log_rows}"


def complete_full():
    """complete: ошибка любого входа отключает зависимых до запуска.
    vw_ams_collection_event -> smpl_dwh.ams_collection_event отключён из-за ошибки payment:
    enabled=false, executed=null, записи в exec_log нет."""
    d = results(run("complete"))
    plan_is(d, ALL)
    expect(d, AMS, None, False, log_rows=0)
    expect(d, PAYMENT, "error", True)
    expect(d, DWH_DEBT, "error", True)
    expect(d, DWH_CE, "done", True)
    assert sum(r["executed"] == "done" for r in d.values()) == 11


def any_full():
    """any: зависимый отключается, только если «упали» ВСЕ входы.
    vw_ams_collection_event -> smpl_dwh.ams_collection_event остаётся enabled,
    доходит до последней волны и падает сам (запись в exec_log есть)."""
    d = results(run("any"))
    plan_is(d, ALL)
    expect(d, AMS, "error", True, log_rows=1)
    assert sum(r["executed"] == "done" for r in d.values()) == 11


def dests_stop():
    """--dests: не генерировать поток после указанных назначений.
    План останавливается после sa-загрузок: StrtF + usp_sa_load_* -> smpl_dwh.sa_*
    (+ payment, у него нет зависимостей — он всегда стартовый)."""
    d = results(run("complete", dests=[(SA_CE, "f"), (SA_DEBT, "f")]))
    plan_is(d, {STRT_CE, STRT_DEBT, PAYMENT, SA_CE, SA_DEBT})


def procs_filter():
    """--procs: только процесс Collection. payment (процесс Main) вне плана;
    ams выпадает сам: complete требует все входы в батче, а dwh_payment не в батче."""
    d = results(run("complete", procs=["Collection"]))
    plan_is(d, ALL - {PAYMENT, AMS})
    expect(d, DWH_DEBT, "error", True)
    assert sum(r["executed"] == "done" for r in d.values()) == 11


def start_ids_debt():
    """--start-ids: старт с указанных точек вместо deps-null стартов.
    Только debt-ветка от usp_sa_load_contact_debt -> smpl_dwh.sa_debt.
    smpl_dwh.sa_debt -> smpl_dwh.h_debt error: REP_DATE NOT NULL, а StrtF не запускался → rep-дата NULL."""
    d = results(run("complete", start_ids=[SA_DEBT_ID]))
    plan_is(d, {SA_DEBT, H_DEBT, SRS_DEBT, GLB_DEBT, DWH_DEBT})
    expect(d, H_DEBT, "error", True)
    expect(d, DWH_DEBT, "error", True)


def id_horizon():
    """id-горизонт: exec_id строит cond_col between id and id_end вместо дат.
    Точка smpl_dwh.sa_debt -> smpl_dwh.h_debt временно переводится на cond_col='id'
    и горизонт DebtIds [20, 30]; синтетические строки sa_debt id 10/20/30/40.
    В h_debt попадают только строки источника в диапазоне (устаревшая строка id=20
    заменяется), строки вне диапазона не трогаются. Затем id_end=null открывает
    верхнюю границу (bigint max)."""
    h_id = None
    with _conn() as conn:
        h_id = conn.execute("select id from ssdf.flow where dest = %s and type = 'V'", (H_DEBT,)).fetchone()["id"]
        conn.execute("insert into ssdf.horizon (name, id, id_end) values ('DebtIds', 20, 30)")
        conn.execute("update ssdf.flow set cond_col = 'id', horizon = 'DebtIds' where id = %s", (h_id,))
        conn.execute("""
            insert into smpl_dwh.sa_debt (id_batch, LoadDate, REP_DATE, id, dt, comment, amount)
            select 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, i, CURRENT_TIMESTAMP, 'id-horizon test', 1
            from unnest(array[10, 20, 30, 40]) i
        """)
        conn.execute("""
            insert into smpl_dwh.h_debt (id_batch, LoadDate, REP_DATE, id, dt, comment, amount)
            values (0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 20, CURRENT_TIMESTAMP, 'stale', 1),
                   (0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 1, CURRENT_TIMESTAMP, 'keep', 1)
        """)
    try:
        def h_cmd(b):
            with _conn() as conn:
                return conn.execute("select command from ssdf.exec_log where id_batch = %s and id = %s",
                                    (b, h_id)).fetchone()["command"]

        def h_count(cond):
            with _conn() as conn:
                return conn.execute(f"select count(*) as n from smpl_dwh.h_debt where {cond}").fetchone()["n"]

        n_low = h_count("id < 20")
        b = run("complete", start_ids=[STRT_DEBT_ID])
        expect(results(b), H_DEBT, "done", True)
        assert "between 20 and 30" in h_cmd(b), f"ожидался числовой фильтр id, получено: {h_cmd(b)}"
        with _conn() as conn:
            n_src = conn.execute("select count(*) as n from smpl_dwh.sa_debt where id between 20 and 30").fetchone()["n"]
        assert h_count("id between 20 and 30") == n_src, "h_debt в диапазоне должен совпадать с источником"
        assert h_count("comment = 'stale'") == 0, "устаревшая строка в диапазоне должна быть заменена"
        assert h_count("id in (10, 40)") == 0, "строки вне диапазона не должны копироваться"
        assert h_count("id < 20") == n_low, "строки ниже диапазона не должны трогаться"

        with _conn() as conn:
            conn.execute("update ssdf.horizon set id_end = null where name = 'DebtIds'")
        b = run("complete", start_ids=[STRT_DEBT_ID])
        expect(results(b), H_DEBT, "done", True)
        assert "between 20 and 9223372036854775807" in h_cmd(b), f"ожидалась открытая верхняя граница, получено: {h_cmd(b)}"
        with _conn() as conn:
            n_src = conn.execute("select count(*) as n from smpl_dwh.sa_debt where id >= 20").fetchone()["n"]
        assert h_count("id >= 20") == n_src, "с открытой границей h_debt >= 20 должен совпадать с источником"
        assert h_count("id = 10") == 0
        assert h_count("id < 20") == n_low
    finally:
        with _conn() as conn:
            conn.execute("update ssdf.flow set cond_col = 'dt', horizon = 'Collection' where id = %s", (h_id,))
            conn.execute("delete from ssdf.horizon where name = 'DebtIds'")
            conn.execute("delete from smpl_dwh.sa_debt where id between 10 and 40")
            conn.execute("delete from smpl_dwh.h_debt where id between 10 and 40 or comment = 'keep'")


def partial_refresh():
    """Разница any/complete в составе плана при частичном запуске — на ЧИСТОМ
    состоянии (watermarks null, принуждения по дате нет, работает только политика).
    Старт с StrtF debt: any пересобирает vw_dwh_collection_event -> smpl_dwh.dwh_collection_event
    (достаточно любого входа в батче), complete — нет (не все входы в батче)."""
    d = results(run("any", start_ids=[STRT_DEBT_ID]))
    assert DWH_CE in d, "any: dwh_collection_event должен быть в плане"
    reset()
    d = results(run("complete", start_ids=[STRT_DEBT_ID]))
    plan_is(d, {STRT_DEBT, SA_DEBT, H_DEBT, SRS_DEBT, GLB_DEBT, DWH_DEBT})


def clean_model_force():
    """Чистая модель: точка грузится ПРИНУДИТЕЛЬНО, если её отчётная дата повышается
    (∃ вход впереди watermarks выхода), даже в complete и даже если не все входы в батче.
    После полного прогона debt-ветка обновляется (StrtF debt даёт новую дату) →
    vw_dwh_collection_event -> smpl_dwh.dwh_collection_event принудительно в плане complete,
    хотя collection-входы не в батче (старый complete его не брал)."""
    run("complete")
    d = results(run("complete", start_ids=[STRT_DEBT_ID]))
    assert DWH_CE in d, "complete: dwh_collection_event должен быть принуждён повышением даты"
    expect(d, DWH_CE, "done", True)


def no_rep_dttm():
    """--no-rep-dttm: watermarks по-прежнему ЗАПИСЫВАЮТСЯ (exec_id всегда пишет
    flow_rep_dttm/clc), но не учитываются в расчёте зависимостей — только точки батча.
    После полного прогона + обновления debt-ветки: старт с StrtF collection
    без watermarks не тянет dwh_collection_event (debt-входы не в батче), с watermarks — тянет."""
    run("complete")
    run("complete", start_ids=[STRT_DEBT_ID])
    b = run("complete", start_ids=[STRT_CE_ID], use_rep_dttm=False)
    d = results(b)
    assert DWH_CE not in d, "no-rep-dttm: dwh_collection_event не должен быть в плане"
    with _conn() as conn:
        n = conn.execute("select count(*) as n from ssdf.flow_rep_dttm_clc where id_batch = %s", (b,)).fetchone()["n"]
    assert n > 0, "журнал flow_rep_dttm_clc должен заполняться и при --no-rep-dttm"
    d = results(run("complete", start_ids=[STRT_CE_ID]))
    assert DWH_CE in d, "с watermarks dwh_collection_event должен быть в плане"


def override_any_in_complete():
    """--override: точка any в complete-батче. --procs Collection (payment вне плана):
    complete требует все входы → ams обычно выпадает; override ams='any' →
    vw_ams_collection_event -> smpl_dwh.ams_collection_event в плане (достаточно dwh_collection_event),
    доходит и падает сам (дыра легенды). Адресация NAME:TIER."""
    d = results(run("complete", procs=["Collection"],
                    override=[{"point": f"{AMS}:f", "policy": "any"}]))
    assert AMS in d, "override any: ams должен быть в плане complete-батча"
    expect(d, AMS, "error", True, log_rows=1)


def override_complete_in_any():
    """--override: точка complete в any-батче. --procs Collection: any обычно берёт ams
    (достаточно dwh_collection_event); override ams='complete' → ams выпадает (payment не в батче).
    Адресация по id (14 = ams_collection_event)."""
    d = results(run("any", procs=["Collection"],
                    override=[{"point": 14, "policy": "complete"}]))
    assert AMS not in d, "override complete: ams не должен быть в плане any-батча без payment"


def override_quorum():
    """--override: кворум — подмножество deps, достаточное для перезапуска.
    complete, старт с StrtF debt: dwh_collection_event обычно выпадает (не все входы в батче);
    кворум [srs_debt, glb_debt] ⊆ фронта → точка в плане. deps кворума: NAME:TIER и id (10 = glb_debt)."""
    d = results(run("complete", start_ids=[STRT_DEBT_ID],
                    override=[{"point": f"{DWH_CE}:f", "policy": [f"{SRS_DEBT}:f", 10]}]))
    assert DWH_CE in d, "кворум: dwh_collection_event должен быть в плане по достаточным deps"


def sync_object_deps():
    """sync_object=true: все предыдущие стадии объекта динамически добавляются в deps
    (можно не указывать при регистрации). Проверка на vw_flow_1/vw_flow без исполнения:
    стадия 1 без входов остаётся корнем (deps null), стадии 2/3 получают предыдущие стадии,
    порядок vw_ordr растёт по цепочке. sync_object=false deps не меняет."""
    with _conn() as conn:
        conn.execute("""
            insert into ssdf.flow (type, process, priority, source, dest, dest_tier, deps, sync_object)
            values ('V', 'SyncTest', 100, 'smpl_dwh.vw_tmp_sync1', 'smpl_dwh.tmp_sync', 1, null, false),
                   ('V', 'SyncTest', 100, 'smpl_dwh.vw_tmp_sync2', 'smpl_dwh.tmp_sync', 2, null, true),
                   ('V', 'SyncTest', 100, 'smpl_dwh.vw_tmp_sync3', 'smpl_dwh.tmp_sync', 3, null, true)
        """)
    try:
        with _conn() as conn:
            rows = {r["dest_tier"]: r for r in conn.execute("""
                select dest_tier, deps is null as is_root,
                       (select coalesce(array_agg(d.name || ':' || rtrim(d.tier)), ARRAY[]::text[])
                        from unnest(deps) d) as deps
                from ssdf.vw_flow_1 where dest = 'smpl_dwh.tmp_sync'
            """).fetchall()}
            assert rows[1]["is_root"], "стадия 1 без входов должна остаться корнем (deps null)"
            assert {tuple(s.rsplit(":", 1)) for s in rows[2]["deps"]} == {("smpl_dwh.tmp_sync", "1")}
            assert {tuple(s.rsplit(":", 1)) for s in rows[3]["deps"]} == {("smpl_dwh.tmp_sync", "1"), ("smpl_dwh.tmp_sync", "2")}
            ordr = {r["dest_tier"]: r["vw_ordr"] for r in conn.execute(
                "select dest_tier, vw_ordr from ssdf.vw_flow where dest = 'smpl_dwh.tmp_sync'").fetchall()}
            assert ordr == {1: 1, 2: 2, 3: 3}, f"порядок стадий по цепочке deps: {ordr}"
    finally:
        with _conn() as conn:
            conn.execute("delete from ssdf.flow where process = 'SyncTest'")


def excls_exclude():
    """--excls: исключение точек (условие пофикшено против инверсии в оригинальном ssdf.exec_flow).
    Кейс 1: исключить vw_main_dwh_payment -> smpl_dwh.dwh_payment — ams выпадает сам (complete: нет входа).
    Кейс 2: исключить usp_srs_collection_event -> smpl_dwh.srs_collection_event — проверка фильтра и в замыкании:
    точка не возвращается через зависимости, glb/dwh_collection_event и ams выпадают следом."""
    d = results(run("complete", excls=[(PAYMENT, "f")]))
    plan_is(d, ALL - {PAYMENT, AMS})
    expect(d, DWH_DEBT, "error", True)
    reset()
    d = results(run("complete", excls=[(SRS_CE, "f")]))
    plan_is(d, ALL - {SRS_CE, GLB_CE, DWH_CE, AMS})
    expect(d, PAYMENT, "error", True)
    expect(d, DWH_DEBT, "error", True)


def admin_fault():
    """Админ-закрытие зависших running после системного сбоя (оба варианта).
    Имитация: usp_sa_load_* -> smpl_dwh.sa_* батча 999 остались running без живого потока.
    SQL: ssdf.list_running() нумерует, ssdf.close_running(array[num]) закрывает в error/'system fault';
    Python: ssdf_admin_clean_err_tail.close_running(conn, [0]) закрывает все оставшиеся.
    Фантомная running-запись exec_log тоже закрывается."""
    with _conn() as conn:
        conn.execute("""
            insert into ssdf.batch_log (id_batch, id, vw_ordr, vw_ordr_max, priority, loaddate, executed, startdate)
            select 999, id, vw_ordr, vw_ordr_max, priority, CURRENT_TIMESTAMP, 'running', CURRENT_TIMESTAMP
            from ssdf.vw_flow where dest in (%s, %s)
        """, (SA_CE, SA_DEBT))
        conn.execute("""
            insert into ssdf.exec_log (id_batch, id, startdate, executed, command)
            select 999, id, CURRENT_TIMESTAMP, 'running', 'phantom'
            from ssdf.flow where dest = %s
        """, (SA_CE,))
        rows = conn.execute("select * from ssdf.list_running()").fetchall()
        assert [r["num"] for r in rows] == [1, 2]
        assert {r["dest"] for r in rows} == {SA_CE, SA_DEBT}
        closed = conn.execute("select * from ssdf.close_running(array[%s])", (rows[0]["num"],)).fetchall()
        assert len(closed) == 1 and closed[0]["dest"] == rows[0]["dest"]
        r = conn.execute("select executed, _sqlerrm from ssdf.batch_log where id_batch = 999 and id = %s",
                         (rows[0]["id"],)).fetchone()
        assert r["executed"] == "error" and r["_sqlerrm"] == "system fault"
        r = conn.execute("select executed, _sqlerrm, enddate from ssdf.exec_log where id_batch = 999 and id = %s",
                         (rows[0]["id"],)).fetchone()
        assert r["executed"] == "error" and r["_sqlerrm"] == "system fault" and r["enddate"] is not None
        closed = ssdf_admin_clean_err_tail.close_running(conn, [0])
        assert len(closed) == 1 and closed[0]["dest"] == rows[1]["dest"]
        assert conn.execute("select count(*) as n from ssdf.batch_log where id_batch = 999 and executed = 'running'").fetchone()["n"] == 0
        assert ssdf_admin_clean_err_tail.close_running(conn, [0]) == []
        conn.execute("delete from ssdf.exec_log where id_batch = 999")
        conn.execute("delete from ssdf.batch_log where id_batch = 999")


def max_concurrency(batches):
    """Максимум одновременно исполнявшихся точек по интервалам exec_log."""
    with _conn() as conn:
        r = conn.execute("""
            select max(c) as mx from (
                select (select count(*) from ssdf.exec_log l2
                        where l2.id_batch = any(%s)
                          and l2.startdate <= l1.startdate
                          and coalesce(l2.enddate, l2.startdate) > l1.startdate) c
                from ssdf.exec_log l1 where l1.id_batch = any(%s)
            ) t
        """, (batches, batches)).fetchone()
        return r["mx"] or 0


def parallel_limit_one():
    """max_parallel_points=1: точки строго последовательны (хвосты подхватываются
    после каждого завершения), результат complete-прогона не меняется."""
    with _conn() as conn:
        conn.execute("insert into ssdf.setting values ('max_parallel_points', '1'), ('max_parallel_points_polling', '1')")
    b = run("complete")
    d = results(b)
    plan_is(d, ALL)
    expect(d, AMS, None, False, log_rows=0)
    expect(d, PAYMENT, "error", True)
    expect(d, DWH_DEBT, "error", True)
    assert sum(r["executed"] == "done" for r in d.values()) == 11
    assert max_concurrency([b]) == 1, "при лимите 1 точки не должны пересекаться во времени"


def parallel_limit_two():
    """max_parallel_points=2: не более двух точек одновременно, результат тот же."""
    with _conn() as conn:
        conn.execute("insert into ssdf.setting values ('max_parallel_points', '2'), ('max_parallel_points_polling', '1')")
    b = run("complete")
    d = results(b)
    plan_is(d, ALL)
    expect(d, AMS, None, False, log_rows=0)
    assert sum(r["executed"] == "done" for r in d.values()) == 11
    mc = max_concurrency([b])
    assert 1 <= mc <= 2, f"ожидалось не более 2 одновременных точек, получено {mc}"


def two_dispatchers_limit():
    """Два параллельных диспетчера, глобальный лимит 1: оба батча выполняются,
    суммарно не более одной точки одновременно (ожидание слотов через поллинг)."""
    with _conn() as conn:
        conn.execute("insert into ssdf.setting values ('max_parallel_points', '1'), ('max_parallel_points_polling', '1')")
    batches, errors = [], []

    def worker():
        try:
            batches.append(run("complete"))
        except Exception as e:
            errors.append(e)

    ts = [threading.Thread(target=worker) for _ in range(2)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert not errors, f"диспетчер упал: {errors}"
    assert len(batches) == 2 and batches[0] != batches[1], "ожидались два разных батча"
    for b in batches:
        d = results(b)
        plan_is(d, ALL)
        assert sum(r["executed"] == "done" for r in d.values()) == 11
    assert max_concurrency(batches) == 1, "глобальный лимит 1 нарушен двумя диспетчерами"


SCENARIOS = [complete_full, any_full, dests_stop, procs_filter,
             start_ids_debt, id_horizon, partial_refresh, clean_model_force, no_rep_dttm,
             override_any_in_complete, override_complete_in_any, override_quorum, sync_object_deps,
             excls_exclude, admin_fault, parallel_limit_one, parallel_limit_two, two_dispatchers_limit]


def main():
    global RESET, CONNINFO
    p = argparse.ArgumentParser(description="Прогоны диспетчера ssdf.py на demo-легенде")
    p.add_argument("--no-reset", action="store_true",
                   help="не очищать лог-таблицы ssdf между прогонами (ожидания рассчитаны на чистое состояние)")
    args = p.parse_args()
    CONNINFO = load_conninfo(args)
    CONNINFO.setdefault("dbname", "demo")
    RESET = not args.no_reset
    logging.basicConfig(level=logging.WARNING)
    failed = []
    for fn in SCENARIOS:
        reset()
        try:
            fn()
        except (AssertionError, KeyError) as e:
            failed.append(fn.__name__)
            print(f"FAIL {fn.__name__}: {e}")
        else:
            print(f"PASS {fn.__name__}")
    print(f"{len(SCENARIOS) - len(failed)}/{len(SCENARIOS)} PASS")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
