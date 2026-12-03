# ssdf — план работ

Зафиксировано 2026-11-23, обновлено 2026-12-04. Раздел «Кандидаты» — на рассмотрение пользователя, не утверждён.

## Принято

1. **Довести легенду example до ума**: недостающие объекты
   `smpl_dwh.vw_main_dwh_payment -> smpl_dwh.dwh_payment`, `smpl_dwh.vw_dwh_debt -> smpl_dwh.dwh_debt` (+ `cond_col`),
   `smpl_dwh.vw_ams_collection_event -> smpl_dwh.ams_collection_event`.
2. **Роли БД** (спроектировать + grant-скрипт; суперюзер не нужен никому):
   - **юзер фреймворка** (гоняет лаунчер): `TEMP` на БД (по умолчанию); `SELECT` на `ssdf.flow`,
     `ssdf.horizon`, `ssdf.setting`, `ssdf.vw_flow*`, `ssdf.vw_dest_rep_dttm`; `SELECT/INSERT/UPDATE` на `ssdf.batch_log`,
     `ssdf.exec_log`, `ssdf.dbg`, `ssdf.flow_rep_dttm`, `ssdf.flow_rep_dttm_clc`; `EXECUTE` на `ssdf.exec_id`,
     `ssdf.list_running`, `ssdf.close_running`.
     Без `CREATE` на схемы. Advisory-локи прав не требуют.
   - **админ фреймворка**: всё юзерское + чистка истории логов (`DELETE`/`TRUNCATE` на
     `ssdf.batch_log`, `ssdf.exec_log`, `ssdf.dbg`, `ssdf.flow_rep_dttm_clc`; `ssdf.flow_rep_dttm` —
     текущее состояние, не история: сбрасывать отдельно и осторожно).
   - **роль-[эквивалент-]владельца example**: одна максимальная роль, владеет объектами примера
     (схема `smpl_dwh`, таблицы/процедуры/представления + записи потока примера); юзеры просто
     добавляются в неё (`GRANT role TO user`) и гоняют фреймворк на примере; дополнительно
     нужны права юзера фреймворка на `ssdf`.
3. **Переименовать `Collection` → `some` в примере** (объём уточнить: только имена
   process/horizon или все объекты ветки collection).
4. **Проверка флоу на зацикливание.** Граф зависимостей (`ssdf.flow.deps`) должен быть ацикличен;
   цикл (в т.ч. самозависимость) сейчас не детектируется: достижимый от корней цикл уводит
   рекурсивный `ssdf.vw_flow_2` в бесконечную рекурсию, недостижимый — молча выпадает из
   `ssdf.vw_flow` (точки теряются из плана); в планировщике готовности точки цикла навсегда
   остаются pending (батч молча не доделывается). Добавить fail-fast проверку с понятной
   ошибкой (список точек цикла): при планировании в лаунчере и/или диагностический SQL
   (рекурсивный CTE с `CYCLE`-детекцией, PG14+). Тест-сценарий: зарегистрированный цикл →
   ожидаемая ошибка, без зависания.
5. **Переход на эффективный алгоритм** — состояние: **в процессе**.
   Замена рекурсивного `ssdf.vw_flow` на линейный расчёт глубины в Python (O(V+E)).
   Проблема: `vw_flow_2` перечисляет **все пути от корней** (~2^N на плотных deps),
   а `vw_flow` исполняет рекурсию **дважды** (`vw_ordr_max` self-join) — экспоненциальный
   рост. Замеры 2026-12-04 (ПК, бюджет 5 с): вью — prev5/all_prev ~19–20 точек,
   цепочка ~1030; Python (`graphlib.TopologicalSorter` Кан + DP) — prev5 ~136 000,
   рост линейный (~3.4·10⁻⁵ с/точку), предел упирается в передачу/разбор строк.
   - Сделано: `framework/python/ssdf2.py` (копия лаунчера, оригинал `ssdf.py` сохранён):
     `_compute_depth` (Кан + DP поверх `vw_flow_1`, семантика `vw_flow` сохранена —
     достижимость от корней, `vw_ordr` = макс. путь, `vw_ordr_max` = min глубины потомков − 1;
     цикл → fail-fast `ValueError`, смыкается с п. 4). `PLAN_ORDER_SQL` берёт глубину из
     session-local `tmp_depth`; `EXCLUDE_NEXT_SQL` / `READY_CANDIDATES_SQL` / финальный select
     переведены на `vw_flow_1` (глубина там не нужна, `vw_ordr` хранится в `batch_log`).
   - Тесты: корректность глубины **19/19** против вью; базовый прогон ssdf2 — **18/18**
     (сценарии `all_execs` с подменой диспетчера). Бенчмарки и тесты: `example/bench/`
     (`depth_sql`/`depth_py`, `test_correctness`, `bench`, `bench_py`, `test_launcher2`, README).
   - Застейджено в git, **без коммита**. Временная БД `ssdf_vw_bench` жива (demo/prod не тронуты).
   - Осталось: решить судьбу `ssdf.py` и вью `vw_flow`/`vw_flow_2` (install.sh ставит только
     `ssdf.py`, ssdf2 пока repo-only; `vw_flow` ещё используется тестами напрямую —
     `sync_object_deps`, `admin_fault`); прогон ssdf2 на рабочих БД и установка.

## Кандидаты (на рассмотрение)

- **Судьба `_use_rep_dttm` / `--no-rep-dttm`.** Пользователь сомневается в нужности. Флаг не влияет
  на запись rep-дат (они пишутся всегда), только исключает watermarks из расчёта зависимостей.
  На полных прогонах от StrtF он ничего не меняет (всё и так в батче); работает лишь при частичных
  прогонах между батчами. Решить: оставить или убрать.
- **`exec_log.row_count = 0` у P-точек** (`GET DIAGNOSTICS ROW_COUNT` после `CALL` всегда 0) —
  починить или убрать смысл колонки.
- **Судьба SQL-пути исполнения — частично решено (2026-11-23):** `df.exec_flow` /
  `df.exec_batch_from_id` лежат в `framework/schema_ssdf/05_procedures/!ARCHIVE/`
  (оригинальный код как референс на случай ошибок в рерайте, не устанавливаются);
  README Python-first, расширения PostgreSQL не требуются. `df.find_free_job`
  (cron-слоты) удалён из репозитория (725a078). Осталось: окончательное удаление
  архива (когда рерайт проверен временем).

## Сделано (последнее)

- 2026-11-22: Python-диспетчер `framework/python/ssdf.py` — клиентские потоки вместо pg_cron
  (+2 мин уходит), advisory lock только вокруг переходов состояния `batch_log`, `df.exec_id`
  остаётся SQL. Оригинальные SQL-процедуры сохранены.
- 2026-11-23: инверсия `_excls` исправлена и в Python, и в SQL `df.exec_flow` (проверено).
- 2026-11-23: тесты `example/test/python/all_execs.py` — 8 сценариев, 8/8 PASS; опция `--no-reset`;
  скрипты работают и из репозитория, и из `/opt/ssdf` (тест во вложенном `test/example/`).
- 2026-11-23: установщик `install.sh` в корне (`/opt/ssdf`; нужен системный `python-psycopg`
  из pacman) и `uninstall.sh`. Скрипты ставятся **исполняемыми .py** (shebang + exec bit),
  запуск явный: `/opt/ssdf/ssdf.py --mode strict`. Опция `--path` — симлинки с теми же .py-именами
  в `/usr/local/bin` (уже в PATH любого шелла, включая fish; правки PATH/profile не нужны):
  `ssdf.py` из любой папки. Без `--path` симлинки убираются. profile.d не используется
  (fish его не читает). Прочие опции: `--with-example` (применить `example/install.sql` к БД
  от имени SUDO_USER; требует установленного framework), `--dbname`. Тест ставится в
  `/opt/ssdf/test/example/` (требует example-ХД), запуск `/opt/ssdf/test/example/all_execs.py`.
- 2026-11-23: убраны устаревшие комментарии в `03/04_usp_sa_load_*` (rep date больше не выводится
  из данных — только StrtF порождает, остальные наследуют min входов); `_data_rep`/`_ok` в `exec_id`
  уже отсутствовали. README deploying переведён на `framework/install.sql` + `example/install.sql`.
- 2026-11-23: админ-закрытие зависших running после системного сбоя (классификация пользователя:
  пользовательские ошибки SQL-workload ловит `df.exec_id` сам; системный сбой — сеть/ребут/сбой
  ssdf — закрывается вручную, больше ничего): Python `framework/python/ssdf_admin_clean_err_tail.py`
  (интерактив: список running с номерами, 0 — все, пусто — отмена; команда
  `ssdf_admin_clean_err_tail` — переименован пользователем: админ-скриптов может быть несколько)
  + SQL `df.list_running()` / `df.close_running(int[])`. Закрытие: `batch_log.executed='error'`,
  `_sqlerrm='system fault'`; фантомные running-записи `exec_log` тоже закрываются, реальная
  история done/error сохраняется. Тест-сценарий `admin_fault`, 9/9 PASS системным python3
  (пользователь поставил python-psycopg). install.sh/uninstall.sh обновлены.
- 2026-11-23: ревью пользовательского рефакторинга (админ-скрипт переименован в
  `ssdf_admin_clean_err_tail.py`, тест в installed-layout перенесён в `test/example/`):
  починены `import` в `all_execs.py`, поиск `ssdf.py` для нового layout, `uninstall.sh`, README.
  README deploying: install.sql запускать из своих каталогов (`\i` с относительными путями).
  9/9 PASS в обоих layout (репозиторий и имитация /opt/ssdf).
- 2026-11-23: память разделена на теорию (tracked: `.memory/MEMORY.md`, `project/ssdf-dev-state.md`)
  и машинное состояние (untracked: `project/ssdf-local-machine.md`, глушится `.gitignore`);
  `QWEN.md` tracked; `.venv` удалён (системный python-psycopg). Репозиторий публичный —
  в tracked-памяти «кухни» нет.
- 2026-11-23: архивация SQL-пути (см. кандидаты) + README переписан: Python-лаунчер основной,
  зависимости по именам библиотек (PostgreSQL, Python 3 + psycopg v3), чистка хвостов
  документирована в обоих вариантах (Python-скрипт + SQL-функции), обоснование лаунчера —
  архитектурные проблемы pg_cron/pg_background (+2 мин, background workers, preload).
  Целостность `install.sql` проверена (все `\i`-цели существуют), 9/9 PASS.
- 2026-11-24: **SQL-установка осознанно ручная** (решение пользователя: ETL-щик почти админ,
  сложный установщик мешает при проблемах; pass-through флагов psql обсуждён и отклонён).
  `install.sh` — только Python-файлы (`--with-example`/`--dbname` убраны), БД не трогает.
  README переосмыслен целиком (не «питон в конце»): deploying (ручной psql + оговорка про
  peer/trust и права обычной роли) → concept → launcher → examples → admin.
  Роли БД и Collection→some добавлены в «Принято» (п. 5–6).
- 2026-11-26: **Гонка `id_batch = max+1` исправлена** — только Python-лаунчер:
  в `exec_flow` выбор номера и вставка плана обёрнуты в
  `pg_advisory_lock(hashtext('ssdf_batch_id'))` (`BATCH_LOCK_NAME`), снятие сразу после
  вставки — SQL-нагрузка под локом не выполняется. Воспроизведено до фикса: 10 параллельных
  диспетчеров → 8 номеров, batch 3 склеен из 3 планов (42 строки), точки первой волны
  выполнены трижды, воркеры упали `CardinalityViolation` на `WAVE_BUSY_SQL` (скалярный
  подзапрос по дублям (id_batch,id)), 33 строки батча брошены. После фикса: 10/10 разных
  номеров по 14 строк, без падений; 9/9 PASS. SQL-архив не тронут.
- 2026-11-26: **`uninstall.sql` — SQL-деинсталляторы** зеркально `install.sql`:
  `example/uninstall.sql` (delete записей примера из `df.flow`/`df.horizon`, затем drop `dwh`
  cascade), `framework/uninstall.sql` (drop `df` cascade; предупреждение про логи/историю
  в комментарии). Порядок: example → framework. README deploying дополнен. Проверено
  на временной БД (полный цикл install → uninstall; рабочая demo не тронута): 14 точек
  и 2 горизонта удалены, схемы сняты каскадом, временная БД удалена.
- 2026-11-26: **Переименование схем: `df` → `ssdf`, `dwh` → `smpl_dwh`** (имя example-схемы
  уточнено пользователем: `smpl_dwh` вместо намечавшегося `stdwh`). Сквозная замена
  в SQL/Python/README/тестах; каталоги `framework/schema_ssdf`, `example/schema_smpl_dwh`
  (git mv); архив `!ARCHIVE` переехал вместе с каталогом, содержимое не тронуто.
  Проверено на временной БД: установка, 9/9 PASS, полный цикл деинсталляции.
  Рабочая demo мигрирована в тот же день (drop df/dwh, установка ssdf/smpl_dwh) — 9/9 PASS на demo.
- 2026-11-29: **Ревью и фикс коммита fa15b9f «Настройка имени БД. Qwen local.» (бывшие п. 1/8).**
  Найдено: битая `\i schema_ssdf/04_functions/05_get_dbname.sql` (файл не создан — установка
  падала); мёртвый сид `default_dbname='demo'` в `ssdf.setting` (никто не читает, противоречит
  отказу от дефолта); устаревший README («default demo»). Исправлено: `\i` и сид убраны,
  `ssdf.setting` оставлена под серверные настройки (п. 1), устаревший комментарий про
  find_free_job убран; схема `dh` не заводится. Дефолт подключения — клиентский (запись ниже).
  Локальная demo мигрирована (drop df/dwh cascade → ssdf/smpl_dwh): полный strict —
  11 done / dwh_payment+dwh_debt error / ams disabled; 9/9 PASS; CLI-смоук обоих скриптов.
- 2026-11-29: **Конфиг подключения и мульти-установки (концепция пользователя).**
  Одна установка использует дефолтное подключение из своего конфига или любое указанное.
  `ssdf.toml` (`[connection]` dbname/host/port/user) рядом со скриптами; разрешение:
  CLI-флаги > конфиг > libpq env (`PGDATABASE`/`PGSERVICE`); `--dbname` необязательный,
  дефолта `demo` нет. Общий модуль `ssdf_conn.py` (tomllib → Python 3.11+).
  `install.sh [name]` → `/opt/ssdf/<name>` (без имени — `default`); флаги
  `--dbname/--host/--port/--user` пишут конфиг инстанса (иначе существующий сохраняется /
  создаётся шаблон); `--path`: default → `ssdf.py`/`ssdf_admin_clean_err_tail.py`,
  именованный `foo` → `ssdf_foo.py`/`ssdf_admin_clean_err_tail_foo.py`.
  `uninstall.sh [name|--all]` — по инстансам; легаси плоского layout чистится.
  Проверено: 9/9 в layout репозитория и симуляции installed; порядок разрешения
  (конфиг>env, CLI>конфиг, libpq, конфиг через symlink из другого cwd); полный
  strict-прогон через конфиг без `--dbname`. Реальная установка /opt/ssdf — у пользователя (sudo).
- 2026-12-01: **Уточнения мульти-установок и тест на двух БД (пользователь).**
  Шаблон конфига — tracked `framework/python/ssdf.toml` (примеры в комментариях,
  активных значений нет), копируется установщиком в инстанс (существующий конфиг
  сохраняется; флаги установки перезаписывают). Симлинки в bin — только у ОДНОЙ
  установки: имена без суффиксов (`ssdf.py`, `ssdf_admin_clean_err_tail.py`),
  `--path` второго инстанса отвергается, пока первый владеет симлинками;
  остальные инстансы запускаются из своего каталога. `ssdf.setting` — комментарии
  с допустимыми настройками (`max_parallel_points`=4, `max_parallel_points_polling`=5с).
  Тест подключается как лаунчер: конфиг рядом с найденным ssdf.py, иначе demo.
  Подняты 2 БД в кластере: `test` (default-инстанс) и `prod` (инстанс prod).
  Проверено: 9/9 на test из симуляции installed-layout; prod — «долгоживущая»
  (данные скопированы с demo, включая историю батча 1; НИКОГДА не очищать):
  strict-прогон добавил батч 2, батч 1 нетронут; 9/9 в layout репозитория (demo).
- 2026-12-01: **install.sh — интерактивный запрос подключения (пользователь).**
  Без флагов установщик спрашивает dbname/host/port/user: Enter — пропуск значения
  (текущее в скобках сохраняется), всё пропущено — существующий конфиг не трогается /
  копируется шаблон; не-TTY — шаг пропускается; флаги — без вопросов. Проверено
  в песочнице (копия с подменой путей, pty): 8 кейсов — запрос, слияние с существующим
  конфигом, пропуск, флаги, шаблон, не-TTY, отказ `--path` второго инстанса + uninstall
  только своих симлинков, невалидный port.
- 2026-12-01: **max_parallel_points — лимит параллельных точек и возврат к хвостам
  (бывший п. 1, замысел пользователя 2026-11-23).** Walker переписан с волн на готовность
  по зависимостям: точка стартует, когда ни один её вход в батче не ожидает/не бежит
  (блокируют только enabled-входы с executed null/running; error/disabled не блокируют —
  в full-mode точка должна дойти и упасть сама). После КАЖДОГО завершения планировщик
  под advisory-локом пересматривает все pending enabled точки в порядке priority, vw_ordr, id —
  хвосты и следующий уровень в одной очереди, priority решает. Лимит глобальный:
  count running по ВСЕМ батчам (параллельные диспетчеры делят ресурс); настройки читаются
  из `ssdf.setting` при старте (`max_parallel_points`=4, `max_parallel_points_polling`=5с,
  минимум 1). Поллинг: хвосты есть, своих running нет, слоты заняты другими — снять лок,
  sleep, перепроверить. Волновые WAVE_BUSY/NEXT_* и гейт `vw_ordr_max` убраны из
  планировщика (колонка остаётся). Стабы `ssdf.get_for_resource`/`ssdf.wait_for_resource`
  удалены (файлы, install.sql, объекты в demo/test/prod, список EXECUTE в ролях;
  лаунчеру добавлен SELECT на `ssdf.setting`). `exec_id`: `clock_timestamp()` вместо
  `CURRENT_TIMESTAMP` (startdate/enddate были заморожены транзакцией CALL — интервалы
  нулевой длины), enddate пишется и в error-ветке. Тесты: +3 сценария (лимит 1 — строго
  последовательно, лимит 2, два диспетчера с глобальным лимитом 1 через поллинг) —
  12/12 в layout репозитория (demo) и симуляции installed (test); prod: strict-прогон
  добавил батч 3, батчи 1–2 нетронуты.
- 2026-12-01: **`ssdf.horizon`: функционал `id` (бывший п. 2).** V-ветка `ssdf.exec_id`:
  если у горизонта задан `id` или `id_end` — числовой фильтр `cond_col between id and id_end`
  (без кавычек; приоритет над датами, если заданы и те и другие); null-граница открыта
  (min/max bigint). Иначе даты `dttm`/`dttm_end` с дефолтами 1900/2220 как раньше.
  Границы вычисляются один раз (`_cond_lo`/`_cond_hi`), четыре дублированных подзапроса
  убраны. README обновлён. Тест-сценарий `id_horizon`: временный горизонт DebtIds [20,30]
  на точке `smpl_dwh.sa_debt -> smpl_dwh.h_debt` (cond_col='id') — числовой фильтр в
  `exec_log.command`, замена устаревшей строки в диапазоне, строки вне диапазона не
  тронуты, открытая верхняя граница при `id_end=null`; flow и синтетика восстанавливаются
  в finally. Процедура применена к demo/test/prod одним файлом (история prod не тронута).
  13/13 PASS в layout репозитория (demo) и симуляции installed (test).
- 2026-12-01: **Переименование режимов: `strict` → `complete`, `full` → `any`
  (бывший п. 4; имена выбраны пользователем).** Затронуто: значения `--mode` лаунчера
  (choices + валидация `exec_flow`), строковые литералы в портированном SQL
  (`PLAN_NEXT_SQL`/`EXCLUDE_NEXT_SQL`), тесты (сценарии `strict_full`/`full_full` →
  `complete_full`/`any_full`), README, комментарий install.sh. Архив не тронут.
  `batch_log` режим не хранит — история БД (в т.ч. prod) не затронута, миграция не нужна.
  13/13 PASS в layout репозитория (demo) и симуляции installed (test); CLI-смоук:
  старое имя `strict` отвергается argparse.
- 2026-12-02: **«Чистая модель» политики перезагрузки + per-point override + `sync_object`
  (замысел пользователя).** Инвариант: точка грузится ВСЕГДА, если её отчётная дата повышается
  (∃ вход с watermark впереди watermark выхода точки); при неповышении — политика точки.
  `--mode` → `--reload-mode` (CLI + внутренний параметр + SQL-плейсхолдеры `reload_mode`);
  значения `complete`/`any`. Политика per-point: `complete` (все deps в батче) / `any` (любой) /
  **кворум** (массив достаточных deps). `--override` — JSON `[{"point": id|"NAME:TIER",
  "policy": "complete"|"any"|[deps…]}]`, точка и deps кворума по id или NAME:TIER; лаунчер
  резолвит в jsonb (валидация: кворум ⊆ deps), CTE `ov` в `PLAN_NEXT_SQL`/`EXCLUDE_NEXT_SQL`.
  Пропагация ошибок — по той же per-point политике (complete: любой упавший dep; any: все;
  кворум: любой упавший dep кворума); принуждение по дате на пропагацию не распространяется.
  **`UNIQUE (dest, dest_tier)`** (один билдер на стадию) → NAME:TIER адресация однозначна
  (вкл. `f`); гейт фронта `eff_cnt` убран (тривиален при уникальности). Модель стадий: явные
  deps (каждый этап — независимая точка) + opt-in **`sync_object boolean default false`**:
  все предыдущие стадии того же dest — неявные deps, добавляются один раз в `vw_flow_1`
  (`nullif` сохраняет корень у первой стадии без входов); rep-дата `exec_id` переведена с сырой
  `ssdf.flow` на `vw_flow`. Тесты: `partial_refresh` переписан на чистое состояние (без принуждения),
  +5 сценариев (`clean_model_force`, `override_any_in_complete`, `override_complete_in_any`,
  `override_quorum`, `sync_object_deps`) — **18/18** в layout репозитория (demo) и симуляции
  installed (test). Применено к demo/test/prod (ALTER + пересоздание цепочки вьюх + `exec_id`),
  история prod целая (3 батча / 42 строки). Gotcha: psycopg возвращает `ssdf.point[]` как текст —
  deps забираются из SQL как `text[]` пар `name:tier`.
