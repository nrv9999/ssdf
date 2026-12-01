-- Server-side framework settings. No rows are seeded: when a setting is absent,
-- the built-in default applies. Allowed settings:
--   max_parallel_points         — max points running at the same time (default 4);
--                                 when the limit is hit, the dispatcher waits
--   max_parallel_points_polling — how often to re-check the limit, seconds (default 5)
-- Connection defaults are NOT stored here — they are client-side (ssdf.toml
-- next to the launcher scripts).
CREATE TABLE IF NOT EXISTS ssdf.setting (
    settng varchar(100) PRIMARY KEY,
    value text
);
