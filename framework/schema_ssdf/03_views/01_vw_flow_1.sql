DROP VIEW IF EXISTS ssdf.vw_flow_1 CASCADE;

-- deps augmented with the implicit previous-stage deps when sync_object is set:
-- every earlier stage of the same dest becomes a dependency (may be omitted at
-- registration). Injected here once so ordering/closure/propagation/readiness
-- and rep-date all see the same effective deps. Empty result stays NULL so a
-- first stage with no inputs remains a root.
CREATE OR REPLACE VIEW ssdf.vw_flow_1 AS
SELECT
    f.id, f.type, f.process, f.horizon,
    CASE WHEN f.sync_object THEN
        nullif(
            coalesce(f.deps, ARRAY[]::ssdf.point[]) ||
            coalesce((
                SELECT array_agg((p.dest, p.dest_tier::char(2))::ssdf.point)
                FROM ssdf.flow p
                WHERE p.dest = f.dest AND p.dest_tier < f.dest_tier
            ), ARRAY[]::ssdf.point[]),
            ARRAY[]::ssdf.point[]
        )
    ELSE f.deps END AS deps,
    f.priority, f.source, f.dest, f.dest_tier, f.cond_col, f.rep_dttm_col, f.sync_object,
    CASE
        WHEN dense_rank() OVER (PARTITION BY f.dest ORDER BY f.dest_tier DESC) = 1 THEN 'f'
        ELSE f.dest_tier::char(2)
    END AS dest_tier_f
FROM ssdf.flow f;
