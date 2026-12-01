DROP TABLE IF EXISTS ssdf.flow CASCADE;

CREATE TABLE ssdf.flow (
    id int NOT NULL GENERATED ALWAYS AS IDENTITY,
    type char(7) NOT NULL,
    process varchar(100) NOT NULL,
    horizon varchar(100) REFERENCES ssdf.horizon(name),
    deps ssdf.point[],
    priority smallint NOT NULL,
    source varchar(100) NOT NULL,
    dest varchar(100) NOT NULL,
    dest_tier smallint NOT NULL,
    cond_col varchar(100),
    rep_dttm_col varchar(100),
    -- when true, all previous stages of the same dest are implicit deps
    -- (added dynamically in vw_flow_1); they may be omitted from deps
    sync_object boolean NOT NULL DEFAULT false,
    -- a point is uniquely its NAME:TIER (one builder per stage); deps/source
    -- may still combine many inputs. Makes NAME:TIER addressing unambiguous.
    CONSTRAINT flow_dest_tier_uniq UNIQUE (dest, dest_tier)
);
