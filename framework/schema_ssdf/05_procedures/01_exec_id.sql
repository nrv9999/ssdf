DROP PROCEDURE IF EXISTS ssdf.exec_id(bigint, int);

create or replace procedure ssdf.exec_id(in _id_batch bigint, in _id int, out _strt_dt timestamp)
as $$
declare
_type char(7);
_source varchar(1000);
_stf1 varchar(1000);
_stf2 char(2);
_dest ssdf.point;
_cond_col text;
_horizon text;
_cond_lo text;
_cond_hi text;
_dest_id_batch bool = false;
_dest_LoadDate bool = false;
_dest_UPDATE_DTTM bool = false;
_dest_REP_DATE bool = false;
_rep_date timestamp;
_cmd text;
begin

drop table if exists tmp_clmn;

select "type", "source", dest, dest_tier_f, cond_col, horizon into _type, _source, _stf1, _stf2, _cond_col, _horizon from ssdf.vw_flow_1 where id = _id;

_dest = (_stf1, _stf2)::ssdf.point;

SELECT true into _dest_id_batch
FROM information_schema.columns
WHERE table_name = split_part(_dest."name", '.', -1) and table_schema = split_part(_dest."name", '.', -2) and column_name = 'id_batch';

SELECT true into _dest_LoadDate
FROM information_schema.columns
WHERE table_name = split_part(_dest."name", '.', -1) and table_schema = split_part(_dest."name", '.', -2) and column_name = 'loaddate';

SELECT true into _dest_UPDATE_DTTM
FROM information_schema.columns
WHERE table_name = split_part(_dest."name", '.', -1) and table_schema = split_part(_dest."name", '.', -2) and column_name = 'update_dttm';

SELECT true into _dest_REP_DATE
FROM information_schema.columns
WHERE table_name = split_part(_dest."name", '.', -1) and table_schema = split_part(_dest."name", '.', -2) and column_name = 'rep_date';

-- rep date of the inputs: min over deps' watermarks, null until all of them are known
_rep_date = (select case when bool_and(dttm is not null) then min(dttm) end
	from ssdf.vw_dest_rep_dttm where p in (select unnest(deps) from ssdf.vw_flow_1 f where f.id = _id));

if _type = 'StrtF' then
	_cmd = FORMAT('select %s()', _source);
elsif _type = 'P' then
	_cmd = FORMAT('call %s(%s)', _source, _id_batch);
ELSIF _type = 'V' then
	-- id horizon (id/id_end set): numeric bounds, null side opens to bigint min/max;
	-- otherwise datetime bounds with the 1900/2220 defaults
	select case when id is not null or id_end is not null then coalesce(id::text, '-9223372036854775808')
			else '''' || coalesce(dttm, '1900-01-01')::text || '''' end,
		case when id is not null or id_end is not null then coalesce(id_end::text, '9223372036854775807')
			else '''' || coalesce(dttm_end, '2220-01-01')::text || '''' end
	into _cond_lo, _cond_hi
	from ssdf.horizon where "name" = _horizon;

	create temp table tmp_clmn as
	SELECT column_name
	FROM information_schema.columns
	WHERE table_name = split_part(_source, '.', -1) and table_schema = split_part(_source, '.', -2)
		and column_name not in ('id_batch', 'loaddate', 'update_dttm', 'rep_date')
	intersect
	SELECT column_name
	FROM information_schema.columns
	WHERE table_name = split_part(_dest."name", '.', -1) and table_schema = split_part(_dest."name", '.', -2)
		and column_name not in ('id_batch', 'loaddate', 'update_dttm', 'rep_date');

	_cmd = FORMAT('delete from %s
where %s between %s and %s;', _dest."name", _cond_col, _cond_lo, _cond_hi) || '

'
		|| FORMAT('insert into %s(%s%s%s%s%s)
select %s%s%s%s%s
from %s
where %s between %s and %s;', _dest."name", case when _dest_id_batch then 'id_batch, ' else '' end, case when _dest_loadDate then 'LoadDate, ' else '' end
	, case when _dest_UPDATE_DTTM then 'UPDATE_DTTM, ' else '' end, case when _dest_REP_DATE then 'REP_DATE, ' else '' end
	, (select string_agg(column_name, ', ' order by column_name) from tmp_clmn)
	, case when _dest_id_batch then _id_batch::text || ', ' else '' end, case when _dest_loadDate then '''' || CURRENT_TIMESTAMP::text || ''', ' else '' end
	, case when _dest_UPDATE_DTTM then '''' || CURRENT_TIMESTAMP::text || ''', ' else '' end, case when _dest_REP_DATE then '''' || _rep_date::text || ''', ' else '' end
	, (select string_agg(column_name, ', ' order by column_name) from tmp_clmn), _source
	, _cond_col, _cond_lo, _cond_hi);
else
	_cmd = 'select pg_sleep(random()*(10-1)+1);';
end if;

insert into ssdf.exec_log (id_batch, id, startdate, executed, command)
select _id_batch, _id, clock_timestamp(), 'running', _cmd
RETURNING startdate into _strt_dt;

declare _rowcount bigint;
BEGIN

if _type = 'StrtF' then
	EXECUTE _cmd INTO _rep_date;
else
	EXECUTE _cmd;
end if;

GET DIAGNOSTICS _rowcount = ROW_COUNT;

update ssdf.exec_log
set executed = 'done'
	, enddate = clock_timestamp()
	, row_count = _rowcount
where id_batch = _id_batch and id = _id and startdate = _strt_dt;

EXCEPTION
    WHEN OTHERS THEN
		update ssdf.exec_log
		set executed = 'error'
			, enddate = clock_timestamp()
			, _SQLSTATE = SQLSTATE
			, _SQLERRM = SQLERRM
		where id_batch = _id_batch and id = _id and startdate = _strt_dt;
END;

insert into ssdf.flow_rep_dttm (id, dttm, rep_id, id_batch)
values (_id, _rep_date, null, _id_batch)
on conflict (id) do update
set dttm = excluded.dttm
    , rep_id = excluded.rep_id
    , id_batch = excluded.id_batch;

insert into ssdf.flow_rep_dttm_clc (id_batch, p, id, dttm, rep_id)
values (_id_batch, _dest, _id, _rep_date, null);

drop table if exists tmp_clmn;

end
$$ LANGUAGE plpgsql;
