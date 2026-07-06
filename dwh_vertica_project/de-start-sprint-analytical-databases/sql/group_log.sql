drop table if exists VT251121CF119F__STAGING.group_log;

create table VT251121CF119F__STAGING.group_log (
	group_id bigint PRIMARY KEY,
	user_id integer,
	user_id_from integer,
	event varchar(100),
	datetime timestamp
)
order by group_id
PARTITION BY datetime::date
GROUP BY calendar_hierarchy_day(datetime::date, 3, 2);