drop table if exists VT251121CF119F__DWH.s_auth_history;

create table if not exists VT251121CF119F__DWH.s_auth_history (
	hk_l_user_group_activity INT CONSTRAINT fk_s_auth_history_l_user_group_activity REFERENCES VT251121CF119F__DWH.l_user_group_activity (hk_l_user_group_activity),
	user_id_from INT,
	event varchar(100),
	event_dt DATETIME,
	load_dt DATETIME,
	load_src VARCHAR(20)
)
ORDER BY load_dt
SEGMENTED BY hk_l_user_group_activity all nodes
PARTITION BY load_dt::date
GROUP BY calendar_hierarchy_day(load_dt::date, 3, 2);

INSERT INTO VT251121CF119F__DWH.s_auth_history(hk_l_user_group_activity, user_id_from, event, event_dt, load_dt, load_src)
select
	luga.hk_l_user_group_activity,
	gl.user_id_from,
	gl.event,
	gl.datetime as event_dt,
    now() as load_dt,
    's3' as load_src
from VT251121CF119F__STAGING.group_log as gl
left join VT251121CF119F__DWH.h_groups as hg on gl.group_id = hg.group_id
left join VT251121CF119F__DWH.h_users as hu on gl.user_id = hu.user_id
left join VT251121CF119F__DWH.l_user_group_activity as luga on hg.hk_group_id = luga.hk_group_id and hu.hk_user_id = luga.hk_user_id;