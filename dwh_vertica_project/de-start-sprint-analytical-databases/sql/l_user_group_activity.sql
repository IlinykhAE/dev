drop table if exists VT251121CF119F__DWH.l_user_group_activity;

create table if not exists VT251121CF119F__DWH.l_user_group_activity (
	hk_l_user_group_activity INT primary key,
	hk_user_id INT CONSTRAINT fk_l_user_group_activity_h_user REFERENCES VT251121CF119F__DWH.h_users (hk_user_id),
	hk_group_id INT CONSTRAINT fk_l_user_group_activity_h_groups REFERENCES VT251121CF119F__DWH.h_groups (hk_group_id),
	load_dt DATETIME,
	load_src VARCHAR(20)
)
ORDER BY load_dt
SEGMENTED BY hk_l_user_group_activity all nodes
PARTITION BY load_dt::date
GROUP BY calendar_hierarchy_day(load_dt::date, 3, 2);

INSERT INTO VT251121CF119F__DWH.l_user_group_activity(hk_l_user_group_activity, hk_user_id, hk_group_id, load_dt, load_src)
select distinct
        hash(hu.hk_user_id, hg.hk_group_id),
        hk_user_id,
        hk_group_id,
        now() as load_dt,
        's3' as load_src
from VT251121CF119F__STAGING.group_log as gl
left join VT251121CF119F__DWH.h_users hu on gl.user_id = hu.user_id
left join VT251121CF119F__DWH.h_groups hg on gl.group_id = hg.group_id
where hash(hu.hk_user_id, hg.hk_group_id) not in (select hk_l_user_group_activity from VT251121CF119F__DWH.l_user_group_activity);