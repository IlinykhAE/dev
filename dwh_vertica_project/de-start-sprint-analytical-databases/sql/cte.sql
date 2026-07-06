with user_group_messages as (
    select 
		hk_group_id,
		count(hk_user_id) as cnt_users_in_group_with_messages
	from (select 
				lgd.hk_group_id,
				lum.hk_user_id,
				count(hd.hk_message_id) as count_mess
			from VT251121CF119F__DWH.h_dialogs hd
			left join VT251121CF119F__DWH.l_user_message lum on hd.hk_message_id = lum.hk_message_id
			left join VT251121CF119F__DWH.l_groups_dialogs lgd on hd.hk_message_id = lgd.hk_message_id
			where hk_group_id is not null
			group by 
				lgd.hk_group_id,
				lum.hk_user_id) as t1
	where count_mess > 0
	group by 
		hk_group_id
	order by hk_group_id
),
user_group_log as (
    					select 
    						luga.hk_group_id,
    						hg.registration_dt,
    						count(distinct hk_user_id) as cnt_added_users
    					from VT251121CF119F__DWH.l_user_group_activity luga
    					join VT251121CF119F__DWH.h_groups hg on luga.hk_group_id = hg.hk_group_id 
    					where hk_l_user_group_activity in (select 
    																hk_l_user_group_activity
    															from VT251121CF119F__DWH.s_auth_history
    															where event = 'add')
    					group by 
    						luga.hk_group_id,
    						hg.registration_dt
    					order by hg.registration_dt
    					limit 10
    					)

select 
	ugl.hk_group_id,
	ugl.cnt_added_users,
	ugm.cnt_users_in_group_with_messages / ugl.cnt_added_users as group_conversion
from user_group_log as ugl
left join user_group_messages as ugm on ugl.hk_group_id = ugm.hk_group_id
order by ugm.cnt_users_in_group_with_messages / ugl.cnt_added_users desc