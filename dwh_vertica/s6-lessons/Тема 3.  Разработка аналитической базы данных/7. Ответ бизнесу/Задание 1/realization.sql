select age, count(hk_user_id)
from VT251121CF119F__DWH.s_user_socdem sus
where hk_user_id in (select hk_user_id
from VT251121CF119F__DWH.l_user_message
where hk_message_id in (select hk_message_id
                        from VT251121CF119F__DWH.l_groups_dialogs
                        where hk_group_id in (select hk_group_id
                                            from VT251121CF119F__DWH.h_groups
                                            order by registration_dt limit 10)))
group by age