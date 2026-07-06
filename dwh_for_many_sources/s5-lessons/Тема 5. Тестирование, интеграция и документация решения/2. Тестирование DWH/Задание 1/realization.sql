select 
	current_timestamp as test_date_time,
	'test_01' as test_name,
	(case when count(t1.*) > 0 then False
	else True end)::boolean as test_result
from 
(select *
from public_test.dm_settlement_report_actual dsra
full join public_test.dm_settlement_report_expected dsre on  dsra.restaurant_id = dsre.restaurant_id
        and dsra.restaurant_name = dsre.restaurant_name
        and dsra.settlement_year = dsre.settlement_year
        and dsra.settlement_month = dsre.settlement_month
        and dsra.orders_count = dsre.orders_count
        and dsra.orders_total_sum = dsre.orders_total_sum
        and dsra.orders_bonus_payment_sum = dsre.orders_bonus_payment_sum
        and dsra.orders_bonus_granted_sum = dsre.orders_bonus_granted_sum
        and dsra.order_processing_fee = dsre.order_processing_fee
        and dsra.restaurant_reward_sum = dsre.restaurant_reward_sum) as t1