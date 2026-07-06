with t1 as (
	select 
		date_trunc('day', t.transaction_dt) as date_update,
		count(distinct account_number_from) as cnt_accounts_make_transactions
	from VT251121CF119F__STAGING.transactions t
	where t.status = 'done'
	and account_number_from <> 0
	group by 
		date_trunc('day', t.transaction_dt)
),
t2 as (
	select 
		date_trunc('day', t.transaction_dt) as date_update,
		t.currency_code as currency_from,
		sum(t.amount*c.currency_with_div) as amount_total,
		count(*) as cnt_transactions
	from VT251121CF119F__STAGING.transactions t
	left join VT251121CF119F__STAGING.currencies c on c.currency_code = t.currency_code
	where t.status = 'done'
	and account_number_from <> 0
	group by
		date_trunc('day', t.transaction_dt),
		t.currency_code
),
t3 as (
	select 
		date_trunc('day', t.transaction_dt) as date_update,
		count(*)::float / count(distinct account_number_from) as avg_transactions_per_account
	from VT251121CF119F__STAGING.transactions t
	where account_number_from <> 0
	and t.status = 'done'
	group by 
		date_trunc('day', t.transaction_dt)
)

select 
	t2.date_update,
	t2.currency_from,
	t2.amount_total,
	t2.cnt_transactions,
	t3.avg_transactions_per_account,
	t1.cnt_accounts_make_transactions
from t2
left join t1 on t1.date_update = t2.date_update
left join t3 on t3.date_update = t2.date_update

