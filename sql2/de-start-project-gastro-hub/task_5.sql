/*добавьте сюда запрос для решения задания 5*/
---Задание 5---
with t1 as (
	select
		name,
		jsonb_each(menu -> 'Пицца') as pizza
	from cafe.restaurants
	where type = 'pizzeria'
),
t2 as (
	select 
		name, 
		'Пицца' as "Тип блюда", 
		(pizza).key as "Название пиццы", 
		(pizza).value::integer as price,
		max((pizza).value::integer) over (partition by name) as  max_price ---можно через row_number((pizza).value) over (partition by name order by (pizza).value::integer desc) as num
	from t1
)
select 
	name as "Название заведения",
	"Тип блюда",
	"Название пиццы",
	price as "Цена"
from t2
where price = max_price; ---num = 1