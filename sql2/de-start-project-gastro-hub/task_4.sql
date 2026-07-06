with t1 as (
	select
		jsonb_each(menu -> 'Пицца') as pizza,
		name
	from cafe.restaurants
	where type = 'pizzeria'
),
t2 as (
	select 
		t1.name as "Название заведения",
		count(pizza) as "Количество пицц в меню"
	from t1
	group by t1.name
	order by "Количество пицц в меню" desc
),
t3 as (
	select 
		"Название заведения",
		"Количество пицц в меню",
		max("Количество пицц в меню") over () as max_count
	from t2
)
select 
	"Название заведения",
	"Количество пицц в меню"
from t3
where max_count = "Количество пицц в меню";