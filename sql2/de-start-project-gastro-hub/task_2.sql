/*добавьте сюда запрос для решения задания 2*/
---Задание 2---
select 
	Год,
	name as "Название заведения",
	type as "Тип заведения",
	avg_sum as "Средний чек в текущем году",
	LAG(avg_sum) over (partition by name order by Год) as "Средний чек в предыдущем году",
	((LAG(avg_sum) over (partition by name order by Год) - avg_sum) * 100 / avg_sum):: numeric(10,2) as "Изменение среднего чека в %"
from (
	select
		extract(year from s.date) as "Год",
		name, 
		type,
		avg(s.avg_check)::numeric(10,2) as avg_sum
	from cafe.restaurants r
	left join cafe.sales s on s.restaurant_uuid = r.id
	group by extract(year from s.date), name, type
	order by name, Год
) as t1;