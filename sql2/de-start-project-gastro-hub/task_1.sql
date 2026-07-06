/*добавьте сюда запрос для решения задания 1*/
---Задание 1---
create view cafe.top_avg_restaurants as (
	select 
		name as "Название заведения",
		type as "Тип заведения",
		"Средний чек"
	from (
		select
			name,
			type,
			avg(s.avg_check)::numeric(10,2) as "Средний чек",
			ROW_NUMBER() OVER (partition by type order by avg(s.avg_check) desc) as row_num
		from cafe.restaurants r
		left join cafe.sales s on s.restaurant_uuid = r.id
		group by name, type
		order by type asc
	) as t1
	where row_num <= 3
);