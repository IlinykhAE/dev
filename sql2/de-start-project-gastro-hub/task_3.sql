/*добавьте сюда запрос для решения задания 3*/
---Задание 3---
select 
	r.name as "Название заведения",
	count(distinct manager_uuid) - 1 as "Сколько раз менялся менеджер"
from cafe.restaurant_manager_work_dates rmwd
left join cafe.restaurants r on rmwd.restaurant_uuid = r.id
group by r.name
order by count(distinct manager_uuid) desc
limit 3;