/*Добавьте в этот файл запросы, которые наполняют данными таблицы в схеме cafe данными*/
---внесение данных в cafe.restaurants
insert into cafe.restaurants (name, type, menu)
select 
	cafe_name, 
	case 
		when menu ? 'Пицца' then 'pizzeria'
		when menu ? 'Коктейль' then 'bar'
		when menu ? 'Кофе' then 'coffee_shop'
		when menu ? 'Салат' then 'restaurant'
		else 'restaurant'
	end::cafe.restaurant_type as type,	
	menu
from raw_data.menu;

---наверное было бы правильно заполнить таблицу cafe.restaurants именно так, но я поздно увидел type в таблице sales.
--insert into cafe.restaurants (name, type, menu)
--select  distinct cafe_name, type, menu from raw_data.menu
--left join raw_data.sales using (cafe_name)

---внесение данных в cafe.managers
insert into cafe.managers (name, phone)
select 
	distinct
	manager,
	manager_phone
from raw_data.sales;

---внесение данных в cafe.restaurant_manager_work_dates
insert into cafe.restaurant_manager_work_dates (manager_uuid, restaurant_uuid, date_start_work, date_end_work)
select 
	m.id as manager_uuid,
	r.id as restaurant_uuid,
	min(report_date) as date_start_work,
	max(report_date) as date_end_work
from raw_data.sales s
left join cafe.restaurants r on r.name = s.cafe_name
left join cafe.managers m on s.manager = m.name and s.manager_phone = m.phone
group by m.id, r.id;

---внесение данных в cafe.sales
insert into cafe.sales (date, restaurant_uuid, avg_check)
select 
	report_date as date,
	r.id as restaurant_uuid,
	avg_check
from raw_data.sales s
left join cafe.restaurants r on r.name = s.cafe_name;