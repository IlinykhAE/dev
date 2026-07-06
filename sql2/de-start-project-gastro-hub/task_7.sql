/*добавьте сюда запросы для решения задания 6*/
---Задание 7---
begin;
LOCK TABLE cafe.managers in EXCLUSIVE MODE; ---данная блокировка запрещает только изменять данные, но для чтения они доступны
	alter table cafe.managers add column phones text array[2];
	update cafe.managers m
	set phones = t1.phones
	from (
		select 
			id,
			ARRAY[concat('8-800-2500-', row_number() over (order by name) + 99), phone] as phones
		from cafe.managers
	) as t1
	where m.id = t1.id;
	alter table cafe.managers drop column phone;
commit;