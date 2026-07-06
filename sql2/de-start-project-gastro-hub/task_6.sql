/*добавьте сюда запросы для решения задания 6*/
---Задание 6---
begin;
	select *
	from cafe.restaurants
	where (menu -> 'Кофе' -> 'Капучино') is not null
	for no key update; ---в этом режиме блокировки никто не сможет вносить изменения в строки(заведения), в меню которых содержится капучино

	update cafe.restaurants
	set menu = jsonb_set(menu, '{Кофе, Капучино}', to_jsonb((menu -> 'Кофе' -> 'Капучино')::numeric * 1.2))
	where (menu -> 'Кофе' -> 'Капучино') is not null;
commit;