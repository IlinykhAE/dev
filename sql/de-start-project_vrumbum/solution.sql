---шаг 2 создание схемы raw_data и таблицы sales---
CREATE SCHEMA if not exists raw_data;

CREATE TABLE if not exists raw_data.sales (
	id INTEGER,
	auto TEXT,
	gasoline_consumption FLOAT,
	price FLOAT,
	date DATE,
	person_name TEXT,
	phone TEXT,
	discount INTEGER,
	brand_origin TEXT
);
---шаг 3 заполнял таблицу через терминал psql командой "\copy raw_data.sales FROM 'C:\Temp\cars.csv' CSV HEADER NULL 'null';

---шаг 5 создание схемы car_shop и таблиц---
CREATE SCHEMA if not exists car_shop;

create table if not exists car_shop.country (
	id SERIAL PRIMARY KEY,
	name VARCHAR(70) /*самое длинное наименование страны содержит 56 символов*/
);

create table if not exists car_shop.brands (
	id SERIAL PRIMARY KEY,
	name VARCHAR(50) NOT null, /*наименование бренда может содержать буквы и цифрры*/
	country_id SMALLINT references car_shop.country (id)/*id только целое значение*/
);

create table if not exists car_shop.cars (
	id SERIAL PRIMARY KEY,
	brand_id SMALLINT NOT null references car_shop.brands (id), /*id только целое значение*/
	model VARCHAR(50) NOT NULL UNIQUE, /*наименование модели может содержать буквы и цифрры*/
	gasoline_consumption numeric(6, 2) /*объем двигателя не больше 5 цифр*/
);

create table if not exists car_shop.customers (
	id SERIAL PRIMARY KEY, 
	name VARCHAR(50) NOT NULL, /*в имени покупателя в редких случаях можно встретить цифры*/
	phone VARCHAR(50) NOT null unique/*номер телефона*/
);

create table if not exists car_shop.colors (
	id SERIAL PRIMARY key, 
	name VARCHAR(50) NOT NULL unique /*наименование цвета*/
);

create table if not exists car_shop.car_colors (
	id SERIAL PRIMARY key,
	car_id SMALLINT NOT NULL references car_shop.cars (id) on delete CASCADE, /*id только целое значение*/
	color_id SMALLINT NOT NULL references car_shop.colors (id) on delete CASCADE /*id только целое значение*/
);

create table if not exists car_shop.sales (
	id SERIAL PRIMARY key, 
	car_colors_id SMALLINT NOT NULL references car_shop.car_colors (id), /*id только целое значение*/
	sales_price numeric(10, 2) NOT NULL, /*цена может быть дробной (копейки, цента и т.д.)*/
	sales_date date not NULL, /*дата*/
	customer_id INTEGER NOT NULL references car_shop.customers (id), /*id только целое значение*/
	discount SMALLINT default 0 /*размер скидки может быть от 0 до 100*/
);
---шаг 7---
---заполнение таблицы country---
INSERT into 
	car_shop.country(name)
select
	distinct
	brand_origin
from
	raw_data.sales
where brand_origin is not null;

---заполнение таблицы brands---
INSERT into 
	car_shop.brands(name, country_id)
select
	distinct
	split_part(auto, ' ', 1) as name,
	c.id
from
	raw_data.sales s
left join car_shop.country c on c."name" = s.brand_origin;

---заполнение таблицы cars---
INSERT into 
	car_shop.cars(brand_id, model, gasoline_consumption)
select
	DISTINCT
	b.id brand_id,
	SUBSTR(auto, STRPOS(auto, ' ') + 1, STRPOS(auto, ',') - STRPOS(auto, ' ') - 1)  as model,
	gasoline_consumption
from 
	raw_data.sales
left join car_shop.brands b on b.name = split_part(auto, ' ', 1);

---заполнение таблицы colors---
INSERT into
	car_shop.colors (name)
select 
	DISTINCT
	LTRIM(split_part(auto, ' ', -1), ', ') as color
from 
	raw_data.sales;

---заполнение таблицы car_colors---
INSERT into
	car_shop.car_colors (car_id, color_id)
select
	DISTINCT
	ca.id as car_id,
	c.id as color_id
from 
	raw_data.sales s
left join car_shop.colors c on c.name = LTRIM(split_part(s.auto, ' ', -1), ', ')
left join car_shop.cars ca on ca.model = SUBSTR(auto, STRPOS(auto, ' ') + 1, STRPOS(auto, ',') - STRPOS(auto, ' ') - 1);

---заполнение таблицы customers---
INSERT into
	car_shop.customers (name, phone)
select
	DISTINCT
	person_name,
	phone
from
	raw_data.sales s;

---заполнение таблицы sales---
INSERT into
	car_shop.sales (car_colors_id, sales_price, sales_date, customer_id, discount)
select
	cc.id as car_colors_id,
	s.price as sales_price,
	s.date as sales_date,
	cu.id as customer_id,
	s.discount as discount
from 
	raw_data.sales s
left join car_shop.cars ca on ca.model = SUBSTR(auto, STRPOS(auto, ' ') + 1, STRPOS(auto, ',') - STRPOS(auto, ' ') - 1)
left join car_shop.colors c on c.name = LTRIM(split_part(s.auto, ' ', -1), ', ')
left join car_shop.customers cu on cu.name = s.person_name and cu.phone = s.phone
left join car_shop.car_colors cc on cc.car_id = ca.id and cc.color_id = c.id;

---задание 1 из 6---
select
	sum(case
		when gasoline_consumption is null then 1
		else 0
	end) * 100/ count(*) as nulls_percentage_gasoline_consumption
from
	car_shop.cars c;

---задание 2 из 6---
select
	b.name as brand_name,
	extract(year from s.sales_date) as year,
	ROUND(sum(s.sales_price)/count(*), 2) as price_avg
from
	car_shop.sales s
left join car_shop.car_colors cc on cc.id = s.car_colors_id
left join car_shop.cars c on c.id = cc.car_id
left join car_shop.brands b on b.id = c.brand_id
group by brand_name, year;

---задание 3 из 6---
select 
	extract(month from s.sales_date) as month,
	extract(year from s.sales_date) as year,
	ROUND(sum(s.sales_price)/count(*), 2) as price_avg
from 
	car_shop.sales s
where
	extract(year from s.sales_date) = 2022
group by month, year
order by month;

---задание 4 из 6---
select
	c.name as person, STRING_AGG(CONCAT_WS(' ', b.name, ca.model), ', ') as cars
from
	car_shop.sales s
left join car_shop.customers c on s.customer_id = c.id
left join car_shop.car_colors cc on cc.id = s.car_colors_id
left join car_shop.cars ca on ca.id = cc.car_id
left join car_shop.brands b on b.id = ca.brand_id
group by person;

---задание 5 из 6---
select
	c.name,
	MAX(s.sales_price*100/(100-s.discount)),
	MIN(s.sales_price*100/(100-s.discount))
from 
	car_shop.sales s
left join car_shop.car_colors cc on cc.id = s.car_colors_id
left join car_shop.cars ca on ca.id = cc.car_id
left join car_shop.brands b on b.id = ca.brand_id
left join car_shop.country c on c.id = b.country_id
group by c.name;

---задание 6 из 6---
select 
	count(*) as persons_from_usa_count
from
	car_shop.customers c
where
	c.phone like '+1%';