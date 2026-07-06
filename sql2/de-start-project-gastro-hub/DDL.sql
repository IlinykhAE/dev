/*Добавьте в этот файл все запросы, для создания схемы сafe и
 таблиц в ней в нужном порядке*/
CREATE SCHEMA if not exists cafe;

create type cafe.restaurant_type as enum 
	('coffee_shop', 'restaurant', 'bar', 'pizzeria');
	
create table if not exists cafe.restaurants (
	id uuid PRIMARY KEY DEFAULT GEN_RANDOM_UUID(),
	name TEXT,
	type cafe.restaurant_type,
	menu jsonb
);

create table if not exists cafe.managers (
	id uuid PRIMARY KEY DEFAULT GEN_RANDOM_UUID(),
	name TEXT,
	phone TEXT
);

create table if not exists cafe.restaurant_manager_work_dates (
	manager_uuid uuid,
	restaurant_uuid uuid,
	date_start_work date,
	date_end_work date,
	primary key (manager_uuid, restaurant_uuid)
);

create table if not exists cafe.sales (
	date date,
	restaurant_uuid uuid,
	avg_check numeric(10, 2),
	primary key (date, restaurant_uuid)
);