create table if not exists dds.dm_couriers (
	id serial4 NOT null,
	courier_id varchar not null unique,
	name varchar not null,
	CONSTRAINT dm_couriers_pkey PRIMARY KEY (id),
	CONSTRAINT dm_couriers_courier_id_key UNIQUE (courier_id),
);