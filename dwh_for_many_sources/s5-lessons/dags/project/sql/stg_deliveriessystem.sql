create table if not exists stg.deliveriessystem_deliveries (
	id serial4 NOT null,
	object_value varchar not null,
	load_time timestamp DEFAULT current_timestamp,
	CONSTRAINT deliveriessystem_deliveries_pkey PRIMARY KEY (id)
);

create table if not exists stg.deliveriessystem_couriers (
	id serial4 NOT null,
	object_value varchar not null,
	load_time timestamp DEFAULT current_timestamp,
	CONSTRAINT deliveriessystem_couriers_pkey PRIMARY KEY (id)
);