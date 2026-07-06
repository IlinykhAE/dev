create table if not exists dds.dm_deliveries (
	id serial4 NOT NULL,
	order_id int NOT null,
	delivery_id varchar NOT NULL,
	courier_id int NOT NULL,
	address varchar NOT NULL,
	delivery_ts timestamp not null,
	rate smallint not null,
	sum numeric(14, 2) not null,
	tip_sum numeric(14, 2) not null,
	CONSTRAINT dm_deliveries_delivery_id_key UNIQUE (delivery_id),
	CONSTRAINT dm_deliveries_pkey PRIMARY KEY (id),
	CONSTRAINT dm_deliveries_order_id_fkey FOREIGN KEY (order_id) REFERENCES dds.dm_orders(id),
	CONSTRAINT dm_deliveries_courier_id_fkey FOREIGN KEY (courier_id) REFERENCES dds.dm_couriers(id)
);