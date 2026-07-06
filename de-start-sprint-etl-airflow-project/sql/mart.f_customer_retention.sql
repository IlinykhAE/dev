CREATE table if not EXISTS mart.f_customer_retention(
    id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    new_customers_count integer,
    returning_customers_count integer,
    refunded_customer_count integer,
    period_name text DEFAULT 'weekly',
    period_id integer NOT NULL,
    item_id integer NOT NULL,
    new_customers_revenue integer,
    returning_customers_revenue integer,
    customers_refunded integer
);


INSERT INTO mart.f_customer_retention (
    period_name,
    period_id,
    item_id,
    new_customers_count,
    returning_customers_count,
    refunded_customer_count,
    new_customers_revenue,
    returning_customers_revenue,
    customers_refunded
)
WITH order_aggregates AS (
    -- Считаем метрики по каждому клиенту и товару за неделю
    SELECT 
        EXTRACT(WEEK FROM date_time::date) as week_number,
        customer_id,
        item_id,
        -- Количество успешных заказов
        COUNT(CASE WHEN status = 'shipped' THEN 1 END) as successful_orders,
        -- Количество возвратов
        COUNT(CASE WHEN status = 'refunded' THEN 1 END) as refund_orders,
        -- Доход с успешных заказов
        SUM(CASE WHEN status = 'shipped' THEN payment_amount ELSE 0 END) as successful_revenue,
        -- Сумма возвратов
        SUM(CASE WHEN status = 'refunded' THEN ABS(payment_amount) ELSE 0 END) as refund_amount
    FROM staging.user_order_log
    GROUP BY 
        EXTRACT(WEEK FROM date_time::date),
        customer_id,
        item_id
),
customer_categories AS (
    -- Категоризируем клиентов
    SELECT 
        week_number,
        item_id,
        customer_id,
        -- Новый клиент: только 1 успешный заказ и нет возвратов
        CASE 
            WHEN successful_orders = 1 AND refund_orders = 0 THEN 1 
            ELSE 0 
        END as is_new_customer,
        -- Вернувшийся клиент: больше 1 успешного заказа
        CASE 
            WHEN successful_orders > 1 AND refund_orders = 0 THEN 1 
            ELSE 0 
        END as is_returning_customer,
        -- Клиент с возвратом: есть хотя бы 1 возврат
        CASE 
            WHEN refund_orders > 0 THEN 1 
            ELSE 0 
        END as is_refunded_customer,
        -- Доход по категориям
        CASE 
            WHEN successful_orders = 1 AND refund_orders = 0 THEN successful_revenue 
            ELSE 0 
        END as new_customer_revenue,
        CASE 
            WHEN successful_orders > 1 AND refund_orders = 0 THEN successful_revenue 
            ELSE 0 
        END as returning_customer_revenue,
        refund_orders as customer_refunds
    FROM order_aggregates
)
-- Финальная агрегация по неделям и товарам
SELECT 
    'weekly' as period_name,
    week_number as period_id,
    item_id,
    SUM(is_new_customer) as new_customers_count,
    SUM(is_returning_customer) as returning_customers_count,
    SUM(is_refunded_customer) as refunded_customer_count,
    SUM(new_customer_revenue) as new_customers_revenue,
    SUM(returning_customer_revenue) as returning_customers_revenue,
    SUM(customer_refunds) as customers_refunded
FROM customer_categories
GROUP BY week_number, item_id