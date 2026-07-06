import vertica_python


conn_info = {'host': 'vertica.data-engineer.education-services.ru', 
             'port': '5433',
             'user': 'vt251121cf119f',       
             'password': 'e8e225812e6e4d70b1edde17ea495ab4',
             'database': 'dwh',
             # Вначале он нам понадобится, а дальше — решите позже сами
            'autocommit': True
}


with vertica_python.connect(**conn_info) as conn:
    cur = conn.cursor()
    cur.execute("drop table if exists VT251121CF119F.dialogs")
    conn.commit()
    cur.execute("""
                create table VT251121CF119F.dialogs
                    (
                        message_id   int PRIMARY KEY,
                        message_ts   timestamp(6),
                        message_from int REFERENCES members(id),
                        message_to   int REFERENCES members(id),
                        message      varchar(1000),
                        message_group int
                    )
                    order by message_from, message_to
                    segmented by hash(message_id) all nodes;""")
    conn.commit()
    cur.execute("""copy VT251121CF119F.dialogs (message_id, message_ts, message_from, message_to, message, message_group) 
from local 'C:/Dev\dwh_vertica/s6-lessons/dialogs.csv'
delimiter ',';""")
