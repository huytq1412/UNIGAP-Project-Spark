import psycopg2

def get_db_connection(postgres_conf):
    return psycopg2.connect(
            host=postgres_conf.get('host', 'localhost'),
            port=postgres_conf.get('port', '5432'),
            database=postgres_conf.get('database', 'postgres'),
            user=postgres_conf.get('user'),
            password=postgres_conf.get('password')
        )