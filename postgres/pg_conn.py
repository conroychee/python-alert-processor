import os
import asyncpg
from dotenv import load_dotenv

load_dotenv("config.env")
class PostgresConnection:

    _pool = None
    _user = os.getenv("POSTGRES_USER")
    _password = os.getenv("POSTGRES_PASSWORD")
    _host = os.getenv("POSTGRES_HOST")
    _port = os.getenv("POSTGRES_PORT")
    _database = os.getenv("POSTGRES_DATABASE")
    _min_size: int = int(os.getenv("POSTGRES_MIN_SIZE"))
    _max_size: int = int(os.getenv("POSTGRES_MAX_SIZE"))


    print("The _host is :" + _host)
    @classmethod
    async def init_pool(cls):
        if cls._pool is None:
            cls._pool = await asyncpg.create_pool(
                user=cls._user,
                password=cls._password,
                database=cls._database,
                host=cls._host,
                min_size=cls._min_size,
                max_size=cls._max_size
            )
            print("[Postgres] Connection pool created")

    @classmethod
    def get_pool(cls):
        return cls._pool