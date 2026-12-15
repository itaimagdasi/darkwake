from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine


def make_engine(database_url: str) -> AsyncEngine:
    # pool_pre_ping: a connection killed while idle (DB restart) is replaced, not handed out.
    return create_async_engine(database_url, pool_pre_ping=True)
