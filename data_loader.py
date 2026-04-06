import pandas as pd
from sqlalchemy import create_engine

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def load_data(*args, **kwargs):
    import os
    import time
    import logging
    from tenacity import (
        retry,
        stop_after_attempt,
        wait_exponential,
        retry_if_exception_type,
    )

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s | %(levelname)s | %(message)s")
    log = logging.getLogger("megaline.loader")

    DB_URL     = kwargs.get('db_url',     os.getenv('DB_URL',
                 'postgresql://megaline_user:megaline_pass@postgres:5432/megaline'))
    CHUNK_SIZE = int(kwargs.get('chunk_size', os.getenv('CHUNK_SIZE', 10000)))
    MAX_RETRIES= int(kwargs.get('max_retries',os.getenv('MAX_RETRIES', 3)))

    engine = create_engine(DB_URL, pool_pre_ping=True)

    TABLES = [
        ('stg', 'megaline_users'),
        ('stg', 'megaline_plans'),
        ('stg', 'megaline_calls'),
        ('stg', 'megaline_messages'),
        ('stg', 'megaline_internet'),
    ]
    @retry(
        retry=retry_if_exception_type(Exception),
        stop=stop_after_attempt(MAX_RETRIES),
        wait=wait_exponential(multiplier=2, min=2, max=30),
        reraise=True,
    )
    def fetch_chunk(schema, table, offset, size):
        return pd.read_sql(
            f'SELECT * FROM "{schema}"."{table}" LIMIT {size} OFFSET {offset}',
            con=engine,
        )
    result = {}

    for schema, table in TABLES:
        key    = f"{schema}.{table}"
        chunks = []
        offset = 0

        log.info(f"Cargando {key}")

        while True:
            t0    = time.perf_counter()
            chunk = fetch_chunk(schema, table, offset, CHUNK_SIZE)
            elapsed = time.perf_counter() - t0

            if chunk.empty:
                break

            chunks.append(chunk)
            offset += len(chunk)
            log.info(f"  chunk {len(chunks):>3}: {len(chunk):,} filas "
                     f"| acum {offset:,} | {elapsed:.2f}s")

            if len(chunk) < CHUNK_SIZE:
                break

        result[key] = pd.concat(chunks, ignore_index=True) if chunks else pd.DataFrame()
        log.info(f"{key}: {len(result[key]):,} filas totales\n")

    return result


