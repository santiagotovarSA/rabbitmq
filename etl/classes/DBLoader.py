# db_loader.py
"""
DBLoader
--------

Utility class to push a **pandas.DataFrame** into a PostgreSQL table using
SQLAlchemy’s connection pool (psycopg2 driver underneath).

Designed to be used together with ``MQTTDrainClient``::

    from mqtt_drain import MQTTDrainClient
    from db_loader import DBLoader

    df = MQTTDrainClient().run()

    loader = DBLoader()
    loader.load_dataframe(df, table="telemetry")   # append mode by default
"""

from __future__ import annotations

import os
from typing import Any, Mapping, Optional

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
import logging

logger = logging.getLogger(__name__)

class DBLoader:
    """
    Simple DataFrame-to-PostgreSQL loader.

    Parameters
    ----------
    db_uri : str, optional
        Full SQLAlchemy URI.  If *None*, it is composed from the individual
        environment variables (``PG_HOST`` … ``PG_PASSWORD``).
    engine_kwargs : dict, optional
        Extra keyword arguments passed to ``sqlalchemy.create_engine``.
        Example: ``{"pool_size": 5, "max_overflow": 2}``.
    """

    _ENV_MAP: Mapping[str, str] = {
        "host": "PG_HOST",
        "port": "PG_PORT",
        "dbname": "PG_DB",
        "user": "PG_USER",
        "password": "PG_PASSWORD"
    }

    def __init__(
        self,
        db_uri: Optional[str] = None,
        **engine_kwargs: Any,
    ) -> None:
        self.engine: Engine = create_engine(
            db_uri or self._build_uri_from_env(),
            echo=False,
            connect_args={"sslmode": os.getenv("PG_SSLMODE", "require")},
            **engine_kwargs,
        )

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------
    def load_dataframe(
        self,
        df: pd.DataFrame,
        table: str,
        schema: Optional[str] = None,
        if_exists: str = "append",
        index: bool = False,
        chunksize: int = 1_000,
        dtype: Optional[dict[str, Any]] = None,
    ) -> None:
        """
        Write a DataFrame into PostgreSQL via ``COPY`` (fast path).

        Parameters
        ----------
        df : pandas.DataFrame
            Data to persist.
        table : str
            Target table name.
        schema : str, optional
            Schema (defaults to ``public``).
        if_exists : {'fail', 'replace', 'append'}, default 'append'
            How to behave if the table already exists.
        index : bool, default False
            Whether to write DataFrame’s index as a column.
        chunksize : int, default 1000
            Insert row batch size.
        dtype : dict, optional
            Explicit column → SQL type mapping.

        Notes
        -----
        Internally uses ``DataFrame.to_sql`` which chooses ``COPY`` with
        psycopg2 for large inserts, giving very good throughput.
        """
        logger.info(f"⏰ Loading DataFrame into {table} table")
        if df.empty:
            logger.warning("⚠️  DataFrame is empty")
            return
        df.to_sql(
            table,
            self.engine,
            schema=schema,
            if_exists=if_exists,
            index=index,
            method="multi",
            chunksize=chunksize,
            dtype=dtype,
        )
        logger.info("✅ DataFrame successfully stored in PostgreSQL.")

    def execute_sql(self, sql: str, **params: Any) -> None:
        """Run an arbitrary SQL statement (DDL / maintenance)."""
        with self.engine.begin() as conn:
            conn.execute(text(sql), params)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    @classmethod
    def _build_uri_from_env(cls) -> str:
        """
        Constructs a PostgreSQL connection URI from environment variables.
        
        Returns
        -------
        str
            A connection string in the format:
            postgresql+psycopg2://user:password@host:port/dbname
            
        Raises
        ------
        RuntimeError
            If any required environment variables are missing.
            
        Notes
        -----
        Uses environment variables defined in cls._ENV_MAP which maps
        connection parameters to their corresponding environment variable names.
        Expected variables include PG_HOST, PG_PORT, PG_USER, PG_PASSWORD, and PG_DBNAME.
        """
        cfg = {key: os.getenv(env, "") for key, env in cls._ENV_MAP.items()}
        if not all(cfg.values()):
            missing = [env for env, val in zip(cls._ENV_MAP.values(), cfg.values()) if not val]
            raise RuntimeError(f"Missing PG environment vars: {', '.join(missing)}")

        port_part = f":{cfg['port']}" if cfg["port"] else ""
        return (
            f"postgresql+psycopg2://{cfg['user']}:{cfg['password']}"
            f"@{cfg['host']}{port_part}/{cfg['dbname']}"
        )
