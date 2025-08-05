#!/usr/bin/env python3
"""
mqtt_drain.py
----------------------------------------------------------------------

A small utility that connects over TLS to RabbitMQ’s MQTT plugin,
subscribes to the topic ``data`` with QoS 1 and gathers *all*
pending messages into a single **pandas.DataFrame**.

Key features
------------
* Uses a **persistent session** (`clean_session=False`) so the broker
  delivers any backlog stored while the client was offline.
* Stops automatically after *N* seconds of inactivity (`timeout_s`).
* Outputs a **DataFrame** instead of raw JSON lines.

Environment variables
---------------------
MQTT_HOST, MQTT_PORT, MQTT_USER, MQTT_PASSWORD, MQTT_TOPIC,
TIMEOUT_SEC, CLIENT_ID  – see defaults below.

Example
-------
>>> from mqtt_drain import MQTTDrainClient
>>> df = MQTTDrainClient().run()
>>> df.head()
"""

from __future__ import annotations

import json
import os
import ssl
import time
from typing import Any, Mapping, Optional
import logging
from pathlib import Path
from typing import Any, List

import certifi
import pandas as pd
import paho.mqtt.client as mqtt

logger = logging.getLogger(__name__)

class MQTTDrainClient:
    """Drain all queued messages from a RabbitMQ MQTT topic.

    Parameters
    ----------
    host : str
        MQTT broker hostname.
    port : int
        Port for TLS listener (default 8883).
    user : str
        MQTT username.
    password : str
        MQTT password.
    topic : str
        Topic/queue to subscribe to.
    client_id : str
        Persistent client identifier (must remain constant
        between runs to preserve the session).
    timeout_s : int
        Seconds of silence after which the client disconnects.
    """
    
    _ENV_MAP: Mapping[str, str] = {
        "host": "MQTT_HOST",
        "port": "MQTT_PORT",
        "user": "MQTT_USER",
        "password": "MQTT_PASSWORD",
        "topic": "MQTT_TOPIC",
        "client_id": "CLIENT_ID",
        "timeout_s": "TIMEOUT_SEC"
    }

    def __init__(
        self,
        host: str | None = None,
        port: int | None = None,
        user: str | None = None,
        password: str | None = None,
        topic: str | None = None,
        client_id: str | None = None,
        timeout_s: int | None = None,
    ) -> None:
        # Environment-driven defaults
        self._check_env_vars()
        self.host = host or os.getenv("MQTT_HOST")
        self.port = port or int(os.getenv("MQTT_PORT"))
        self.user = user or os.getenv("MQTT_USER")
        self.password = password or os.getenv("MQTT_PASSWORD")
        self.topic = topic or os.getenv("MQTT_TOPIC")
        self.client_id = client_id or os.getenv("CLIENT_ID")
        self.timeout_s = timeout_s or int(os.getenv("TIMEOUT_SEC"))

        self._last_msg_ts: float = time.time()
        self._payloads: List[Any] = []

        # Build client
        self._client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=self.client_id,
            protocol=mqtt.MQTTv311,
            clean_session=False,  # keep backlog while offline
        )
        self._client.username_pw_set(self.user, self.password)
        self._client.tls_set(certifi.where(), tls_version=ssl.PROTOCOL_TLS)

        # Register callbacks
        self._client.on_connect = self._on_connect
        self._client.on_message = self._on_message

    # -----------------------------------------------------------------
    # Callbacks
    # -----------------------------------------------------------------
    def _on_connect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: dict[str, Any],
        rc: int,
        properties: Any | None = None,
    ) -> None:
        """Subscribe once the TLS handshake succeeds."""
        logger.info(f"✅ Connected to {self.host}:{self.port}")
        if rc == mqtt.CONNACK_ACCEPTED:
            client.subscribe(self.topic, qos=1)
        else:
            logger.error(f"❌ Connection refused: {rc}")
            client.disconnect()

    def _on_message(
        self,
        client: mqtt.Client,
        userdata: Any,
        msg: mqtt.MQTTMessage,
    ) -> None:
        """Collect each incoming payload."""
        self._last_msg_ts = time.time()
        try:
            self._payloads.append(json.loads(msg.payload))
        except json.JSONDecodeError:
            self._payloads.append(msg.payload.decode(errors="ignore"))

    # -----------------------------------------------------------------
    # Public API
    # -----------------------------------------------------------------
    def run(self) -> pd.DataFrame:
        """Start draining and return a DataFrame with all messages."""
        self._client.loop_start()
        self._client.connect(self.host, self.port, keepalive=60)

        logger.info("⏰ Waiting for messages …")
        try:
            while True:
                time.sleep(1)
                if time.time() - self._last_msg_ts > self.timeout_s:
                    logger.info(f"⏰ No activity for {self.timeout_s}s – finishing.")
                    break
        finally:
            self._client.loop_stop()
            self._client.disconnect()

        df = self._to_dataframe(self._payloads)
        logger.info(f"✅ Collected {len(df)} rows.")
        return df

    # -----------------------------------------------------------------
    # Helpers
    # -----------------------------------------------------------------
    @staticmethod
    def _to_dataframe(records: list[dict]) -> pd.DataFrame:
        """
        Flatten every payload to the schema:
        srl | device | variable | timestamp | value

        Notes
        -----
        * `timestamp` is converted from epoch-ms to pandas.Timestamp (UTC).
        * Rows that do not conform to the expected structure are skipped
          and reported at the end.
        """
        
        rows: list[dict] = []
        bad: int = 0

        for rec in records:
            if not (isinstance(rec, dict) and isinstance(rec.get("data"), list)):
                bad += 1
                logger.error(f"❌ Invalid record structure: {rec}")
                continue

            srl = rec.get("srl")
            for item in rec["data"]:
                try:
                    ts_ms = int(item["timestamp"])
                    ts = pd.Timestamp(ts_ms, unit="ms")
                    
                    record_to_append = {
                        "srl": srl,
                        "device": item["device"],
                        "variable": item["variable"],
                        "timestamp": ts,
                        "value": float(item["value"]),
                    }
                    rows.append(record_to_append)
                    logger.debug(f"✅ Processed item: {record_to_append}")
                except (KeyError, ValueError, TypeError) as e:
                    logger.error(f"❌ Error processing item: {item}, error: {e}")
                    bad += 1
                except Exception as e:
                    logger.error(f"❌ Unexpected error processing item: {item}")
                    bad += 1

        if bad:
            logger.warning(f"⚠️  Skipped {bad} malformed record(s)")

        return pd.DataFrame(rows, columns=["srl", "device", "variable", "timestamp", "value"])

    @classmethod
    def _check_env_vars(cls) -> None:
        """Check if all required environment variables are set.
        """
        cfg = {key: os.getenv(env, "") for key, env in cls._ENV_MAP.items()}
        if not all(cfg.values()):
            missing = [env for env, val in zip(cls._ENV_MAP.values(), cfg.values()) if not val]
            raise RuntimeError(f"Missing RabbitMQ environment vars: {', '.join(missing)}")

# ---------------------------------------------------------------------
# Script entry point
# ---------------------------------------------------------------------
if __name__ == "__main__":
    df_out = MQTTDrainClient().run()

    # Optional: save to parquet / csv
    out_path = Path("data_dump.parquet")
    df_out.to_parquet(out_path, index=False)
    logger.info(f"✅ DataFrame written to {out_path.resolve()}")
