"""
STEP 4.3: MQTT subscription utilities for the Step 4 dashboard.

Provides a thin wrapper around paho-mqtt that pushes decoded JSON payloads into
an application queue. Designed to be imported by the Streamlit UI.
"""

from __future__ import annotations

import json
import threading
from dataclasses import dataclass
from queue import Queue
from typing import Callable, Optional

import paho.mqtt.client as mqtt
from paho.mqtt import client as mqtt_client


StatusCallback = Callable[[str], None]


@dataclass
class MQTTSubscriberConfig:
    host: str = "localhost"
    port: int = 1883
    topic: str = "nem/facility/#"
    qos: int = 1
    username: Optional[str] = None
    password: Optional[str] = None
    client_id: str = "nem-dashboard-subscriber"


class MQTTSubscriber:
    """Manage MQTT subscription and forward messages to an application queue."""

    def __init__(
        self,
        queue: Queue,
        config: MQTTSubscriberConfig,
        status_callback: Optional[StatusCallback] = None,
    ) -> None:
        self._queue = queue
        self._config = config
        self._status_callback = status_callback or (lambda _: None)
        self._client: Optional[mqtt.Client] = None
        self._started = False
        self._lock = threading.Lock()

    def start(self) -> None:
        with self._lock:
            if self._started:
                return
            self._client = self._create_client()
            try:
                self._client.connect(self._config.host, self._config.port, keepalive=60)
            except Exception as exc:
                self._queue.put(
                    {
                        "type": "error",
                        "error": f"Failed to connect to MQTT broker: {exc}",
                    }
                )
                self._status_callback("failed")
                raise
            self._client.loop_start()
            self._started = True

    def stop(self) -> None:
        with self._lock:
            if not self._started or not self._client:
                return
            self._client.loop_stop()
            try:
                self._client.disconnect()
            finally:
                self._started = False

    def _create_client(self) -> mqtt.Client:
        try:
            client = mqtt.Client(
                callback_api_version=mqtt_client.CallbackAPIVersion.VERSION2,
                client_id=self._config.client_id,
                clean_session=True,
            )
        except (AttributeError, TypeError):
            client = mqtt.Client(client_id=self._config.client_id, clean_session=True)

        if self._config.username:
            client.username_pw_set(self._config.username, self._config.password)

        client.on_connect = self._handle_connect
        client.on_message = self._handle_message
        client.on_disconnect = self._handle_disconnect
        return client

    # MQTT callbacks -------------------------------------------------

    def _handle_connect(self, client, userdata, flags, reason_code, properties=None):
        if reason_code == 0:
            self._status_callback("connected")
            client.subscribe(self._config.topic, qos=self._config.qos)
        else:
            self._queue.put(
                {
                    "type": "error",
                    "error": f"MQTT connection refused (code={reason_code})",
                }
            )
            self._status_callback("failed")

    def _handle_disconnect(self, client, userdata, flags=None, reason_code=None, properties=None):
        # Paho 1.x sends rc as the third positional arg; 2.x sends flags + rc + properties.
        if reason_code is None and isinstance(flags, int):
            reason_code = flags
        if reason_code is None:
            reason_code = 0

        if reason_code != 0:
            self._queue.put(
                {
                    "type": "warning",
                    "error": f"Unexpected disconnect (code={reason_code}). Retrying...",
                }
            )
        self._status_callback("disconnected")

    def _handle_message(self, client, userdata, message):
        payload = message.payload
        try:
            decoded = payload.decode("utf-8")
            data = json.loads(decoded)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            self._queue.put(
                {
                    "type": "error",
                    "error": f"Failed to decode MQTT payload on {message.topic}: {exc}",
                }
            )
            return

        self._queue.put(
            {
                "type": "message",
                "topic": message.topic,
                "payload": data,
            }
        )


def start_mqtt_subscriber(
    queue: Queue,
    config: Optional[MQTTSubscriberConfig] = None,
    status_callback: Optional[StatusCallback] = None,
) -> MQTTSubscriber:
    """Convenience helper to create and immediately start a subscriber."""
    subscriber = MQTTSubscriber(queue=queue, config=config or MQTTSubscriberConfig(), status_callback=status_callback)
    subscriber.start()
    return subscriber
