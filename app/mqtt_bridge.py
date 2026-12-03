"""Kết nối MQTT broker. Topic theo tài liệu knx-cho-doi-phan-mem-gateway.md mục 4:
<prefix>/knx/<main>/<middle>/<sub>/state | event | set, thêm <prefix>/status và .../error."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import aiomqtt

log = logging.getLogger("mqtt")

SetHandler = Callable[[str, Any], Awaitable[None]]


class MqttBridge:
    def __init__(self, on_set: SetHandler, on_connected: Callable[[], Awaitable[None]]) -> None:
        self._on_set = on_set
        self._on_connected = on_connected
        self._client: aiomqtt.Client | None = None
        self._task: asyncio.Task | None = None
        self.prefix = "knxgw"
        self.state = "disabled"
        self.error = ""

    async def start(self, cfg: dict[str, Any]) -> None:
        await self.stop()
        self.prefix = (cfg.get("prefix") or "knxgw").strip("/")
        if not cfg.get("enabled"):
            self.state = "disabled"
            return
        self._task = asyncio.create_task(self._run(cfg))

    async def stop(self) -> None:
        if self._task:
            if self._client and self.state == "connected":
                try:
                    await self._client.publish(f"{self.prefix}/status", "offline", retain=True)
                except aiomqtt.MqttError:
                    pass
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        self._client = None
        self.state = "disabled"

    async def _run(self, cfg: dict[str, Any]) -> None:
        status_topic = f"{self.prefix}/status"
        while True:
            self.state = "connecting"
            try:
                async with aiomqtt.Client(
                    hostname=cfg["host"],
                    port=int(cfg.get("port") or 1883),
                    username=cfg.get("username") or None,
                    password=cfg.get("password") or None,
                    identifier=cfg.get("client_id") or None,
                    will=aiomqtt.Will(status_topic, "offline", retain=True),
                ) as client:
                    self._client = client
                    self.state, self.error = "connected", ""
                    log.info("MQTT đã kết nối %s:%s", cfg["host"], cfg.get("port"))
                    await client.publish(status_topic, "online", retain=True)
                    await client.subscribe(f"{self.prefix}/knx/+/+/+/set")
                    await self._on_connected()
                    async for message in client.messages:
                        await self._handle(message)
            except asyncio.CancelledError:
                raise
            except aiomqtt.MqttError as err:
                self._client = None
                self.state, self.error = "error", str(err)
                log.warning("MQTT lỗi: %s, thử lại sau 5 giây", err)
                await asyncio.sleep(5)

    async def _handle(self, message: aiomqtt.Message) -> None:
        parts = message.topic.value.split("/")
        # <prefix...>/knx/<main>/<middle>/<sub>/set
        ga = "/".join(parts[-4:-1])
        raw = message.payload.decode("utf-8", errors="replace") if isinstance(message.payload, bytes) else message.payload
        try:
            data = json.loads(raw) if isinstance(raw, str) else raw
        except json.JSONDecodeError:
            data = raw  # cho phép gửi giá trị trần, ví dụ: 50
        value = data.get("value") if isinstance(data, dict) else data
        try:
            await self._on_set(ga, value)
        except Exception as err:  # noqa: BLE001
            log.warning("Lệnh %s = %r bị từ chối: %s", ga, value, err)
            await self.publish(f"knx/{ga}/error", {"error": str(err), "value": value})

    async def publish(self, sub_topic: str, payload: dict[str, Any], retain: bool = False) -> None:
        if not self._client or self.state != "connected":
            return
        try:
            await self._client.publish(f"{self.prefix}/{sub_topic}",
                                       json.dumps(payload, ensure_ascii=False), retain=retain)
        except aiomqtt.MqttError as err:
            log.warning("Publish lỗi: %s", err)
