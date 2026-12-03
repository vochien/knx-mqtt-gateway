"""Kết nối bus KNX qua KNXnet/IP bằng thư viện xknx (cùng thư viện Home Assistant dùng)."""

from __future__ import annotations

import asyncio
import dataclasses
import enum
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Any

from xknx import XKNX
from xknx.core import XknxConnectionState
from xknx.dpt import DPTArray, DPTBase, DPTBinary
from xknx.io import ConnectionConfig, ConnectionType
from xknx.telegram import GroupAddress, Telegram, TelegramDirection
from xknx.telegram.apci import GroupValueRead, GroupValueResponse, GroupValueWrite

log = logging.getLogger("knx")

CONNECTION_TYPES = {
    "tunneling": ConnectionType.TUNNELING,
    "tunneling_tcp": ConnectionType.TUNNELING_TCP,
    "routing": ConnectionType.ROUTING,
}


def transcoder(dpt: str) -> type[DPTBase] | None:
    if not dpt:
        return None
    try:
        return DPTBase.parse_transcoder(dpt)
    except Exception:  # noqa: BLE001
        return None


def to_json_value(value: Any) -> Any:
    """Đổi giá trị xknx (enum, dataclass...) thành kiểu JSON được."""
    if isinstance(value, enum.Enum):
        return value.value if isinstance(value.value, bool) else value.name.lower()
    if hasattr(value, "as_dict"):
        return value.as_dict()
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return dataclasses.asdict(value)
    if isinstance(value, datetime):
        return value.isoformat()
    return value


def decode(payload: DPTArray | DPTBinary, dpt: str) -> Any:
    tc = transcoder(dpt)
    if tc is not None:
        try:
            return to_json_value(tc.from_knx(payload))
        except Exception:  # noqa: BLE001  sai DPT so với payload -> trả byte thô
            pass
    if isinstance(payload, DPTBinary):
        return payload.value
    return list(payload.value)


def encode(value: Any, dpt: str) -> DPTArray | DPTBinary:
    tc = transcoder(dpt)
    if tc is None:
        raise ValueError(f"GA chưa có DPT hợp lệ ('{dpt}'), không mã hoá được")
    try:
        return tc.to_knx(value)
    except Exception as err:  # noqa: BLE001
        raise ValueError(f"Giá trị {value!r} không hợp lệ cho DPT {dpt}: {err}") from err


TelegramHandler = Callable[[dict[str, Any]], Awaitable[None]]


class KnxBus:
    def __init__(self, get_dpt: Callable[[str], str], on_telegram: TelegramHandler,
                 on_connected: Callable[[], Awaitable[None]]) -> None:
        self._get_dpt = get_dpt
        self._on_telegram = on_telegram
        self._on_connected = on_connected
        self._xknx: XKNX | None = None
        self._task: asyncio.Task | None = None
        self.state = "disabled"
        self.error = ""

    @property
    def own_address(self) -> str:
        return str(self._xknx.current_address) if self._xknx else ""

    async def start(self, cfg: dict[str, Any]) -> None:
        await self.stop()
        if not cfg.get("enabled"):
            self.state = "disabled"
            return
        self._task = asyncio.create_task(self._supervise(cfg))

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        if self._xknx and self._xknx.started.is_set():
            await self._xknx.stop()
        self._xknx = None
        self.state = "disabled"

    async def _supervise(self, cfg: dict[str, Any]) -> None:
        """Kết nối, nếu lỗi thì thử lại sau 10 giây. Khi đã kết nối, xknx tự nối lại nếu rớt."""
        while True:
            conn = ConnectionConfig(
                connection_type=CONNECTION_TYPES.get(cfg.get("connection_type"), ConnectionType.TUNNELING),
                gateway_ip=cfg.get("host") or None,
                gateway_port=int(cfg.get("port") or 3671),
                route_back=bool(cfg.get("route_back")),
                local_ip=cfg.get("local_ip") or None,
                individual_address=cfg.get("individual_address") or None,
            )
            self._xknx = XKNX(
                connection_config=conn,
                telegram_received_cb=self._telegram_cb,
                connection_state_changed_cb=self._state_cb,
            )
            self.state = "connecting"
            try:
                await self._xknx.start()
                self.error = ""
                await asyncio.Event().wait()  # giữ task sống tới khi stop()
            except asyncio.CancelledError:
                raise
            except Exception as err:  # noqa: BLE001
                self.state = "error"
                self.error = str(err)
                log.warning("Không kết nối được KNX: %s", err)
                try:
                    await self._xknx.stop()
                except Exception:  # noqa: BLE001
                    pass
                await asyncio.sleep(10)

    def _state_cb(self, state: XknxConnectionState) -> None:
        self.state = state.name.lower()
        log.info("KNX %s (địa chỉ %s)", self.state, self.own_address)
        if state is XknxConnectionState.CONNECTED:
            asyncio.get_running_loop().create_task(self._on_connected())

    def _telegram_cb(self, telegram: Telegram) -> None:
        asyncio.get_running_loop().create_task(self._dispatch(telegram))

    async def _dispatch(self, telegram: Telegram) -> None:
        if not isinstance(telegram.destination_address, GroupAddress):
            return
        ga = str(telegram.destination_address)
        payload = telegram.payload
        if isinstance(payload, GroupValueWrite):
            kind, value, raw = "write", decode(payload.value, self._get_dpt(ga)), payload.value
        elif isinstance(payload, GroupValueResponse):
            kind, value, raw = "response", decode(payload.value, self._get_dpt(ga)), payload.value
        elif isinstance(payload, GroupValueRead):
            kind, value, raw = "read", None, None
        else:
            return
        await self._on_telegram({
            "direction": "in" if telegram.direction is TelegramDirection.INCOMING else "out",
            "src": str(telegram.source_address),
            "ga": ga,
            "type": kind,
            "value": value,
            "raw": _raw_hex(raw),
        })

    def _require_connected(self) -> XKNX:
        if not self._xknx or self.state != "connected":
            raise RuntimeError("Chưa kết nối KNX")
        return self._xknx

    async def write(self, ga: str, value: Any, dpt: str) -> dict[str, Any]:
        xknx = self._require_connected()
        payload = encode(value, dpt)
        await xknx.telegrams.put(Telegram(destination_address=GroupAddress(ga), payload=GroupValueWrite(payload)))
        return {"direction": "out", "src": self.own_address, "ga": ga, "type": "write",
                "value": decode(payload, dpt), "raw": _raw_hex(payload)}

    async def read(self, ga: str) -> dict[str, Any]:
        xknx = self._require_connected()
        await xknx.telegrams.put(Telegram(destination_address=GroupAddress(ga), payload=GroupValueRead()))
        return {"direction": "out", "src": self.own_address, "ga": ga, "type": "read", "value": None, "raw": ""}


def _raw_hex(raw: DPTArray | DPTBinary | None) -> str:
    if raw is None:
        return ""
    if isinstance(raw, DPTBinary):
        return f"{raw.value:02X} (bit)"
    return " ".join(f"{b:02X}" for b in raw.value)


__all__ = ["KnxBus", "decode", "encode"]
