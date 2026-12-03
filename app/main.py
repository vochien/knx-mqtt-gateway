"""KNX ⇄ MQTT gateway (bản demo). Chạy: uvicorn app.main:app --host 0.0.0.0 --port 8080"""

from __future__ import annotations

import asyncio
import itertools
import logging
import tempfile
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse
from pydantic import BaseModel

from .knx_bus import KnxBus
from .mqtt_bridge import MqttBridge
from .store import Store, parse_knxproj

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
log = logging.getLogger("gateway")

STATIC = Path(__file__).resolve().parent / "static"


class Gateway:
    def __init__(self) -> None:
        self.store = Store()
        self.monitor: deque[dict[str, Any]] = deque(maxlen=500)
        self._ids = itertools.count(1)
        self.last_state: dict[str, dict[str, Any]] = {}  # GA -> payload /state gần nhất (để publish lại)
        self.last_value: dict[str, dict[str, Any]] = {}  # GA -> giá trị gần nhất trên bus (cho giao diện)
        self.knx = KnxBus(self.dpt_of, self.on_telegram, self.on_knx_connected)
        self.mqtt = MqttBridge(self.on_set, self.on_mqtt_connected)

    def dpt_of(self, ga: str) -> str:
        return self.store.gas.get(ga, {}).get("dpt", "")

    async def start(self) -> None:
        await self.mqtt.start(self.store.config["mqtt"])
        await self.knx.start(self.store.config["knx"])

    async def stop(self) -> None:
        await self.knx.stop()
        await self.mqtt.stop()

    def _record(self, t: dict[str, Any]) -> dict[str, Any]:
        t["id"] = next(self._ids)
        t["ts"] = datetime.now().astimezone().isoformat(timespec="milliseconds")
        t["name"] = self.store.gas.get(t["ga"], {}).get("name", "")
        t["dpt"] = self.dpt_of(t["ga"])
        self.monitor.append(t)
        if t["type"] in ("write", "response"):
            self.last_value[t["ga"]] = {"value": t["value"], "ts": t["ts"], "src": t["src"]}
        return t

    # ---- KNX -> MQTT (mục 4.1 tài liệu gateway) -------------------------------------------
    async def on_telegram(self, t: dict[str, Any]) -> None:
        t = self._record(t)
        if t["type"] == "read":
            return  # Read của thiết bị khác: bỏ qua
        ga_cfg = self.store.gas.get(t["ga"])
        if not ga_cfg or not ga_cfg.get("publish"):
            return
        payload = {"value": t["value"], "name": t["name"], "dpt": t["dpt"], "src": t["src"], "ts": t["ts"]}
        if ga_cfg.get("feedback"):
            self.last_state[t["ga"]] = payload
            await self.mqtt.publish(f"knx/{t['ga']}/state", payload, retain=True)
        if ga_cfg.get("command") or not ga_cfg.get("feedback"):
            await self.mqtt.publish(f"knx/{t['ga']}/event", payload)

    # ---- MQTT -> KNX (mục 4.2) ------------------------------------------------------------
    async def on_set(self, ga: str, value: Any) -> None:
        ga_cfg = self.store.gas.get(ga)
        if not ga_cfg:
            raise ValueError("GA không có trong bảng cấu hình")
        if not ga_cfg.get("command"):
            raise ValueError("GA không cho phép ghi (không phải Command)")
        await self.write(ga, value)

    async def write(self, ga: str, value: Any) -> dict[str, Any]:
        t = self._record(await self.knx.write(ga, value, self.dpt_of(ga)))
        # Không tự sửa /state: trạng thái chỉ cập nhật khi actuator báo về.
        await self.mqtt.publish(f"knx/{ga}/event", {"value": t["value"], "name": t["name"], "dpt": t["dpt"],
                                                     "src": t["src"], "ts": t["ts"]})
        return t

    async def read(self, ga: str) -> dict[str, Any]:
        return self._record(await self.knx.read(ga))

    # ---- Khởi động / kết nối lại (mục 4.3) -------------------------------------------------
    async def on_knx_connected(self) -> None:
        targets = [ga for ga, c in self.store.gas.items() if c.get("read_on_start")]
        log.info("Đọc %d GA khi khởi động", len(targets))
        for ga in targets:
            try:
                await self.read(ga)
            except RuntimeError:
                return
            await asyncio.sleep(0.2)  # giãn cách, không gửi dồn dập lên bus

    async def on_mqtt_connected(self) -> None:
        for ga, payload in self.last_state.items():
            await self.mqtt.publish(f"knx/{ga}/state", payload, retain=True)


gw = Gateway()


@asynccontextmanager
async def lifespan(_: FastAPI):
    await gw.start()
    yield
    await gw.stop()


app = FastAPI(title="KNX MQTT Gateway", lifespan=lifespan)


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC / "index.html")


@app.get("/api/status")
async def status() -> dict[str, Any]:
    return {
        "knx": {"state": gw.knx.state, "error": gw.knx.error, "address": gw.knx.own_address},
        "mqtt": {"state": gw.mqtt.state, "error": gw.mqtt.error, "prefix": gw.mqtt.prefix},
        "ga_count": len(gw.store.gas),
    }


@app.get("/api/config")
async def get_config() -> dict[str, Any]:
    return gw.store.config


@app.put("/api/config")
async def put_config(body: dict[str, Any]) -> dict[str, Any]:
    gw.store.save_config(body)
    await gw.stop()
    await gw.start()
    return gw.store.config


@app.get("/api/gas")
async def get_gas() -> dict[str, Any]:
    return {ga: {**c, "last": gw.last_value.get(ga)} for ga, c in gw.store.gas.items()}


class GaUpdate(BaseModel):
    ga: str
    publish: bool | None = None
    command: bool | None = None
    feedback: bool | None = None
    read_on_start: bool | None = None
    dpt: str | None = None


@app.post("/api/gas/update")
async def update_ga(body: GaUpdate) -> dict[str, Any]:
    item = gw.store.gas.get(body.ga)
    if not item:
        raise HTTPException(404, "Không có GA này")
    for key, value in body.model_dump(exclude={"ga"}, exclude_none=True).items():
        item[key] = value
    item["edited"] = True
    gw.store.save_gas()
    return item


@app.post("/api/import")
async def import_project(file: UploadFile = File(...), password: str = Form("")) -> dict[str, Any]:
    with tempfile.NamedTemporaryFile(suffix=".knxproj", delete=False) as tmp:
        tmp.write(await file.read())
        path = tmp.name
    try:
        gas = await asyncio.to_thread(parse_knxproj, path, password)
    except Exception as err:  # noqa: BLE001
        raise HTTPException(400, f"Không đọc được project: {err}") from err
    finally:
        Path(path).unlink(missing_ok=True)
    gw.store.replace_gas(gas)
    return {"count": len(gas)}


class WriteBody(BaseModel):
    ga: str
    value: Any


@app.post("/api/write")
async def api_write(body: WriteBody) -> dict[str, Any]:
    try:
        return await gw.write(body.ga, body.value)
    except (ValueError, RuntimeError) as err:
        raise HTTPException(400, str(err)) from err


class ReadBody(BaseModel):
    ga: str


@app.post("/api/read")
async def api_read(body: ReadBody) -> dict[str, Any]:
    try:
        return await gw.read(body.ga)
    except RuntimeError as err:
        raise HTTPException(400, str(err)) from err


@app.get("/api/telegrams")
async def telegrams(after: int = 0) -> list[dict[str, Any]]:
    return [t for t in gw.monitor if t["id"] > after]
