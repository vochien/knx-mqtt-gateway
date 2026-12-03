"""Lưu cấu hình và bảng group address (GA) vào thư mục data/ dưới dạng JSON."""

from __future__ import annotations

import copy
import json
import os
from pathlib import Path
from typing import Any

DATA_DIR = Path(os.environ.get("KNXGW_DATA", Path(__file__).resolve().parent.parent / "data"))
CONFIG_FILE = DATA_DIR / "config.json"
GA_FILE = DATA_DIR / "group_addresses.json"

DEFAULT_CONFIG: dict[str, Any] = {
    "knx": {
        "enabled": True,
        "connection_type": "tunneling",  # tunneling | tunneling_tcp | routing
        "host": "192.168.1.200",
        "port": 3671,
        "route_back": True,
        "local_ip": "",
        "individual_address": "",  # chỉ dùng cho routing
    },
    "mqtt": {
        "enabled": False,
        "host": "192.168.4.25",
        "port": 1883,
        "username": "",
        "password": "",
        "client_id": "knx-mqtt-gateway",
        "prefix": "knxgw",
    },
}


def _read_json(path: Path, default: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return copy.deepcopy(default)


def _write_json(path: Path, data: Any) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def ga_sort_key(ga: str) -> tuple[int, ...]:
    try:
        return tuple(int(p) for p in ga.split("/"))
    except ValueError:
        return (1 << 30,)


class Store:
    def __init__(self) -> None:
        cfg = _read_json(CONFIG_FILE, DEFAULT_CONFIG)
        # bổ sung khóa mới nếu file cũ thiếu
        self.config: dict[str, Any] = copy.deepcopy(DEFAULT_CONFIG)
        for section, values in cfg.items():
            self.config.setdefault(section, {}).update(values)
        self.gas: dict[str, dict[str, Any]] = _read_json(GA_FILE, {})

    def save_config(self, new: dict[str, Any]) -> None:
        for section in ("knx", "mqtt"):
            if section in new:
                self.config[section].update(new[section])
        _write_json(CONFIG_FILE, self.config)

    def save_gas(self) -> None:
        _write_json(GA_FILE, self.gas)

    def replace_gas(self, gas: dict[str, dict[str, Any]]) -> None:
        """Import lại: giữ các cột người dùng đã sửa của GA cũ (publish, cho phép ghi, đọc khi khởi động)."""
        for ga, item in gas.items():
            old = self.gas.get(ga)
            if old and old.get("edited"):
                for key in ("publish", "command", "read_on_start", "dpt"):
                    item[key] = old[key]
                item["edited"] = True
        self.gas = dict(sorted(gas.items(), key=lambda kv: ga_sort_key(kv[0])))
        self.save_gas()


def parse_knxproj(path: str, password: str | None) -> dict[str, dict[str, Any]]:
    """Đọc file .knxproj và tạo bảng GA theo luật trong tài liệu import-knxproj-truong-du-lieu.md:
    W -> command, T hoặc R -> feedback, R -> đọc khi khởi động."""
    from xknxproject import XKNXProj

    project = XKNXProj(path=path, password=password or None).parse()
    objects = project["communication_objects"]
    ranges = _flatten_ranges(project.get("group_ranges", {}))

    result: dict[str, dict[str, Any]] = {}
    for ga, info in project["group_addresses"].items():
        flags = {"read": False, "write": False, "transmit": False}
        for co_id in info.get("communication_object_ids", []):
            co_flags = objects.get(co_id, {}).get("flags", {})
            for key in flags:
                flags[key] = flags[key] or bool(co_flags.get(key))

        dpt = info.get("dpt")
        if dpt and dpt.get("sub") is not None:
            dpt_str = f"{dpt['main']}.{dpt['sub']:03d}"
        elif dpt:
            dpt_str = str(dpt["main"])
        else:
            dpt_str = ""

        parts = ga.split("/")
        result[ga] = {
            "name": info.get("name", ""),
            "description": info.get("description", ""),
            "group": " › ".join(
                ranges[k] for k in ("/".join(parts[:1]), "/".join(parts[:2])) if k in ranges and len(parts) == 3
            ),
            "dpt": dpt_str,
            "flags": "".join(c for c, k in (("R", "read"), ("W", "write"), ("T", "transmit")) if flags[k]),
            "command": flags["write"],
            "feedback": flags["read"] or flags["transmit"],
            "read_on_start": flags["read"],
            "publish": True,
        }
    return result


def _flatten_ranges(ranges: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for key, rng in ranges.items():
        out[key] = rng.get("name", "")
        out.update(_flatten_ranges(rng.get("group_ranges", {})))
    return out
