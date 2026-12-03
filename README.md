# KNX ⇄ MQTT Gateway (bản demo)

Chương trình nối bus KNX (qua KNX/IP interface, ví dụ spaceLYnk) với MQTT broker, có trang web để cài đặt. Dùng thư viện `xknx` (cùng thư viện Home Assistant dùng) và `xknxproject` để đọc file `.knxproj`.

Luật xử lý theo `1.doc/knx-cho-doi-phan-mem-gateway.md` mục 4 và `1.doc/import-knxproj-truong-du-lieu.md`.

## Cấu trúc

| File | Vai trò |
| --- | --- |
| `app/main.py` | Web API (FastAPI) và logic gateway: KNX → MQTT, MQTT → KNX, đọc khi khởi động |
| `app/knx_bus.py` | Kết nối KNXnet/IP, mã hoá / giải mã DPT |
| `app/mqtt_bridge.py` | Kết nối broker, subscribe `/set`, publish `/state`, `/event` |
| `app/store.py` | Lưu cấu hình, bảng GA trong `data/`; import `.knxproj` |
| `app/static/index.html` | Giao diện: Kết nối, Group address, Group monitor |

## Cài và chạy (Ubuntu)

```sh
sudo apt install python3-venv          # nếu chưa có
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
./run.sh                               # web ở http://localhost:8080 (đổi cổng: PORT=9000 ./run.sh)
```

## Sử dụng

1. Tab **Kết nối**: điền KNX/IP (host, port, route back nếu nằm sau NAT) và MQTT broker, bấm **Lưu và kết nối lại**.
2. Tab **Group address**: import `.knxproj`. Cột Command / Feedback / Đọc KĐ được điền tự động từ cờ ETS, sửa tay được.
3. Tab **Group monitor**: xem telegram trên bus.

## Topic MQTT

Tiền tố mặc định `knxgw`.

| Topic | Chiều | Retain | Khi nào |
| --- | --- | --- | --- |
| `knxgw/status` | GW → app | Có | `online` / `offline` |
| `knxgw/knx/<a>/<b>/<c>/state` | GW → app | Có | Telegram Write/Response trên GA Feedback |
| `knxgw/knx/<a>/<b>/<c>/event` | GW → app | Không | Telegram trên GA Command, và mỗi lệnh gateway gửi |
| `knxgw/knx/<a>/<b>/<c>/set` | App → GW | Không | Ghi xuống bus; chỉ GA Command |
| `knxgw/knx/<a>/<b>/<c>/error` | GW → app | Không | Lệnh `/set` bị từ chối |

Payload: `{"value": 75, "name": "Value", "dpt": "5.001", "src": "1.1.2", "ts": "..."}`. Lệnh `/set` nhận `{"value": true}` hoặc giá trị trần (`50`).

## Sửa format topic / payload cho khớp app mobile

Toàn bộ quy định topic nằm ở 2 file:

| Muốn đổi | Sửa ở |
| --- | --- |
| Topic gateway subscribe để nhận lệnh (`.../set`) | `app/mqtt_bridge.py`, hàm `_run`: dòng `client.subscribe(...)` |
| Cách lấy GA và giá trị từ topic, payload lệnh | `app/mqtt_bridge.py`, hàm `_handle` |
| Topic và payload trạng thái (`/state`, `/event`) | `app/main.py`, hàm `Gateway.on_telegram` và `Gateway.write` |
| Topic báo lỗi | `app/mqtt_bridge.py`, cuối hàm `_handle` |
| Topic online/offline | `app/mqtt_bridge.py`, biến `status_topic` |

`MqttBridge.publish(sub_topic, payload)` tự thêm tiền tố cấu hình ở trang web vào trước `sub_topic`.

Thử nhanh không cần bus KNX: tắt KNX ở tab Kết nối, bật MQTT, publish lệnh và xem log `gateway.log` hoặc topic `.../error`.

## Chưa làm (bản demo)

- Chờ GA trạng thái ghép sau lệnh, báo "không có phản hồi" (mục 4.2 bước 5–7).
- Polling GA chỉ có cờ R.
- KNX Secure / keyring, đăng nhập trang web, TLS cho MQTT.
