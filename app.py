# app.py
import asyncio
import contextlib
import json
import math
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Dict, Optional
from xml.etree.ElementTree import Element, SubElement, tostring

from aiomqtt import Client as MqttClient
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel
from websockets.asyncio.client import connect as ws_connect
from websockets.exceptions import ConnectionClosedError, ConnectionClosedOK

# ============ 環境變數（可用 .env 管理） ============
load_dotenv()
# 測試用 WS 指向本機模擬器
WS_BASE = os.getenv("SKYDIO_WS_BASE", "")
# 這裡不驗證 token，測試用置空
API_TOKEN = os.getenv("SKYDIO_API_TOKEN", "")

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USER") or None
MQTT_PASS = os.getenv("MQTT_PASS") or None


# ============ JSON → CoT XML =============
def telemetry_json_to_cot_xml(msg: dict) -> bytes:
    """
    將 JSON 遙測資料轉換為 CoT (Cursor on Target) XML 格式
    """
    current_time = datetime.now(timezone.utc)
    time_str = current_time.strftime("%Y-%m-%dT%H:%M:%SZ")
    start_time = current_time.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    stale_time = current_time.replace(hour=current_time.hour + 1).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    # 建立根元素 event
    event = Element("event")
    event.set("version", "2.0")
    event.set("uid", msg.get("serial", "Unknown"))
    event.set("type", "a-f-A-M-H-Q")  # 友軍-固定翼-空中-軍用-直升機-四旋翼
    event.set("how", "m-g")  # machine-generated
    event.set("time", time_str)
    event.set("start", start_time)
    event.set("stale", stale_time)

    # 位置資訊 point 元素
    point = SubElement(event, "point")
    point.set("lat", str(msg.get("lat", 0.0)))
    point.set("lon", str(msg.get("lon", 0.0)))
    point.set("hae", str(msg.get("alt_msl", 0.0)))  # Height Above Ellipsoid
    point.set("ce", "0.0")  # Circular Error
    point.set("le", "0.0")  # Linear Error

    # 詳細資訊 detail 元素
    detail = SubElement(event, "detail")

    # 視頻串流資訊
    video = SubElement(detail, "__video")
    video.set("url", "rtsp://172.20.10.2:8554/x10d")  # 預設 RTSP URL

    # UAS 工具資訊
    uastool = SubElement(detail, "_uastool")
    uastool.set("extendedCot", "true")
    uastool.set("activeRoute", "false")

    # 航跡資訊
    track = SubElement(detail, "track")
    yaw_rad = msg.get("gimbal_yaw", 0.0)

    yaw_degrees = math.degrees(yaw_rad)
    # 正規化到 0 ~ 360
    yaw_degrees = (yaw_degrees + 360) % 360

    track.set("course", str(yaw_degrees))

    # 感測器資訊
    sensor = SubElement(detail, "sensor")
    sensor.set("vfov", "30.333232104052637")  # 垂直視野
    sensor.set("elevation", str(msg.get("pitch", 0.0)))
    sensor.set("roll", str(msg.get("roll", 0.0)))
    sensor.set("range", "100")
    sensor.set("azimuth", str(yaw_degrees))
    sensor.set("displayMagneticReference", "0")
    sensor.set("fov", "39.69071079528058")  # 水平視野

    # 空間姿態資訊
    spatial = SubElement(detail, "spatial")
    attitude = SubElement(spatial, "attitude")
    attitude.set("roll", str(msg.get("roll", 0.0)))
    attitude.set("pitch", str(msg.get("pitch", 0.0)))
    attitude.set("yaw", str(msg.get("yaw", 0.0)))

    spin = SubElement(spatial, "spin")
    spin.set("roll", "0.0")
    spin.set("pitch", "0.0")
    spin.set("yaw", "0.0")

    # 載具資訊
    vehicle = SubElement(detail, "vehicle")
    battery_percent = msg.get("battery", 0.0)
    if isinstance(battery_percent, float) and battery_percent <= 1.0:
        battery_percent = int(battery_percent * 100)

    vehicle.set("goHomeBatteryPercent", "-2147483648")
    vehicle.set("hal", "-2147483648")
    vehicle.set("flightTimeRemaining", "-2147483648")
    vehicle.set("typeTag", "_MAVLink_")
    vehicle.set("batteryRemainingCapacity", str(battery_percent))
    vehicle.set("isFlying", "true")
    vehicle.set("flightTime", "-2147483648")
    vehicle.set("type", "MAV")
    vehicle.set("batteryMaxCapacity", "100")

    # 聯絡資訊
    contact = SubElement(detail, "contact")
    contact.set("callsign", msg.get("serial", "Unknown"))

    # 使用者圖示
    SubElement(detail, "usericon")

    # Flow tags
    flow_tags = SubElement(detail, "_flow-tags_")
    flow_tags.set("TAK-Server-89506803d632418e9c435853e9689063", time_str)

    # 遙控距離
    SubElement(event, "rc_distance").text = "0"

    # 速度
    SubElement(event, "speed").text = str(msg.get("speed", 0.0))

    return tostring(event, encoding="utf-8", xml_declaration=False)


# ============ MQTT（aiomqtt） ============
class MQTT:
    _client: Optional[MqttClient] = None

    @classmethod
    async def start(cls):
        if cls._client is None:
            cls._client = MqttClient(
                hostname=MQTT_HOST,
                port=MQTT_PORT,
                username=MQTT_USER,
                password=MQTT_PASS,
            )
            await cls._client.__aenter__()

    @classmethod
    async def stop(cls):
        if cls._client is not None:
            await cls._client.__aexit__(None, None, None)
            cls._client = None

    @classmethod
    async def publish_xml(cls, serial: str, xml_payload: bytes):
        if cls._client is None:
            raise RuntimeError("MQTT client not started")
        topic = f"/data/{serial}"
        await cls._client.publish(topic, payload=xml_payload, qos=0, retain=False)


# ============ WS 訂閱任務管理 ============
subscriptions: Dict[str, asyncio.Task] = {}


async def start_ws_subscription(serial: str):
    await stop_ws_subscription(serial)

    async def runner():
        backoff = 1
        url = f"{WS_BASE}/{serial}"
        if API_TOKEN:
            url += f"?token={API_TOKEN}"
        while True:
            try:
                async with ws_connect(url) as ws:
                    backoff = 1
                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                        except Exception:
                            continue
                        if msg.get("type") != "status":
                            continue
                        xml_bytes = telemetry_json_to_cot_xml(msg)
                        await MQTT.publish_xml(serial, xml_bytes)
            except (ConnectionClosedOK, ConnectionClosedError):
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)
            except Exception:
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)

    task = asyncio.create_task(runner(), name=f"ws-{serial}")
    subscriptions[serial] = task


async def stop_ws_subscription(serial: str):
    t = subscriptions.pop(serial, None)
    if t and not t.done():
        t.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t


# ============ Webhook 模型 ============
class FlightStateResource(BaseModel):
    type: str  # FLIGHT_START / FLIGHT_END
    vehicle_serial: str
    flight_id: Optional[str] = None


class WebhookPayload(BaseModel):
    event_type: str
    data: dict


# ============ FastAPI（lifespan） ============
@asynccontextmanager
async def lifespan(app: FastAPI):
    await MQTT.start()
    try:
        yield
    finally:
        # 關閉所有 WS 任務與 MQTT
        for s in list(subscriptions.keys()):
            await stop_ws_subscription(s)
        await MQTT.stop()


app = FastAPI(
    title="Skydio Live Telemetry → MQTT (aiomqtt)",
    lifespan=lifespan,
)


@app.post("/webhook/skydio")
async def skydio_webhook(req: Request):
    body = await req.json()
    try:
        payload = WebhookPayload(**body)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"invalid payload: {e}")

    if payload.event_type != "skydio.cloud.event.flight_state":
        return {"status": "ignored"}

    resource = FlightStateResource(**payload.data["resource"])
    serial = resource.vehicle_serial

    if resource.type == "FLIGHT_START":
        await start_ws_subscription(serial)
        return {"status": "ws_started", "serial": serial}

    if resource.type == "FLIGHT_END":
        await stop_ws_subscription(serial)
        return {"status": "ws_stopped", "serial": serial}

    return {"status": "ignored"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app:app", host="0.0.0.0", port=8080, reload=True)
