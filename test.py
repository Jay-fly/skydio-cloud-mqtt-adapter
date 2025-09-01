# telemetry_ws_sim.py
import asyncio
import json
import math
import time
from urllib.parse import urlparse

from websockets.server import serve


async def handler(websocket):
    # 解析路徑 /data/<serial>
    path = urlparse(websocket.path).path  # e.g. "/data/Skydio2-TEST"
    parts = path.strip("/").split("/")
    if len(parts) != 2 or parts[0] != "data":
        await websocket.close()
        return

    serial = parts[1]
    print(f"[WS-SIM] client connected for serial={serial}")

    # 簡單軌跡：圍繞中心點的小圓運動（每秒 5 筆）
    lat0, lon0 = 25.0330, 121.5654  # 台北 101 附近
    r = 0.0005  # 約 55m 級距
    t0 = time.time()
    i = 0
    try:
        while True:
            t = time.time() - t0
            # 簡單圓周（只是測試）
            lat = lat0 + r * math.sin(t / 5.0)
            lon = lon0 + r * math.cos(t / 5.0)
            msg = {
                "type": "status",
                "tm": int(time.time() * 1000),
                "serial": serial,
                "rssi": -55,
                "battery": max(0.0, 0.95 - (i * 0.0005)),
                "lat": lat,
                "lon": lon,
                "alt_msl": 100.0 + 5.0 * math.sin(t / 10.0),
                "alt_above_launch": 5.0 + 0.5 * math.sin(t / 3.0),
                "speed": 5.0 + 0.5 * math.cos(t / 2.0),
                "roll": 0.0,
                "pitch": 0.0,
                "yaw": (t * 10.0) % 360,
                "gimbal_roll": 0.0,
                "gimbal_pitch": -0.2,
                "gimbal_yaw": 0.0,
                "mission": {
                    "state": "RUNNING",
                    "name": "SIM_MISSION",
                    "waypoint_index": (i % 10),
                    "total_waypoints": 10,
                    "remaining_time_estimate": 300 - i,
                    "remaining_distance_estimate": 1200 - i * 2,
                },
            }
            await websocket.send(json.dumps(msg))
            i += 1
            await asyncio.sleep(0.2)  # 5Hz
    except Exception as e:
        print(f"[WS-SIM] connection closed for {serial}: {e}")


async def main():
    async with serve(handler, "0.0.0.0", 8765):
        print("[WS-SIM] running at ws://0.0.0.0:8765, path /data/<serial>")
        await asyncio.Future()  # run forever


if __name__ == "__main__":
    asyncio.run(main())
