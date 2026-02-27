import json
import websocket

ws = websocket.WebSocket()
ws.connect("wss://atlas-stream.ripe.net/stream/?client=test")

ws.send(json.dumps(["atlas_subscribe", {
    "streamType": "result",
    "msm": 7000
}]))

for raw in ws:
    msg = json.loads(raw)
    if msg[0] != "atlas_probestatus":
        continue
    ev = msg[1]
    print(json.dumps(msg[1], indent=2))
