import asyncio
import json
import protos.push_pb2 as push_pb2
import snappy
from aiohttp import web
from datetime import datetime

LOG_FILE = "logs/CEF.log"
QUEUE_MAXSIZE = 100000

log_queue = asyncio.Queue(maxsize=QUEUE_MAXSIZE)

def json_to_cef(log: dict) -> str:
    version = "CEF:2"
    device_vendor = log.get("vendor", "CustomVendor")
    device_product = log.get("product", "CustomForwarder")
    device_version = log.get("version", "1.0")
    signature_id = log.get("event_id", "0")
    name = log.get("name", "LogEvent")
    severity = log.get("severity", "5")

    cef_header = f"{version}|{device_vendor}|{device_product}|{device_version}|{signature_id}|{name}|{severity}|"

    extensions = []
    for k, v in log.items():
        if isinstance(v, (dict, list)):
            v = json.dumps(v)
        extensions.append(f"{k}={v}")

    cef_extensions = " ".join(extensions)
    return f"{cef_header}{cef_extensions}\n"

async def worker():
    while True:
        log_entry = await log_queue.get()
        try:
            cef_log = json_to_cef(log_entry)
            with open(LOG_FILE, "a", encoding="utf-8") as f:
                f.write(cef_log)
        except Exception as e:
            print(f"[Worker] Error processing log: {e}")
        finally:
            log_queue.task_done()

async def handle_post(request):
    try:
        rawData = snappy.decompress(await request.read())
        push_req = push_pb2.PushRequest()
        push_req.ParseFromString(rawData)
        for stream in push_req.streams:
            for entry in stream.entries:
                try:
                    await log_queue.put(json.loads(entry.line))
                except asyncio.QueueFull:
                    return web.Response(status=503, text="Queue full, try again later")
        
    except Exception as e:
        print(e)
        return web.Response(status=400, text="Invalid JSON")

    return web.Response(status=202, text="Accepted")

async def init_app():
    app = web.Application()
    app.router.add_post("/ingest", handle_post)
    return app

async def main():
    app = await init_app()
    port = 9000
    asyncio.create_task(worker())

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", port)
    print(f"[+] Log forwarder running on port {port}")
    await site.start()
    await asyncio.Event().wait()

if __name__ == "__main__":
    asyncio.run(main())
