import json
import signal
import snappy
import asyncio
import logging
import aiofiles
from aiohttp import web
from typing import List
from datetime import datetime

import protos.push_pb2 as push_pb2

LOG_FILE = "logs/CEF.log"
QUEUE_MAXSIZE = 100000
NUM_WORKERS = 4
BATCH_SIZE = 1000
FLUSH_INTERVAL = 1.0
PORT = 9000
QUEUE_UTILIZATION = 0
CUR_QUEUE_SIZE = 0

log_queue: asyncio.Queue = asyncio.Queue(maxsize=QUEUE_MAXSIZE)
shutdown_event = asyncio.Event()
worker_tasks: List[asyncio.Task] = []

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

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
            v = json.dumps(v, separators=(",", ":"), ensure_ascii=False)
        else:
            if isinstance(v, str):
                v = v.replace("\n", "\\n").replace("\r", "\\r")
        extensions.append(f"{k}={v}")

    cef_extensions = " ".join(extensions)
    return f"{cef_header}{cef_extensions}\n"


async def flush_logs(batch: List[str]) -> None:
    if not batch:
        return
    try:
        async with aiofiles.open(LOG_FILE, "a", encoding="utf-8") as f:
            await f.writelines(batch)
    except Exception as e:
        logging.exception("Failed to flush logs: %s", e)


async def worker(worker_id: int):
    global QUEUE_UTILIZATION, CUR_QUEUE_SIZE
    logging.info("Worker %d started", worker_id)
    try:
        while True:
            batch = []
            try:
                item = await asyncio.wait_for(log_queue.get(), timeout=FLUSH_INTERVAL)
            except asyncio.TimeoutError:
                if shutdown_event.is_set():
                    if log_queue.empty():
                        break
                continue
            except Exception:
                logging.exception("Worker %d encountered error waiting for queue", worker_id)
                continue

            QUEUE_UTILIZATION = log_queue.qsize()/log_queue.maxsize
            CUR_QUEUE_SIZE = log_queue.qsize()
            logging.info(f"Current Queue utilization: {QUEUE_UTILIZATION}")
            batch.append(json_to_cef(item))

            for _ in range(BATCH_SIZE - 1):
                try:
                    next_item = log_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                batch.append(json_to_cef(next_item))

            try:
                await flush_logs(batch)
            except Exception:
                logging.exception("Worker %d: error flushing batch", worker_id)
            finally:
                for _ in range(len(batch)):
                    try:
                        log_queue.task_done()
                    except Exception:
                        logging.exception("Worker %d: task_done error", worker_id)

            if shutdown_event.is_set() and log_queue.empty():
                break

    except asyncio.CancelledError:
        logging.info("Worker %d cancelled", worker_id)
    finally:
        extra_batch = []
        while True:
            try:
                item = log_queue.get_nowait()
                extra_batch.append(json_to_cef(item))
            except asyncio.QueueEmpty:
                break
        if extra_batch:
            try:
                await flush_logs(extra_batch)
            except Exception:
                logging.exception("Worker %d: error flushing final batch", worker_id)
            finally:
                for _ in extra_batch:
                    try:
                        log_queue.task_done()
                    except Exception:
                        logging.exception("Worker %d: final task_done error", worker_id)

        logging.info("Worker %d exiting", worker_id)


async def handle_post(request: web.Request) -> web.Response:
    try:
        raw = await request.read()
        try:
            rawData = snappy.decompress(raw)
        except Exception as e:
            logging.exception("Snappy decompress failed")
            return web.Response(status=400, text="Bad snappy payload")

        push_req = push_pb2.PushRequest()
        try:
            push_req.ParseFromString(rawData)
        except Exception:
            logging.exception("Protobuf parse failed")
            return web.Response(status=400, text="Invalid protobuf")

        pushed = 0
        for stream in push_req.streams:
            for entry in stream.entries:
                try:
                    obj = json.loads(entry.line)
                except Exception:
                    logging.exception("Invalid JSON in entry.line")
                    continue
                try:
                    log_queue.put_nowait(obj)
                    pushed += 1
                except asyncio.QueueFull:
                    logging.warning("Queue full, temporarily dropping request")
                    return web.Response(status=429, text="Queue full, try again later")

        return web.Response(status=202, text=f"Accepted: {pushed} items")
    except Exception:
        logging.exception("Unhandled exception in handle_post")
        return web.Response(status=500, text="Internal error")


async def handle_health(request: web.Request) -> web.Response:
    print(QUEUE_UTILIZATION)
    data = {
        "status": "ok" if not shutdown_event.is_set() else "shutting_down",
        "cur_queue_size": CUR_QUEUE_SIZE,
        "max_queue_size": QUEUE_MAXSIZE,
        "queue_utilization": QUEUE_UTILIZATION,
        "time": datetime.now().isoformat(),
    }
    return web.json_response(data)


async def init_app() -> web.Application:
    app = web.Application()
    app.router.add_post("/ingest", handle_post)
    app.router.add_get("/health", handle_health)
    return app


async def start_workers(n: int):
    global worker_tasks
    for i in range(n):
        t = asyncio.create_task(worker(i + 1))
        worker_tasks.append(t)


async def stop_workers():
    for t in worker_tasks:
        if not t.done():
            t.cancel()
    await asyncio.gather(*worker_tasks, return_exceptions=True)


async def _shutdown_signal_handler(app_runner: web.AppRunner):
    logging.info("Shutdown signal received. Stopping intake and waiting for queue to drain...")
    shutdown_event.set()

    try:
        await log_queue.join()
        logging.info("Queue drained.")
    except Exception:
        logging.exception("Error waiting for queue join")

    await stop_workers()

    try:
        await app_runner.cleanup()
    except Exception:
        logging.exception("Error during runner.cleanup()")

    logging.info("Shutdown complete.")


async def run_server():
    app = await init_app()
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT, backlog=2048)
    await site.start()
    logging.info("Log forwarder running on port %d", PORT)

    await start_workers(NUM_WORKERS)

    loop = asyncio.get_running_loop()

    def _signal_handler(sig):
        logging.info("Received signal %s", sig.name)
        asyncio.create_task(_shutdown_signal_handler(runner))

    for s in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(s, lambda s=s: _signal_handler(s))
        except NotImplementedError:
            signal.signal(s, lambda *_: _signal_handler(s))

    await shutdown_event.wait()
    await asyncio.sleep(0.1)


def main():
    try:
        asyncio.run(run_server())
    except KeyboardInterrupt:
        logging.info("KeyboardInterrupt received, exiting.")


if __name__ == "__main__":
    main()
