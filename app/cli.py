from __future__ import annotations

import argparse
import asyncio
import logging
import signal

import uvicorn

from app.config import Settings
from app.executor.worker import AsyncAgentWorker
from app.gateway.app import build_container, create_app


async def _run_worker(settings: Settings) -> None:
    container = build_container(settings)
    await container.start()
    worker = AsyncAgentWorker(
        worker_id=settings.worker_id,
        repo=container.repo,
        broker=container.broker,
        bus=container.bus,
        executor=container.executor,
        concurrency=settings.worker_concurrency,
        lease_ttl_seconds=settings.lease_ttl_seconds,
        heartbeat_interval_seconds=settings.heartbeat_interval_seconds,
        reaper_interval_seconds=settings.reaper_interval_seconds,
    )

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, worker.stop)
        except NotImplementedError:
            # Windows event loop fallback
            pass

    logging.info("Starting Tree-Engine worker=%s mode=%s", settings.worker_id, settings.tree_engine_mode)
    try:
        await worker.run_forever()
    finally:
        await container.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    parser = argparse.ArgumentParser(description="Tree-Engine CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    gw = sub.add_parser("gateway", help="Run stateless FastAPI Gateway")
    gw.add_argument("--host", default="127.0.0.1")
    gw.add_argument("--port", type=int, default=8000)

    wk = sub.add_parser("worker", help="Run standalone async Agent Worker")
    wk.add_argument("--worker-id", default=None)

    aio = sub.add_parser("all-in-one", help="Run local Gateway + embedded Worker (zero Docker)")
    aio.add_argument("--host", default="127.0.0.1")
    aio.add_argument("--port", type=int, default=8000)

    args = parser.parse_args()
    settings = Settings()

    if args.command == "gateway":
        app = create_app(settings, embed_worker=False)
        uvicorn.run(app, host=args.host, port=args.port)
    elif args.command == "all-in-one":
        app = create_app(settings, embed_worker=True)
        uvicorn.run(app, host=args.host, port=args.port)
    elif args.command == "worker":
        if args.worker_id:
            settings.worker_id = args.worker_id
        asyncio.run(_run_worker(settings))


if __name__ == "__main__":
    main()
