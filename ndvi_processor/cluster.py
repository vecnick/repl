from dask.distributed import Scheduler, Worker
import argparse


def start_scheduler():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", type=str, default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8786)
    args = parser.parse_args()

    scheduler = Scheduler(host=args.host, port=args.port)
    scheduler.start()
    print(f"Scheduler started at {scheduler.address}")
    scheduler.get_events()


def start_worker():
    parser = argparse.ArgumentParser()
    parser.add_argument("scheduler_address", type=str)
    args = parser.parse_args()

    worker = Worker(args.scheduler_address)
    worker.start()
    print(f"Worker connected to {args.scheduler_address}")
    worker.get_events()