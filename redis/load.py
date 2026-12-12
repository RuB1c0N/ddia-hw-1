import argparse
from concurrent.futures import ThreadPoolExecutor
from math import ceil
from time import perf_counter
from uuid import uuid4

from redis import Redis


LIMIT = 100
WINDOW = 30
WORKERS = 8
REQUESTS = 10000

client = Redis(host="redis", socket_timeout=5)
increment = client.register_script("""
    local count = redis.call('INCR', KEYS[1])
    if count == 1 then
        redis.call('EXPIRE', KEYS[1], ARGV[1])
    end
    return count
""")


def run_worker(prefix: str, users: int, worker: int) -> tuple[int, list[float]]:
    allowed = 0
    times = []
    for index in range(worker, REQUESTS, WORKERS):
        key = f"{prefix}:{index % users}"
        start = perf_counter()
        count = increment(keys=[key], args=[WINDOW])
        times.append((perf_counter() - start) * 1000)
        if count <= LIMIT:
            allowed += 1
    return allowed, times


def load(users: int) -> None:
    prefix = f"rate:{uuid4().hex}"
    print(f"users={users}  workers={WORKERS}  limit={LIMIT} per {WINDOW}s")
    start = perf_counter()
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        tasks = [pool.submit(run_worker, prefix, users, worker) for worker in range(WORKERS)]
        results = [task.result() for task in tasks]
    elapsed = perf_counter() - start
    allowed = sum(count for count, _ in results)
    times = sorted(ms for _, samples in results for ms in samples)
    print(f"requests={len(times)}  allowed={allowed}  rejected={len(times) - allowed}")
    print(f"elapsed={elapsed:.3f}s  requests/sec={len(times) / elapsed:.0f}")
    for percentile in (50, 95, 99):
        index = ceil(len(times) * percentile / 100) - 1
        print(f"p{percentile} = {times[index]:.3f} ms")

    with client.pipeline() as pipe:
        for user in range(users):
            pipe.ttl(f"{prefix}:{user}")
        ttl = pipe.execute()
    print(f"keys={len(ttl)}  min TTL={min(ttl)}s  max TTL={max(ttl)}s")
    if elapsed >= WINDOW or min(ttl) < 0 or allowed != min(REQUESTS, users * LIMIT):
        raise RuntimeError("Check the request counts and the window duration")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("users", type=int, choices=[100, 50, 1])
    load(parser.parse_args().users)
