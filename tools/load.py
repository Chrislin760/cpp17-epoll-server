"""Exercise a local instance with one logical sensor per connection."""
import argparse
import asyncio
from time import perf_counter


async def sensor(port, channel, rounds):
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        for value in range(rounds):
            writer.write(f"PUT {channel} {value}\nGET {channel}\n".encode())
            await writer.drain()
            if (await reader.readline() != b"OK\n" or
                    await reader.readline() != f"VALUE {value}\n".encode()):
                raise RuntimeError(f"unexpected reply on channel {channel}")
    finally:
        writer.close()
        await writer.wait_closed()


async def run(args):
    jobs = [sensor(args.port, i, args.rounds) for i in range(args.clients)]
    await asyncio.wait_for(asyncio.gather(*jobs), timeout=60)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=9000)
    p.add_argument("--clients", type=int, default=32)
    p.add_argument("--rounds", type=int, default=100)
    args = p.parse_args()
    if not 1 <= args.clients <= 256 or not 1 <= args.rounds <= 10000:
        p.error("expected 1..256 clients and 1..10000 rounds")
    start = perf_counter()
    asyncio.run(run(args))
    total = args.clients * args.rounds * 2
    print(f"{total} replies verified, {total/(perf_counter()-start):.0f} replies/s")
