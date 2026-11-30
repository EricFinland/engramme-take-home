"""Event loop setup shared by both processes."""

import asyncio


def install_fast_loop() -> None:
    """uvloop where available (the Linux containers); the standard loop elsewhere."""
    try:
        import uvloop
    except ImportError:
        return
    asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
