"""A crash inside the native Kafka client must not take the runner with it."""

import asyncio
import os
import signal

from brokerbench.core.models import Broker, RunConfig
from brokerbench.core.trial import Trial
from brokerbench.runner.kafka_calls import KafkaProcess, _call


def test_a_dead_kafka_client_process_is_replaced():
    async def scenario() -> None:
        process = KafkaProcess(Trial("t1", Broker.KAFKA, RunConfig()))
        loop = asyncio.get_running_loop()
        victim = await loop.run_in_executor(process._pool, os.getpid)
        os.kill(victim, signal.SIGSEGV)
        # No broker is running here, so the replacement answers "not ready" instead of failing.
        assert await process.run("responds") is False
        assert await loop.run_in_executor(process._pool, os.getpid) != victim
        assert await loop.run_in_executor(process._pool, _call, "responds") is False
        process.close()

    asyncio.run(scenario())
