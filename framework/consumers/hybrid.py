"""混合型消费者：asyncio + 多解释器池（子解释器隔离）"""
import asyncio
import inspect
import logging
import sys
from concurrent.futures import Future

# 假设 Python 3.14 提供了 InterpreterPoolExecutor
try:
    from concurrent.futures import InterpreterPoolExecutor
except ImportError:
    # 降级处理：如果没有多解释器池，使用线程池代替（仅用于演示）
    from concurrent.futures import ThreadPoolExecutor as InterpreterPoolExecutor

    logging.warning("InterpreterPoolExecutor 不可用，降级使用 ThreadPoolExecutor")

import aio_pika

from .base import BaseConsumer
from ..config import QueueConfig, RabbitMQConfig


class HybridConsumer(BaseConsumer):
    """使用 asyncio + 子解释器池处理混合型任务，提供任务隔离"""

    def __init__(self, queue_config: QueueConfig, rabbitmq_config: RabbitMQConfig):
        super().__init__(queue_config, rabbitmq_config)

        # 检查用户函数是否为异步函数
        if not inspect.iscoroutinefunction(self.user_func):
            raise TypeError(
                f"混合模式要求消费者函数为 async def 形式，但 {queue_config.consumer_function} 不是异步函数"
            )

        # 创建解释器池
        pool_size = queue_config.thread_pool_size
        if pool_size <= 0:
            import os
            pool_size = os.cpu_count() or 4
        self.executor = InterpreterPoolExecutor(max_workers=pool_size)
        self.logger.info(f"HybridConsumer 解释器池大小: {pool_size}")

    def start(self):
        """启动异步事件循环"""
        self._running = True
        try:
            asyncio.run(self._run_async())
        except KeyboardInterrupt:
            self.logger.info("消费者被中断")
        finally:
            self.executor.shutdown(wait=True)

    async def _run_async(self):
        """主异步循环"""
        connection = await aio_pika.connect_robust(
            self.rabbitmq_config.url,
            heartbeat=self.rabbitmq_config.heartbeat,
        )

        async with connection:
            channel = await connection.channel()
            await channel.set_qos(prefetch_count=self.queue_config.prefetch_count)

            queue = await channel.declare_queue(self.queue_config.name, durable=True)

            self.logger.info(f"开始消费队列: {self.queue_config.name}（混合模式）")

            await queue.consume(self._on_message)

            while self._running:
                await asyncio.sleep(1)

    async def _on_message(self, message: aio_pika.IncomingMessage):
        """消息回调"""
        async with message.process():
            try:
                # 提交到子解释器池执行（需要包装用户异步函数）
                loop = asyncio.get_running_loop()

                # 注意：这里我们需要一个能在子解释器中运行异步函数的辅助函数
                # 由于 InterpreterPoolExecutor 执行的是同步函数，我们需要一个包装器
                def sync_wrapper(body):
                    """在子解释器中执行用户异步函数"""
                    import asyncio
                    # 用户函数是异步的，我们在子解释器里用 asyncio.run 执行
                    return asyncio.run(self.user_func(body))

                # 提交到解释器池
                future = self.executor.submit(sync_wrapper, message.body)
                # 异步等待结果
                await asyncio.wrap_future(future)

                if not self.queue_config.auto_ack:
                    await message.ack()
                self.logger.debug(f"消息处理成功: {message.delivery_tag}")

            except Exception as e:
                self.logger.error(f"消息处理失败: {e}", exc_info=True)
                if not self.queue_config.auto_ack:
                    requeue = self.queue_config.retry_on_error
                    await message.nack(requeue=requeue)

    def stop(self):
        self._running = False
        self._shutdown_event.set()