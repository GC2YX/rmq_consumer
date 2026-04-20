"""I/O 密集型消费者：asyncio + 自由线程池"""
import asyncio
import logging
import sys
from concurrent.futures import ThreadPoolExecutor

import aio_pika

from .base import BaseConsumer
from ..config import QueueConfig, RabbitMQConfig


class IOIntensiveConsumer(BaseConsumer):
    """使用 asyncio + 自由线程池处理 I/O 密集型任务"""

    def __init__(self, queue_config: QueueConfig, rabbitmq_config: RabbitMQConfig):
        super().__init__(queue_config, rabbitmq_config)

        # 检查自由线程模式
        self._check_free_threading()

        # 创建线程池
        pool_size = queue_config.thread_pool_size
        if pool_size <= 0:
            import os
            pool_size = os.cpu_count() or 4
            pool_size = max(4, pool_size * 2)  # I/O 密集可多开一些
        self.executor = ThreadPoolExecutor(max_workers=pool_size)
        self.logger.info(f"IOIntensiveConsumer 线程池大小: {pool_size}")

    def _check_free_threading(self):
        """检查是否运行在自由线程构建下"""
        if not hasattr(sys, "_is_gil_enabled"):
            self.logger.warning("无法检测 GIL 状态（Python 版本 < 3.13？）")
        elif sys._is_gil_enabled():
            self.logger.warning("当前 Python 构建仍启用 GIL，自由线程性能优势无法体现。请使用 python3.14t 启动。")
        else:
            self.logger.info("✅ 运行在 Python 自由线程模式")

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

            self.logger.info(f"开始消费队列: {self.queue_config.name}")

            await queue.consume(self._on_message)

            # 等待关闭信号
            while self._running:
                await asyncio.sleep(1)

    async def _on_message(self, message: aio_pika.IncomingMessage):
        """消息回调（异步）"""
        async with message.process():
            try:
                # 将用户函数提交到线程池执行（自由线程并行）
                loop = asyncio.get_running_loop()
                await loop.run_in_executor(self.executor, self.user_func, message.body)

                if not self.queue_config.auto_ack:
                    await message.ack()
                self.logger.debug(f"消息处理成功: {message.delivery_tag}")

            except Exception as e:
                self.logger.error(f"消息处理失败: {e}", exc_info=True)
                if not self.queue_config.auto_ack:
                    requeue = self.queue_config.retry_on_error
                    await message.nack(requeue=requeue)

    def stop(self):
        """停止消费者"""
        self._running = False
        self._shutdown_event.set()