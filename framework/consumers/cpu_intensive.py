"""CPU 密集型消费者：同步 + 自由线程池"""
import logging
import sys
from concurrent.futures import ThreadPoolExecutor, Future
from threading import Lock

import pika
from pika.exceptions import AMQPConnectionError

from .base import BaseConsumer
from ..config import QueueConfig, RabbitMQConfig


class CPUIntensiveConsumer(BaseConsumer):
    """使用同步消费者 + 自由线程池处理 CPU 密集型任务"""

    def __init__(self, queue_config: QueueConfig, rabbitmq_config: RabbitMQConfig):
        super().__init__(queue_config, rabbitmq_config)

        # 检查自由线程模式
        self._check_free_threading()

        # 创建线程池（默认 CPU 核心数）
        pool_size = queue_config.thread_pool_size
        if pool_size <= 0:
            import os
            pool_size = os.cpu_count() or 4
        self.executor = ThreadPoolExecutor(max_workers=pool_size)
        self.logger.info(f"CPUIntensiveConsumer 线程池大小: {pool_size}")

        # 用于保护共享资源的锁
        self._connection_lock = Lock()
        self._channel = None
        self._connection = None

    def _check_free_threading(self):
        if not hasattr(sys, "_is_gil_enabled"):
            self.logger.warning("无法检测 GIL 状态")
        elif sys._is_gil_enabled():
            self.logger.warning("当前 Python 构建仍启用 GIL，CPU 密集型任务无法利用多核。请使用 python3.14t 启动。")
        else:
            self.logger.info("✅ 运行在 Python 自由线程模式，CPU 任务将真正并行")

    def start(self):
        """启动同步消费者"""
        self._running = True

        # 建立连接
        self._connect()

        try:
            self._channel.start_consuming()
        except KeyboardInterrupt:
            self.logger.info("消费者被中断")
        finally:
            self.stop()

    def _connect(self):
        """建立 RabbitMQ 连接"""
        params = pika.URLParameters(self.rabbitmq_config.url)
        params.heartbeat = self.rabbitmq_config.heartbeat

        self._connection = pika.BlockingConnection(params)
        self._channel = self._connection.channel()
        self._channel.basic_qos(prefetch_count=self.queue_config.prefetch_count)
        self._channel.basic_consume(
            queue=self.queue_config.name,
            on_message_callback=self._on_message,
            auto_ack=self.queue_config.auto_ack
        )
        self.logger.info(f"开始消费队列: {self.queue_config.name}")

    def _on_message(self, ch, method, properties, body):
        """同步回调，提交任务到线程池"""
        # 提交任务
        future = self.executor.submit(self._process_message, body)
        # 添加完成回调，用于确认消息
        future.add_done_callback(lambda f: self._on_task_done(f, ch, method.delivery_tag))

    def _process_message(self, body):
        """在线程池中执行用户函数"""
        try:
            self.user_func(body)
            return True
        except Exception as e:
            self.logger.error(f"消息处理异常: {e}", exc_info=True)
            raise

    def _on_task_done(self, future: Future, channel, delivery_tag):
        """任务完成后的回调（在某个线程中执行）"""
        try:
            success = future.result()  # 如果异常会重新抛出
            if success and not self.queue_config.auto_ack:
                # 确认消息
                with self._connection_lock:
                    channel.basic_ack(delivery_tag=delivery_tag)
            elif not self.queue_config.auto_ack:
                # 失败且不自动确认
                requeue = self.queue_config.retry_on_error
                with self._connection_lock:
                    channel.basic_nack(delivery_tag=delivery_tag, requeue=requeue)
        except Exception:
            # 任务执行失败
            if not self.queue_config.auto_ack:
                requeue = self.queue_config.retry_on_error
                with self._connection_lock:
                    channel.basic_nack(delivery_tag=delivery_tag, requeue=requeue)

    def stop(self):
        """停止消费者并清理资源"""
        self._running = False
        if self._channel and self._channel.is_open:
            self._channel.stop_consuming()
        if self._connection and self._connection.is_open:
            self._connection.close()
        self.executor.shutdown(wait=True)
        self.logger.info("CPU 密集型消费者已停止")