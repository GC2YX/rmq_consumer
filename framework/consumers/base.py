"""消费者抽象基类"""
import logging
import signal
import sys
import threading
from abc import ABC, abstractmethod
from typing import Optional

from ..config import QueueConfig, RabbitMQConfig


class BaseConsumer(ABC):
    """所有消费者模式的基类"""

    def __init__(self, queue_config: QueueConfig, rabbitmq_config: RabbitMQConfig):
        self.queue_config = queue_config
        self.rabbitmq_config = rabbitmq_config
        self.logger = logging.getLogger(f"consumer.{queue_config.name}")
        self._running = False
        self._shutdown_event = threading.Event()

        # 加载用户函数
        from ..loader import load_consumer_function
        self.user_func = load_consumer_function(
            queue_config.consumer_script,
            queue_config.consumer_function
        )

        # 注册信号处理
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _signal_handler(self, signum, frame):
        """处理 SIGINT/SIGTERM 信号"""
        self.logger.info(f"收到信号 {signum}，准备优雅关闭...")
        self._running = False
        self._shutdown_event.set()

    @abstractmethod
    def start(self):
        """启动消费者（阻塞）"""
        pass

    @abstractmethod
    def stop(self):
        """停止消费者"""
        pass

    def is_running(self) -> bool:
        return self._running

    def wait_for_shutdown(self, timeout: Optional[float] = None):
        """等待关闭信号"""
        self._shutdown_event.wait(timeout)