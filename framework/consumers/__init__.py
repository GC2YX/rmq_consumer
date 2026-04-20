"""消费者实现模块"""
from .base import BaseConsumer
from .io_intensive import IOIntensiveConsumer
from .cpu_intensive import CPUIntensiveConsumer
from .hybrid import HybridConsumer

__all__ = ["BaseConsumer", "IOIntensiveConsumer", "CPUIntensiveConsumer", "HybridConsumer"]