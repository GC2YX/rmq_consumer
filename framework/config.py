"""配置解析模块（支持 TOML 格式）"""
import sys
from dataclasses import dataclass, field
from typing import List

# 优先使用 Python 3.11+ 内置的 tomllib，否则降级到 tomli
try:
    import tomllib
except ImportError:
    import tomli as tomllib

@dataclass
class RabbitMQConfig:
    url: str = "amqp://guest:guest@localhost/"
    heartbeat: int = 60
    connection_attempts: int = 3
    retry_delay: int = 5

@dataclass
class FrameworkConfig:
    log_level: str = "INFO"
    log_file: str = "consumer.log"

@dataclass
class QueueConfig:
    name: str
    mode: str  # "io_intensive", "cpu_intensive", "hybrid"
    consumer_script: str
    consumer_function: str
    prefetch_count: int = 10
    thread_pool_size: int = 0  # 0 表示自动
    auto_ack: bool = False
    retry_on_error: bool = True
    max_retries: int = 3

@dataclass
class Config:
    rabbitmq: RabbitMQConfig = field(default_factory=RabbitMQConfig)
    framework: FrameworkConfig = field(default_factory=FrameworkConfig)
    queues: List[QueueConfig] = field(default_factory=list)

def load_config(path: str = "config.toml") -> Config:
    """从 TOML 文件加载配置"""
    with open(path, "rb") as f:  # TOML 要求以二进制模式读取
        data = tomllib.load(f)

    rabbitmq_data = data.get("rabbitmq", {})
    framework_data = data.get("framework", {})
    queues_data = data.get("queues", [])

    rabbitmq = RabbitMQConfig(
        url=rabbitmq_data.get("url", "amqp://guest:guest@localhost/"),
        heartbeat=rabbitmq_data.get("heartbeat", 60),
        connection_attempts=rabbitmq_data.get("connection_attempts", 3),
        retry_delay=rabbitmq_data.get("retry_delay", 5),
    )

    framework = FrameworkConfig(
        log_level=framework_data.get("log_level", "INFO"),
        log_file=framework_data.get("log_file", "consumer.log"),
    )

    queues = []
    for q in queues_data:
        queues.append(QueueConfig(
            name=q["name"],
            mode=q["mode"],
            consumer_script=q["consumer_script"],
            consumer_function=q["consumer_function"],
            prefetch_count=q.get("prefetch_count", 10),
            thread_pool_size=q.get("thread_pool_size", 0),
            auto_ack=q.get("auto_ack", False),
            retry_on_error=q.get("retry_on_error", True),
            max_retries=q.get("max_retries", 3),
        ))

    return Config(rabbitmq=rabbitmq, framework=framework, queues=queues)