"""框架主入口：加载配置，启动所有队列消费者"""
import logging
import sys
import threading
from typing import List

from .config import load_config, Config
from .consumers import IOIntensiveConsumer, CPUIntensiveConsumer, HybridConsumer
from .consumers.base import BaseConsumer


def setup_logging(level: str, log_file: str):
    """配置日志"""
    logging.basicConfig(
        level=getattr(logging, level.upper()),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(log_file, encoding="utf-8")
        ]
    )


def create_consumer(queue_config, rabbitmq_config) -> BaseConsumer:
    """根据配置创建对应的消费者实例"""
    mode = queue_config.mode.lower()
    if mode == "io_intensive":
        return IOIntensiveConsumer(queue_config, rabbitmq_config)
    elif mode == "cpu_intensive":
        return CPUIntensiveConsumer(queue_config, rabbitmq_config)
    elif mode == "hybrid":
        return HybridConsumer(queue_config, rabbitmq_config)
    else:
        raise ValueError(f"未知的消费模式: {mode}")


def main():
    """启动框架"""
    # 加载配置
    config = load_config("config.toml")

    # 设置日志
    setup_logging(config.framework.log_level, config.framework.log_file)
    logger = logging.getLogger("framework")
    logger.info("RabbitMQ 消费者框架启动")

    # 检查自由线程状态（仅打印一次）
    if hasattr(sys, "_is_gil_enabled"):
        if sys._is_gil_enabled():
            logger.warning("⚠️ 当前 Python 构建仍启用 GIL，请使用 python3.14t 以获得最佳性能")
        else:
            logger.info("✅ 运行在 Python 自由线程模式")

    # 为每个队列创建消费者并启动线程
    consumers: List[BaseConsumer] = []
    threads: List[threading.Thread] = []

    for q_cfg in config.queues:
        try:
            consumer = create_consumer(q_cfg, config.rabbitmq)
            consumers.append(consumer)

            # 每个消费者在独立线程中运行（因为 start() 是阻塞的）
            t = threading.Thread(target=consumer.start, name=f"Consumer-{q_cfg.name}")
            t.daemon = False  # 非守护线程，确保优雅关闭
            threads.append(t)
            t.start()
            logger.info(f"消费者已启动: {q_cfg.name} (模式: {q_cfg.mode})")

        except Exception as e:
            logger.error(f"无法启动消费者 {q_cfg.name}: {e}", exc_info=True)

    # 等待所有消费者线程结束（通常由信号触发停止）
    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        logger.info("收到中断信号，正在停止所有消费者...")
        for consumer in consumers:
            consumer.stop()
        for t in threads:
            t.join(timeout=5)

    logger.info("框架已关闭")


if __name__ == "__main__":
    main()