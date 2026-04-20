"""动态加载用户脚本模块和函数"""
import importlib
import sys
from typing import Callable, Any


def load_consumer_function(script_path: str, function_name: str) -> Callable:
    """
    根据模块路径和函数名加载可调用对象

    Args:
        script_path: 模块路径，如 "user_scripts.image_processor"
        function_name: 函数名，如 "process_image"

    Returns:
        可调用函数对象
    """
    try:
        module = importlib.import_module(script_path)
        func = getattr(module, function_name)
        if not callable(func):
            raise TypeError(f"{script_path}.{function_name} 不是可调用对象")
        return func
    except (ImportError, AttributeError) as e:
        print(f"加载消费者脚本失败: {script_path}.{function_name} - {e}", file=sys.stderr)
        raise