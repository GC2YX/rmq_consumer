#!/usr/bin/env python3.14t
"""
简易启动脚本
使用方法: python3.14t run.py
"""
import sys
import os

# 将项目根目录加入 sys.path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from framework.main import main

if __name__ == "__main__":
    main()