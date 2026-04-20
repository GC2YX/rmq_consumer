import sys
print('自由线程' if not sys._is_gil_enabled() else 'GIL启用')