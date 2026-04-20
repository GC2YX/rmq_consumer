# 混合型脚本内可以包含自己的异步代码
# 框架会将此函数提交到独立的子解释器中运行

async def run_inference(body: bytes):
    """
    在独立解释器中运行的异步函数，适合既有 I/O 又有计算的场景
    """
    import asyncio
    import json

    data = json.loads(body.decode())
    # 模拟异步 I/O
    await asyncio.sleep(0.1)
    # 模拟 CPU 计算
    result = sum(i * i for i in range(100000))
    # 可以将结果发送到其他地方
    print(f"Inference done for {data}, result snippet: {result}")