# CPU 密集型消费脚本
# 注意：函数签名必须接收 (body: bytes) 并返回 None（成功）或抛出异常（失败）
def process_image(body: bytes):
    """
    图片处理函数，会在自由线程池中并行执行（真正的多核计算）
    """
    import io
    from PIL import Image

    # 从 bytes 加载图片
    img = Image.open(io.BytesIO(body))
    # 执行 CPU 密集操作：缩略图
    img.thumbnail((128, 128))
    # 保存结果（示例：写入文件）
    img.save(f"/tmp/thumb_{hash(body)}.jpg")
    print(f"Image processed: {len(body)} bytes")
