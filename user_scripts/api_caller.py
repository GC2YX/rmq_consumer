# I/O 密集型消费脚本

def call_external_api(body: bytes):
    """
    HTTP 请求函数，会在自由线程池中并行执行 I/O 操作
    """
    import requests
    import json

    data = json.loads(body.decode())
    response = requests.post("https://httpbin.org/post", json=data, timeout=5)
    response.raise_for_status()
    print(f"API called with {data}, status: {response.status_code}")