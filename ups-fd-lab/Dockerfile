# 两个服务共用同一镜像（仅 Python 标准库 + Flask），按 command 区分角色
FROM python:3.11-slim

WORKDIR /app

# 接收进程只用标准库；Flask 依赖装在镜像里，web 服务才真正 import
COPY web/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY receiver /app/receiver
COPY web /app/web

# 接收进程会在进程内部再次 setrlimit 收紧；这里同时给容器层面的硬上限
CMD ["python", "-m", "receiver.receiver"]
