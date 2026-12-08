FROM python:3.12-slim

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY seed ./seed

ENV DATA_DIR=/data \
    PRESET=/srv/seed/preset.json

EXPOSE 8000
# 单进程单实例：双工位共用一个后端，靠进程内锁串行化临界区
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
