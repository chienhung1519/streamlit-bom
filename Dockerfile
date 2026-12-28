FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py cost_query.py api.py ./

# app.py 用相對路徑讀寫 database.db / metadata.json，
# 工作目錄設在 /data 讓資料存在掛載的 volume 裡
WORKDIR /data
EXPOSE 8501
CMD ["streamlit", "run", "/app/app.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true", "--server.maxUploadSize=1024"]
