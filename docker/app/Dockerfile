FROM python:3.12-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends libx11-6 libxext6 libxrender1 libgl1 libexpat1 libatomic1 \
 && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir eclipse-sumo traci sumolib "kafka-python>=2.1" matplotlib
ENV SUMO_HOME=/usr/local/lib/python3.12/site-packages/sumo \
    PYTHONUNBUFFERED=1 \
    HOME=/tmp \
    MPLCONFIGDIR=/tmp
WORKDIR /app
