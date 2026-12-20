FROM python:3.11-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends libx11-6 libxext6 libxrender1 libgl1 libexpat1 libatomic1 \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir eclipse-sumo==1.29.0 sumo-data==1.29.0 traci==1.29.0 sumolib==1.29.0 kafka-python==3.0.13
ENV SUMO_HOME=/usr/local/lib/python3.11/site-packages/sumo
WORKDIR /app
COPY *.py /app/producer/
ENTRYPOINT ["python", "-W", "ignore", "producer/producer.py"]