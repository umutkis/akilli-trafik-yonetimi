FROM python:3.11-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN apt-get update && apt-get install -y --no-install-recommends libgl1 libglu1-mesa libxrender1 libxft2 libgomp1 && rm -rf /var/lib/apt/lists/*
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt eclipse-sumo==1.29.0 sumo-data==1.29.0
COPY producer/ producer/
COPY scripts/generate_routes.py scripts/run_experiments.py scripts/verify_live.py scripts/
ENTRYPOINT ["python","producer/producer.py"]
RUN find /usr/local/lib/python3.11/site-packages -type d -name '*.libs' > /etc/ld.so.conf.d/sumo.conf && ldconfig
RUN apt-get update && apt-get install -y --no-install-recommends libatomic1 && rm -rf /var/lib/apt/lists/*
# ARM paketlerinde ayni FOX surumu farkli dosya adiyla geliyor
RUN set -eu; libs=/usr/local/lib/python3.11/site-packages/sumo_data/.libs; \
    if [ -f "$libs/libFOX-1-dd5044b2.6.so.0.0.59" ] && [ ! -e "$libs/libFOX-1-ca357743.6.so.0.0.59" ]; then \
    ln -s libFOX-1-dd5044b2.6.so.0.0.59 "$libs/libFOX-1-ca357743.6.so.0.0.59"; fi
ENV LD_LIBRARY_PATH=/usr/local/lib/python3.11/site-packages/sumo_data/.libs
RUN sumo --version && duarouter --version
