# jenkins/Dockerfile
FROM jenkins/jenkins:lts-jdk17
USER root
RUN apt-get update && apt-get install -y python3 python3-venv python3-pip curl git libgomp1 && rm -rf /var/lib/apt/lists/*
# client docker (le démon est celui de l'hôte) et kubectl, adaptés à l'architecture
RUN curl -fsSL https://download.docker.com/linux/static/stable/$(uname -m)/docker-27.3.1.tgz | tar xz -C /tmp \
    && mv /tmp/docker/docker /usr/local/bin/docker && rm -rf /tmp/docker
RUN curl -fsSLo /usr/local/bin/kubectl "https://dl.k8s.io/release/$(curl -Ls https://dl.k8s.io/release/stable.txt)/bin/linux/$(dpkg --print-architecture)/kubectl" \
    && chmod +x /usr/local/bin/kubectl
RUN python3 -m venv /opt/venv-ids && /opt/venv-ids/bin/pip install --no-cache-dir \
    pandas pyarrow scikit-learn lightgbm xgboost mlflow dvc scipy requests joblib pytest "evidently>=0.7,<0.8" \
    fastapi httpx prometheus-client
USER jenkins
