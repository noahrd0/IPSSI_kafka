FROM python:3.11-slim

# Installer Java (requis pour Spark)
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    default-jdk \
    curl \
    netcat-openbsd \
    && rm -rf /var/lib/apt/lists/*

# Définir JAVA_HOME (Java 21 installé via default-jdk)
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
ENV PATH=$PATH:$JAVA_HOME/bin

# Définir le répertoire de travail
WORKDIR /app

# Copier requirements.txt et installer les dépendances Python
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copier les scripts Python
COPY kafka-project /app/kafka-project

# Exposer les ports si nécessaire (optionnel)
# EXPOSE 8080

# Commande par défaut (sera surchargée par docker-compose)
CMD ["python", "--version"]

