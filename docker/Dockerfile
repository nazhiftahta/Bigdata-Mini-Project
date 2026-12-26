FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive

# 1. Paket sistem: Java 8 (sesuai modul), Python 3, dan alat bantu
RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-8-jdk-headless \
        python3 python3-pip \
        curl ca-certificates procps net-tools iputils-ping nano sudo \
    && rm -rf /var/lib/apt/lists/*

# 2. User praktikan (sesuai Modul 1 subbab 1.4.4)
RUN useradd -m -s /bin/bash praktikan \
    && echo "praktikan ALL=(ALL) NOPASSWD:ALL" > /etc/sudoers.d/praktikan

# 3. Pasang Hadoop dan Spark dari file yang sudah diunduh
RUN --mount=type=bind,source=downloads,target=/downloads \
    tar -xzf /downloads/hadoop-3.2.1.tar.gz -C /usr/local \
 && mv /usr/local/hadoop-3.2.1 /usr/local/Hadoop \
 && tar -xzf /downloads/spark-3.5.1-bin-hadoop3.tgz -C /usr/local \
 && mv /usr/local/spark-3.5.1-bin-hadoop3 /usr/local/spark \
 && echo "export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64" >> /usr/local/Hadoop/etc/hadoop/hadoop-env.sh \
 && chown -R praktikan:praktikan /usr/local/Hadoop /usr/local/spark

# 4. Environment variable (padanan isi .bashrc di modul)
ENV JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
ENV HADOOP_INSTALL=/usr/local/Hadoop
ENV HADOOP_HOME=/usr/local/Hadoop
ENV HADOOP_MAPRED_HOME=/usr/local/Hadoop
ENV HADOOP_COMMON_HOME=/usr/local/Hadoop
ENV HADOOP_HDFS_HOME=/usr/local/Hadoop
ENV YARN_HOME=/usr/local/Hadoop
ENV HADOOP_CONF_DIR=/usr/local/Hadoop/etc/hadoop
ENV YARN_CONF_DIR=/usr/local/Hadoop/etc/hadoop
ENV SPARK_HOME=/usr/local/spark
ENV PYSPARK_PYTHON=python3
ENV PATH=/usr/local/spark/bin:/usr/local/Hadoop/bin:/usr/local/Hadoop/sbin:$PATH

# 5. Direktori HDFS di home praktikan (sesuai Subbab 2.10)
RUN mkdir -p /home/praktikan/hdfstmp /home/praktikan/hdfs/namenode /home/praktikan/hdfs/datanode \
 && chmod 755 /home/praktikan/hdfstmp /home/praktikan/hdfs/namenode /home/praktikan/hdfs/datanode \
 && chown -R praktikan:praktikan /home/praktikan

# 6. Alat dashboard (Fase 4): Jupyter + pandas + matplotlib + seaborn (versi dikunci agar saling cocok)
RUN pip3 install --no-cache-dir --upgrade pip \
 && pip3 install --no-cache-dir \
      "numpy==1.26.4" "pandas==2.2.2" "matplotlib==3.8.4" "seaborn==0.13.2" \
      "ipython==8.30.0" "ipykernel==6.29.5" "notebook==7.2.2"

USER praktikan
WORKDIR /home/praktikan
CMD ["bash"]