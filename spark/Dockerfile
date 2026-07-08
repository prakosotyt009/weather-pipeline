FROM apache/spark:3.5.1-python3

USER root

RUN apt-get update && \
    apt-get install -y python3-pip curl && \
    pip3 install pyspark==3.5.1 psycopg2-binary && \
    apt-get clean

# Taruh JAR langsung di folder jars bawaan Spark
RUN curl -o /opt/spark/jars/postgresql-42.7.3.jar \
    https://jdbc.postgresql.org/download/postgresql-42.7.3.jar && \
    curl -o /opt/spark/jars/hadoop-aws-3.3.4.jar \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

WORKDIR /app
COPY transform.py .

CMD ["python3", "transform.py"]