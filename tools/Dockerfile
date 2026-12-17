FROM python:3.13-slim
RUN pip install --no-cache-dir "psycopg[binary]==3.2.13" "PyMySQL==1.1.2" "confluent-kafka==2.12.2"
WORKDIR /demo
ENTRYPOINT ["python3"]
