FROM python:3.11-slim
WORKDIR /app
COPY mv2.py ./
RUN pip install --no-cache-dir requests
CMD ["python","-u","mv2.py"]
