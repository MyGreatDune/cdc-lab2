FROM python:3.13-slim
WORKDIR /app
COPY node.py .
CMD ["python3", "-u", "node.py"]
