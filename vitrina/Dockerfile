FROM python:3.12-alpine

RUN pip install --no-cache-dir smbprotocol==1.17.0

COPY app.py /app.py

CMD ["python3", "-u", "/app.py"]
