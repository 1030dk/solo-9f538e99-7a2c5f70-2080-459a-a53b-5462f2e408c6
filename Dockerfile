FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /srv

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

EXPOSE 8000

# Real UDP sockets are created on the loopback interface inside the
# container itself; only the HTTP port needs publishing.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
