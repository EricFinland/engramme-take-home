FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# The kit's Python package: the extract/consolidate types and the local embed() function.
COPY starter-kit/memkit ./memkit
COPY service ./service
COPY takehome.json .
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "service.api"]
