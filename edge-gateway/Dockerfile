FROM python:3.12-slim

WORKDIR /app
COPY pyproject.toml ./
COPY src/ src/
RUN pip install --no-cache-dir ".[modbus,opcua,mqtt]"

EXPOSE 9100
CMD ["python", "-m", "edge_gateway"]
