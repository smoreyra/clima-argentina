FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

# Código Python del pipeline
COPY src/ ./src/

# Catálogo compartido de ciudades
COPY dbt/clima_dbt/seeds/ciudades.csv ./dbt/clima_dbt/seeds/ciudades.csv

ENTRYPOINT ["python", "-m", "src.extract"]