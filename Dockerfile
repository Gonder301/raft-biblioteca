# Imagen única para los nodos del almacén y para el servicio de biblioteca.
FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
# Solo biblioteca estándar de Python: no hay requirements.txt que instalar.
COPY kvraft/ kvraft/
COPY biblioteca/ biblioteca/
COPY cliente/ cliente/
EXPOSE 8000
CMD ["python", "-m", "kvraft.server"]
