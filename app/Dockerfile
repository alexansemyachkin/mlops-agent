FROM python:3.12.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 HF_HOME=/models
WORKDIR /code
COPY app/requirements.txt app/requirements.lock* ./
# torch CPU-сборка (эмбеддинги считаем на CPU), затем зафиксированные зависимости
RUN pip install --index-url https://download.pytorch.org/whl/cpu torch==2.12.0 \
    && if [ -f requirements.lock ]; then pip install -r requirements.lock; else pip install -r requirements.txt; fi
COPY app ./app
COPY configs ./configs
COPY prompts ./prompts
COPY data ./data
COPY scripts ./scripts
COPY tests ./tests
EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
