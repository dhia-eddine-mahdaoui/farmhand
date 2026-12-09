FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY farmhand ./farmhand
ENV FARMHAND_DB=/data/farmhand.db
EXPOSE 8000
CMD ["uvicorn", "farmhand.api:get_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
