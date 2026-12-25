FROM python:3.13-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PORT=8000 \
    GATEWAY_MODE=unified \
    ENABLE_EVAL_SETUP=true \
    PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
RUN mkdir -p /app/data

EXPOSE 8000
CMD ["sh", "-c", "python run_all.py --mode ${RUN_MODE:-unified} --port ${PORT:-8000}"]
