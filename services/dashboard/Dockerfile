# SahlPay dashboard: Streamlit app reading Gold from MinIO
FROM python:3.11.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN python -m pip install --no-cache-dir --default-timeout=300 --retries 10 -r requirements.txt

COPY . .

# EPIC-06 Mermaid renderer, reused as is (build context "graph", docker-compose.yaml)
COPY --from=graph graphframes/us28_mermaid.py graph/graphframes/us28_mermaid.py
# mermaid.js served locally (/app/static/): no CDN needed at run time
ADD https://cdn.jsdelivr.net/npm/mermaid@11.4.1/dist/mermaid.min.js static/mermaid.min.js

RUN useradd --create-home dashboard && chown -R dashboard /app
USER dashboard

EXPOSE 8501

HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=5 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8501/_stcore/health', timeout=4)"

CMD ["streamlit", "run", "app.py", "--server.port", "8501", "--server.address", "0.0.0.0"]
