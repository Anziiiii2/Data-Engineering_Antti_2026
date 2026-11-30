# app/Dockerfile

FROM python:3.13-slim

COPY . .

RUN apt-get update && apt-get install -y \
    build-essential \
    curl \
    git \
    && rm -rf /var/lib/apt/lists/*

RUN pip3 install -r requirements.txt

EXPOSE 8501

ENTRYPOINT ["streamlit", "run", "/src/streamlit_app.py", "--server.port=8501", "--server.address=0.0.0.0"]