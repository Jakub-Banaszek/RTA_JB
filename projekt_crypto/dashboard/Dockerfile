FROM python:3.9-slim

WORKDIR /app

# Instalacja wymaganych bibliotek
RUN pip install kafka-python-ng streamlit pandas

COPY app.py .

# Streamlit domyślnie działa na porcie 8501
EXPOSE 8501

CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]