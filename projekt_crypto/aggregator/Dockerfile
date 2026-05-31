FROM python:3.9-slim

# Install the kafka library
RUN pip install kafka-python-ng requests

# Set working directory
WORKDIR /app

# Copy the aggregator script
COPY main.py .

# Run the script with unbuffered output so logs show up immediately
CMD ["python", "-u", "main.py"]