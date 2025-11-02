FROM python:3.11-slim

WORKDIR /app

# Copy main requirements file from the project root
COPY requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Copy only the rag module
COPY rag/ ./rag/

# Ensure Python can import it
ENV PYTHONPATH=/app

# Run the module
CMD ["python", "rag/rag_module.py"]
