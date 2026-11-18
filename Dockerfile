# Start with Python 3.12
FROM python:3.12

# Copy the dependency list first
COPY backend/requirements.txt .

# Install Python dependencies
RUN pip install -r requirements.txt

# Copy all other files
COPY . .

# Run the uvicorn app
CMD ["uvicorn", "main:app", "--reload", "--host", "0.0.0.0", "--app-dir", "backend"]