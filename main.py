"""
main.py — Entry point for the Autonomous Venture Analyst API.

Run locally:
    uvicorn main:app --reload --port 8000

Production (gunicorn + uvicorn workers):
    gunicorn main:app \
        -k uvicorn.workers.UvicornWorker \
        -w 4 \
        --bind 0.0.0.0:8000
"""
import warnings
import os

# Suppress the NumPy and Deprecation warnings
warnings.filterwarnings("ignore", category=RuntimeWarning, module="numpy")
warnings.filterwarnings("ignore", message=".*allowed_objects.*")
# This helps with some Windows-specific experimental warnings
os.environ["PYTHONWARNINGS"] = "ignore"

# Import the FastAPI app
from api.app import app

if __name__ == "__main__":
    import uvicorn
    # Note: For development with auto-reload, it is recommended to run 
    # `uvicorn main:app --reload --port 8000` directly from your terminal.
    uvicorn.run("main:app", host="0.0.0.0", port=8000)