# Testing

Install the Python dependencies from the project directory:

```powershell
pip install -r requirements.txt
```

Run the fraud-rule test suite:

```powershell
pytest -q
```

The tests exercise the dependency-free `FraudDetector` directly. Kafka,
PostgreSQL, and Docker do not need to be running.
