import os

# Tests exercise simulated events on purpose; production never sets MOCK_EVENTS.
os.environ.setdefault("MOCK_EVENTS", "1")
