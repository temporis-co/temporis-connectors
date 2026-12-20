# Kalshi

Example connector that polls Kalshi every 10 seconds and sends each trade's Yes price in dollars to Temporis.

## Setup

Create `.env` with your Temporis token.

```
TS_TOKEN=...
```

In `config.json`, `kalshi.markets` maps each name shown in Temporis to a Kalshi market ticker.

## Run

```
python3 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
python kalshi.py
```
