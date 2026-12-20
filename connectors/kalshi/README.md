# Kalshi

Example connector that polls Kalshi's public trades every 10 seconds and sends each trade's Yes price in dollars to Temporis under its market ticker.

## Setup

Create `.env` with your Temporis token.

```
TS_TOKEN=...
```

Set `kalshi.tickers` in `config.json` to the markets you want to follow.

## Run

```
python3 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
python kalshi.py
```
