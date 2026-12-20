# Polymarket

Example connector that streams Polymarket Yes trade prices in dollars to Temporis.

## Setup

Create `.env` with your Temporis token.

```
TS_TOKEN=...
```

In `config.json`, `polymarket.markets` maps each name shown in Temporis to a Polymarket market slug. The connector looks up the Yes outcome ID automatically.

## Run

```
python3 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
python polymarket.py
```
