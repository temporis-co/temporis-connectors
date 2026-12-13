# Polymarket

Example connector that streams Polymarket trade prices into Temporis via the data stream ingest API.

## Setup

Create `.env` with your Temporis token.

```
TS_TOKEN=...
```

## Run

```
python3 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
python polymarket.py
```
