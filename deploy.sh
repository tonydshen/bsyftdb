#!/bin/bash
# 03/30/26
# Gemini revised
# 04/10/26
# Cloude reviewed
# 04/17/26
# updated for bsyftdb, a branch of bsset
# Exit immediately if a command exits with a non-zero status
set -e

echo "--- Starting Deployment ---"

# 1. Fetch the latest metadata
git fetch origin main

# 2. Hard Reset: This is the 'Secret Sauce'
# It forces the server to match GitHub exactly, throwing away
# any accidental local edits or merge conflicts.
echo "Syncing code with GitHub (Force Reset)..."
git reset --hard origin/main

# 3. Backend: create venv if needed, install dependencies
echo "Updating Python dependencies..."
if [ ! -d "venv" ]; then
    python3 -m venv venv
fi
venv/bin/pip install -q -r requirements.txt

# 4. Load Yahoo Finance sectors if the app has never classified tickers
#    (incremental; nightly cron keeps it current)
echo "Updating sector classification (incremental)..."
venv/bin/python3 classify.py || echo "classify.py did not finish — rerun later to resume"

# 5. Restart app service
echo "Restarting BSYFTDB service..."
sudo systemctl restart bsyftdb
echo "--------------------------------------"
echo "✅ Deployment Successful at $(date)"
echo "--------------------------------------"
