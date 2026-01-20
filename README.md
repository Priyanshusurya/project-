# Springer Capital Referral Pipeline

## Overview
This project builds a data pipeline to analyze referral program data, detect potential fraud, and generate a report.

## Setup
1. Install Docker.
2. Clone this repository.
3. Place CSV data in `data/` folder.

## Run
```bash
docker build -t referral_pipeline .
docker run -v $(pwd)/output:/app/output referral_pipeline
