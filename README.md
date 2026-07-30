# Facebook Ad Insights ETL

HTTP ETL function that fetches Facebook Ads Insights and writes daily ad-level data to BigQuery.

## Setup

1. Create local configuration files from the examples:

   ```powershell
   Copy-Item config.example.py config.py
   Copy-Item facebook_key.example.json facebook_key.json
   ```

2. Fill in your Facebook app credentials, access token, Meta ad-account IDs, and Google Cloud project ID. These local files are ignored by Git.

3. Install dependencies:

   ```powershell
   python -m pip install -r requirements.txt
   ```

4. Authenticate Google Cloud so `google.cloud.bigquery.Client()` can access the target project.

## Deployment

Deploy `main.py` as an HTTP function with `main` as the entry point. On each request it creates the BigQuery dataset and table if absent, then imports missing daily insights up to yesterday.

## Data written to BigQuery

The table contains ad, ad set, campaign, spend, impressions, clicks, actions, and conversions at a daily grain.

## Security

Never commit `facebook_key.json` or `config.py`. Use the example files as templates and keep real credentials in your deployment's secret manager or environment configuration.
