import json
import config
import logging
import sys
from datetime import date, timedelta
from tqdm import tqdm
from typing import List, Dict, Any
from datetime import datetime, timedelta
from facebook_business.api import FacebookAdsApi
from facebook_business.adobjects.adaccount import AdAccount
from google.cloud import bigquery
from google.cloud.exceptions import NotFound
from time import sleep
from flask import make_response
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
)

# Configure logging
logging.basicConfig(
    format="%(name)s - %(levelname)s - %(message)s",
    level=logging.DEBUG,
    stream=sys.stdout,
    force=True,
)

facebook_logger = logging.getLogger("urllib3")
facebook_logger.setLevel(logging.WARNING)


# Load Facebook API credentials
with open("./facebook_key.json", "r") as file:
    facebook_credentials = json.load(file)


# ---------- General Functions -----------


def add_days_to_date(input_date, days) -> str:
    # Check if the input is a string and convert to date object if true
    if isinstance(input_date, str):
        input_date = datetime.strptime(input_date, "%Y-%m-%d").date()
    elif not isinstance(input_date, date):
        raise ValueError(
            "input_date must be a datetime.date object or a string in 'yyyy-mm-dd' format"
        )

    # Add the specified number of days
    new_date = input_date + timedelta(days=days)

    # Return the new date object
    return new_date.strftime("%Y-%m-%d")


def generate_dates(start_date: str, end_date: str) -> List[str]:
    """Generate a list of date strings between start_date and end_date."""
    start = datetime.strptime(start_date, "%Y-%m-%d")
    end = datetime.strptime(end_date, "%Y-%m-%d")
    date_list = []

    while start <= end:
        date_list.append(start.strftime("%Y-%m-%d"))
        start += timedelta(days=1)

    return date_list


def split_into_chunks(items: List[Any], chunk_size: int) -> List[List[Any]]:
    """Split a list into smaller lists of specified size."""
    return [items[i : i + chunk_size] for i in range(0, len(items), chunk_size)]


# -------------- Facebook API functions --------------


def get_facebook_ad_insights_data(
    dates: List[str],
    account: Any,
    fields: List[Any],
    batch_size: int,
    n_campaigns_per_request: int,
) -> List[Dict]:
    """Fetch Facebook ad insights data for specified dates and account."""
    logging.info("Starting to fetch Facebook ad insights data.")
    campaigns = list(account.get_campaigns())
    campaign_chunks = split_into_chunks(campaigns, batch_size * n_campaigns_per_request)
    raw_data = []

    for date in dates:
        fetch_data_for_date(
            date, campaign_chunks, account, fields, n_campaigns_per_request, raw_data
        )

    logging.info("Finished fetching data.")
    return raw_data


def fetch_data_for_date(
    date: str,
    campaign_chunks: List[List[Any]],
    account: Any,
    fields: List[Any],
    n_campaigns_per_request: int,
    raw_data: List[Dict],
):
    """Fetch and add data for a specific date."""
    n_rows = len(raw_data)

    for i, chunk in enumerate(campaign_chunks):
        fetch_campaign_data(
            chunk, date, account, fields, n_campaigns_per_request, raw_data
        )
        logging.info(f"Batch {i + 1} of {len(campaign_chunks)} executed for {date}.")

    logging.info(
        f"{len(raw_data) - n_rows} rows added for {date} in account {account['id']}."
    )


@retry(
    stop=stop_after_attempt(3),  # Retry up to 3 times
    wait=wait_exponential(multiplier=1, min=2, max=10),  # Exponential backoff
    retry=retry_if_exception_type(Exception),  # Retry only on exceptions
    reraise=True,  # Raise the exception after retries fail
)
def execute_batch(batch: Any):
    batch.execute()


def fetch_campaign_data(
    chunk: List[Dict],
    date: str,
    account: Any,
    fields: List[Any],
    n_campaigns_per_request: int,
    raw_data: List[Dict],
):
    """Execute batch requests for campaign data with retry logic."""
    batch = account.get_api_assured().new_batch()
    filter_chunks = split_into_chunks(
        [campaign["id"] for campaign in chunk], n_campaigns_per_request
    )

    def callback_success(response: Any):
        data = response.json().get("data", [])
        raw_data.extend(data)

    def callback_failure(response: Any):
        logging.error("Request failed with error: %s", response.error())
        raise Exception("Error fetching data. See logs for more details.")

    for filter_chunk in filter_chunks:
        params = create_params(filter_chunk, date)
        account.get_insights(
            fields=fields,
            params=params,
            batch=batch,
            success=callback_success,
            failure=callback_failure,
        )

    # Execute batch with retry logic
    execute_batch(batch)


def create_params(filter_chunk: List[str], date: str) -> Dict[str, Any]:
    """Create parameters for the insights request."""
    return {
        "level": "ad",
        "filtering": [
            {"field": "campaign.id", "operator": "IN", "value": filter_chunk}
        ],
        "time_range": {"since": date, "until": date},
        "time_increment": 1,
        "limit": 100,
    }


def parse_facebook_ad_insights_data(raw_data: list) -> List[Dict]:
    """Parse raw Facebook ad insights data into a structured format."""
    parsed_data = []
    for row in raw_data:
        parsed_data.append(parse_facebook_ad_insights_row(row))

    return parsed_data


def parse_facebook_ad_insights_row(row: list) -> Dict:
    """Parse a single row of Facebook ad insights data."""
    try:
        actions = []
        conversions = []

        if "actions" in row:
            for value in row["actions"]:
                actions.append(
                    {"action_type": value["action_type"], "value": value["value"]}
                )

        if "conversions" in row:
            for value in row["conversions"]:
                conversions.append(
                    {"action_type": value["action_type"], "value": value["value"]}
                )
        return {
            "date": row.get("date_start"),
            "account_id": row.get("account_id"),
            "ad_id": row.get("ad_id"),
            "ad_name": row.get("ad_name"),
            "adset_id": row.get("adset_id"),
            "adset_name": row.get("adset_name"),
            "campaign_id": row.get("campaign_id"),
            "campaign_name": row.get("campaign_name"),
            "clicks": row.get("clicks"),
            "impressions": row.get("impressions"),
            "spend": row.get("spend"),
            "account_currency": row.get("account_currency"),
            "conversions": conversions,
            "actions": actions,
        }
    except Exception as e:
        logging.error(f"Error in parsing data: {e}")
        raise Exception("Error in parsing data. See logs for more details.")


# -------------- BigQuery API functions --------------


def create_dataset_if_not_exists(client, project_id, dataset_id):
    """Create a dataset if it does not exist in BigQuery."""
    dataset_ref = f"{project_id}.{dataset_id}"
    try:
        client.get_dataset(dataset_ref)
        logging.info("Dataset already exists.")
    except NotFound:
        dataset = bigquery.Dataset(dataset_ref)
        dataset.location = "US"
        dataset = client.create_dataset(dataset)
        sleep(10)
        logging.info("Dataset created.")


def create_table_if_not_exists(client, project_id, dataset_id, table_id, schema):
    """Create a table if it does not exist in BigQuery."""
    table_ref = f"{project_id}.{dataset_id}.{table_id}"
    try:
        client.get_table(table_ref)
        logging.info("Table already exists.")
    except NotFound:
        table = bigquery.Table(table_ref, schema=schema)
        table = client.create_table(table)
        sleep(10)
        logging.info("Table created.")


def insert_rows_bq(client, table_id, dataset_id, project_id, data, max_attempts=5):
    """Insert rows into a BigQuery table with retries on failure."""
    table_ref = f"{project_id}.{dataset_id}.{table_id}"
    attempts = 0

    while attempts < max_attempts:
        try:
            resp = client.insert_rows_json(json_rows=data, table=table_ref)
            if resp == []:
                logging.info(
                    f"Successfully inserted data into BigQuery table {table_id}."
                )
                return True
            else:
                logging.error(f"Failed to insert data with errors: {resp}")
        except Exception as e:
            logging.error(f"Error inserting data into {table_id}: {e}")

        attempts += 1
        sleep_time = 2**attempts
        logging.info(f"Retrying in {sleep_time} seconds...")
        sleep(sleep_time)

    raise Exception(
        "Failed to insert data after maximum retries. See logs for more details."
    )


def get_max_date_from_account(
    client,
    project_id: str,
    dataset_id: str,
    table_id: str,
    account_id: str,
    start_date_default: str,
):
    """Get the max date from account"""
    query = f"""
    SELECT
      MAX(date) AS max_date
    FROM `{project_id}.{dataset_id}.{table_id}`
    WHERE
      account_id = "{account_id[4:]}"
    """

    query_job = client.query(query)  # API request
    results = query_job.result()  # Waits for the query to finish

    for row in results:
        max_date = row.max_date.isoformat() if row.max_date else None
        logging.info(f"Last date for account {account_id} is {max_date}.")
        return max_date

def generate_monthly_ranges(start_date: str, end_date: str):
    """
    Generate a list of (start_date, end_date) tuples for each month in the range.
    Ensures dates remain in "%Y-%m-%d" string format.
    """

    # Convert start_date and end_date from string to date
    start_date = datetime.strptime(start_date, "%Y-%m-%d").date()
    end_date = datetime.strptime(end_date, "%Y-%m-%d").date()

    ranges = []
    current = start_date  # Ensure we start exactly at max_date + 1

    while current <= end_date:
        # Get the first day of the next month
        next_month = (current + timedelta(days=31)).replace(day=1)  
        month_end = min(next_month - timedelta(days=1), end_date)  # Ensure it doesn't exceed end_date

        # Append as string in "%Y-%m-%d" format
        ranges.append((current.strftime("%Y-%m-%d"), month_end.strftime("%Y-%m-%d")))
        
        current = next_month  # Move to the next month

    return ranges


# -------------- Main orchestration --------------


def main(request):
    """Main function to orchestrate data fetching and storage month by month."""
    logging.info("Starting main function.")

    # Initializing BigQuery
    client = bigquery.Client()

    # Creating dataset and table in BigQuery
    create_dataset_if_not_exists(client=client, project_id=config.project_id, dataset_id=config.dataset_id)
    create_table_if_not_exists(
        client=client, 
        project_id=config.project_id, 
        dataset_id=config.dataset_id, 
        table_id=config.table_id, 
        schema=config.big_query_ad_insights_schema
    )

    # Initializing Facebook API
    FacebookAdsApi.init(
        facebook_credentials["app_id"],
        facebook_credentials["app_secret"],
        facebook_credentials["access_token"],
    )

    yesterday = add_days_to_date(date.today(), -1)

    # Updating data for each account
    for account_id in tqdm(config.account_ids):

        max_date = get_max_date_from_account(
            client=client,
            project_id=config.project_id,
            dataset_id=config.dataset_id,
            table_id=config.table_id,
            account_id=account_id,
            start_date_default=config.start_date_default,
        )

        if max_date == yesterday:
            logging.info(f"Data for account {account_id} already updated.")
            continue

        start_date = config.start_date_default if max_date is None else add_days_to_date(max_date, 1)
        logging.info(f"Fetching data from {start_date} to {yesterday} for account {account_id}")

        # Generating monthly date ranges
        month_ranges = generate_monthly_ranges(start_date, yesterday)

        # Setting account
        account = AdAccount(account_id)

        # Processing data month by month
        for month_start, month_end in month_ranges:
            logging.info(f"Processing {month_start} to {month_end} for account {account_id}")

            # Fetching data for the current month
            raw_data = get_facebook_ad_insights_data(
                dates=generate_dates(month_start, month_end),
                account=account,
                fields=config.facebook_ad_insights_fields,
                n_campaigns_per_request=config.n_campaigns_per_request,
                batch_size=config.batch_size,
            )

            # Transforming the data
            parsed_data = parse_facebook_ad_insights_data(raw_data=raw_data)

            if parsed_data:
                # Inserting data into BigQuery
                insert_rows_bq(
                    client=client,
                    data=parsed_data,
                    project_id=config.project_id,
                    dataset_id=config.dataset_id,
                    table_id=config.table_id,
                )

                logging.info(f"Inserted data for {month_start} to {month_end} for account {account_id}")
            else:
                logging.info(f"No data found for {month_start} to {month_end} for account {account_id}")

    logging.info("Execution completed.")
    response = make_response(f"Execution completed", 200)
    response.headers["Content-Type"] = "text/plain"
    return response
