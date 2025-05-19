# tsxapipy Wiki

**Version:** 0.4.0
**Last Updated:** (Based on latest file modifications - 2025-05-19)

Welcome to the wiki for `tsxapipy`, a Python library designed for interacting with the TopStep Trading API (also referred to as ProjectX). This suite provides a comprehensive toolkit for traders and developers.

---

## Table of Contents

1.  [Overview](#1-overview)
    *   [Core Features](#core-features)
2.  [Getting Started](#2-getting-started)
    *   [Prerequisites](#prerequisites)
    *   [Installation](#installation)
    *   [Configuration (`.env` file)](#configuration-env-file)
3.  [Core Library Components & Usage](#3-core-library-components--usage)
    *   [3.1. Authentication (`auth.py`)](#31-authentication-authpy)
    *   [3.2. `APIClient` (HTTP REST API Interaction)](#32-apiclient-http-rest-api-interaction)
        *   [Initialization](#initialization)
        *   [Token Management & Revalidation](#token-management--revalidation)
        *   [Making Requests](#making-requests)
    *   [3.3. Real-Time Data Streaming (`real_time/`)](#33-real-time-data-streaming-real_time)
        *   [Overview of SignalR Hubs](#overview-of-signalr-hubs)
        *   [`DataStream` (Market Hub)](#datastream-market-hub)
        *   [`UserHubStream` (User Hub)](#userhubstream-user-hub)
        *   [Token Refresh for Streams](#token-refresh-for-streams)
    *   [3.4. Historical Data (`historical/`)](#34-historical-data-historical)
        *   [`HistoricalDataUpdater`](#historicaldataupdater)
        *   [Parquet Handling](#parquet-handling)
        *   [Gap Detection](#gap-detection)
    *   [3.5. Trading Utilities (`trading/`)](#35-trading-utilities-trading)
        *   [`OrderPlacer`](#orderplacer)
        *   [Order Types & Sides](#order-types--sides)
        *   [Order Statuses](#order-statuses)
        *   [Technical Indicators](#technical-indicators)
        *   [Trading Logic](#trading-logic)
    *   [3.6. Contract Utilities (`api/contract_utils.py`)](#36-contract-utilities-apicontract_utilspy)
    *   [3.7. Error Handling & Custom Exceptions (`api/exceptions.py`)](#37-error-handling--custom-exceptions-apiexceptionspy)
    *   [3.8. Configuration Management (`config.py`)](#38-configuration-management-configpy)
4.  [HTTP API Endpoint Reference](#4-http-api-endpoint-reference)
    *   [4.1. Authentication Endpoints](#41-authentication-endpoints)
        *   [Login with API Key (`/api/Auth/loginKey`)](#login-with-api-key-apiauthloginkey)
        *   [Login for Authorized Application (`/api/Auth/loginApp`)](#login-for-authorized-application-apiauthloginapp)
        *   [Validate Session (`/api/Auth/validate`)](#validate-session-apiauthvalidate)
    *   [4.2. Account Endpoints](#42-account-endpoints)
        *   [Search for Account (`/api/Account/search`)](#search-for-account-apiaccountsearch)
    *   [4.3. Contract Endpoints](#43-contract-endpoints)
        *   [Search for Contracts (`/api/Contract/search`)](#search-for-contracts-apicontractsearch)
        *   [Search for Contract by ID (`/api/Contract/searchById`)](#search-for-contract-by-id-apicontractsearchbyid)
    *   [4.4. History Endpoints](#44-history-endpoints)
        *   [Retrieve Bars (`/api/History/retrieveBars`)](#retrieve-bars-apihistoryretrievebars)
    *   [4.5. Order Endpoints](#45-order-endpoints)
        *   [Place an Order (`/api/Order/place`)](#place-an-order-apiorderplace)
        *   [Cancel an Order (`/api/Order/cancel`)](#cancel-an-order-apiordercancel)
        *   [Modify an Order (`/api/Order/modify`)](#modify-an-order-apiordermodify)
        *   [Search for Orders (`/api/Order/search`)](#search-for-orders-apiordersearch)
    *   [4.6. Position Endpoints](#46-position-endpoints)
        *   [Close Contract Position (`/api/Position/closeContract`)](#close-contract-position-apipositionclosecontract)
        *   [Partially Close Contract Position (`/api/Position/partialCloseContract`)](#partially-close-contract-position-apipositionpartialclosecontract)
        *   [Search for Open Positions (`/api/Position/searchOpen`)](#search-for-open-positions-apipositionsearchopen)
    *   [4.7. Trade Endpoints](#47-trade-endpoints)
        *   [Search for Trades (`/api/Trade/search`)](#search-for-trades-apitradeysearch)
5.  [Real-Time API (SignalR) Reference](#5-real-time-api-signalr-reference)
    *   [5.1. Connection URLs](#51-connection-urls)
    *   [5.2. What is SignalR?](#52-what-is-signalr)
    *   [5.3. User Hub (`/hubs/user`)](#53-user-hub-hubsuser)
        *   [Connection Setup](#connection-setup)
        *   [Subscribing to Events](#subscribing-to-events)
        *   [Unsubscribing from Events](#unsubscribing-from-events)
        *   [Event Handlers (Callbacks)](#event-handlers-callbacks)
    *   [5.4. Market Hub (`/hubs/market`)](#54-market-hub-hubsmarket)
        *   [Connection Setup](#connection-setup-1)
        *   [Subscribing to Events](#subscribing-to-events-1)
        *   [Unsubscribing from Events](#unsubscribing-from-events-1)
        *   [Event Handlers (Callbacks)](#event-handlers-callbacks-1)
6.  [CLI Scripts (`scripts/`)](#6-cli-scripts-scripts)
7.  [Project Structure](#7-project-structure)
8.  [Development and Testing](#8-development-and-testing)
    *   [Running Tests](#running-tests)
    *   [Linters/Formatters](#lintersformatters)
9.  [Contributing](#9-contributing)
10. [Changelog](#10-changelog)
11. [License](#11-license)

---

## 1. Overview

`tsxapipy` is designed for interacting with the TopStep (also referred to as ProjectX in some API documentation contexts) trading API. This suite provides a comprehensive toolkit for traders and developers looking to build automated trading strategies, perform data analysis, or manage their TopStep accounts programmatically.

### Core Features

(Summarized from `README.md` and `CHANGELOG.md`)

*   **Robust Authentication & Session Management:**
    *   Supports API key-based authentication.
    *   Automatic Session Token Revalidation in `APIClient` for HTTP REST calls.
*   **Comprehensive HTTP API Client (`APIClient`):**
    *   Pythonic methods for most documented TopStep HTTP REST API endpoints.
    *   Covers Account Management, Contract Information, Historical Data, Full Order Lifecycle, Position Management, and Trade History.
*   **Real-Time Data Streaming (via SignalR):**
    *   `DataStream` for Market Hub: Live quotes, trades, market depth.
    *   `UserHubStream` for User Hub: Account status, order lifecycle events, position changes, personal trade executions.
    *   Streams now use an `APIClient` instance for initial token acquisition and can be updated with new tokens if the APIClient's token refreshes.
*   **Advanced Historical Data Management (`HistoricalDataUpdater`):**
    *   Efficient fetching, Parquet storage, and updates for historical bar data.
    *   Intelligent gap-filling logic.
*   **Practical Trading Utilities & Examples:**
    *   `OrderPlacer` for simplified order operations.
    *   Basic technical indicators (SMA, EMA).
    *   Example trading logic.
*   **Enhanced Error Handling & Resilience:**
    *   Custom exceptions for granular error identification.
    *   Built-in retry mechanisms in `APIClient`.
*   **Modular and Organized Design.**
*   **Configuration Driven** (via `.env` files).
*   **Command-Line Interface (CLI) Scripts** for common tasks and demonstrations.

---

## 2. Getting Started

### Prerequisites

*   Python 3.8+
*   Git (for cloning)

### Installation

1.  **Clone the Repository:**
    ```bash
    git clone <your-repository-url> topstep_data_suite
    cd topstep_data_suite
    ```

2.  **Create and Activate a Virtual Environment (Recommended):**
    ```bash
    python -m venv .venv
    # Windows PowerShell:
    .\.venv\Scripts\activate
    # macOS/Linux:
    source .venv/bin/activate
    ```

3.  **Install Dependencies:**
    ```bash
    pip install -r requirements.txt
    ```
    Ensure `requirements.txt` includes:
    ```
    requests
    python-dotenv
    pandas
    pyarrow
    pytz
    signalrcore-async # Or the specific SignalR client library used. The library uses 'signalrcore'.
    # For development:
    # pytest
    # flake8
    # black
    # mypy
    ```

### Configuration (`.env` file)

The library uses a `.env` file located in the project root (`topstep_data_suite/.env`) for sensitive credentials and settings.

1.  **Copy the example:** `cp .env.example .env`
2.  **Edit `.env`:**
    ```env
    # === Environment Selection ===
    # TRADING_ENVIRONMENT can be "DEMO" or "LIVE". Defaults to "DEMO" if not set.
    # This controls which set of API URLs are used from config.py.
    TRADING_ENVIRONMENT="DEMO"

    # === Core API Credentials (Required for API Key Auth) ===
    API_KEY="YOUR_TOPSTEP_API_KEY"
    USERNAME="YOUR_TOPSTEP_USERNAME"

    # === Optional: Default values for scripts & library components ===
    CONTRACT_ID="CON.F.US.NQ.H24" # Default contract for bot/market data tester
    ACCOUNT_ID_TO_WATCH=""        # Default account ID for user hub watcher/trading bot

    # === Optional: For Authorized Application Auth (if you use this method, not primary for this lib) ===
    # APP_PASSWORD="YOUR_APP_PASSWORD"
    # APP_ID="YOUR_APP_ID"
    # APP_VERIFY_KEY="YOUR_APP_VERIFY_KEY"

    # === Optional: Token Management (defaults are generally fine) ===
    # TOKEN_EXPIRY_SAFETY_MARGIN_MINUTES="30" # How early to try revalidating token
    # DEFAULT_TOKEN_LIFETIME_HOURS="23.5"   # Assumed API token lifetime

    # === Optional: API URL Overrides (only if TopStep changes them or for special environments) ===
    # API_BASE_URL_OVERRIDE_ENV=""
    # MARKET_HUB_URL_OVERRIDE_ENV=""
    # USER_HUB_URL_OVERRIDE_ENV=""
    ```
    See [Configuration Management (`config.py`)](#38-configuration-management-configpy) for more details.

---

## 3. Core Library Components & Usage

### 3.1. Authentication (`auth.py`)

The primary way to authenticate is using your `USERNAME` and `API_KEY`. The `tsxapipy.auth.authenticate()` function handles this:

```python
from tsxapipy.auth import authenticate
from tsxapipy.api.exceptions import AuthenticationError, ConfigurationError
import logging

logging.basicConfig(level=logging.INFO)

try:
    token_str, acquired_at_utc = authenticate()
    logging.info(f"Successfully authenticated. Token acquired at: {acquired_at_utc}")
    # Use token_str and acquired_at_utc to initialize APIClient
except ConfigurationError as e:
    logging.error(f"Configuration error: {e}")
except AuthenticationError as e:
    logging.error(f"Authentication failed: {e}")


This function reads credentials from your .env file (via tsxapipy.config) and calls the /api/Auth/loginKey endpoint.

3.2. APIClient (HTTP REST API Interaction)

tsxapipy.api.APIClient is the main class for all HTTP REST API calls.

Initialization
from tsxapipy.api import APIClient
# ... (after successful authentication) ...
# api_client = APIClient(
#     initial_token=token_str,
#     token_acquired_at=acquired_at_utc
# )
# logging.info("APIClient initialized.")
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Python
IGNORE_WHEN_COPYING_END

The APIClient requires the initial token and its acquisition time.

Token Management & Revalidation

As per CHANGELOG.md (v0.2.0) and APIClient source:

Automatic Revalidation: APIClient checks for token expiry before most API calls.

Validation Path: It attempts to validate the token via /api/Auth/validate.

Full Re-authentication: If validation fails or the token is near expiry (controlled by TOKEN_EXPIRY_SAFETY_MARGIN_MINUTES and DEFAULT_TOKEN_LIFETIME_HOURS from config.py), it performs a full re-authentication using USERNAME and API_KEY (also from config.py).

Retry on 401: Retries an API call once if a 401 Unauthorized is received, after attempting re-authentication.

Making Requests

The APIClient provides methods for various API endpoints. For example:

# accounts = api_client.get_accounts()
# if accounts:
#     for account in accounts:
#         logging.info(f"Account: {account}")

# contract_info = api_client.search_contract_by_id("CON.F.US.NQ.M25") # Example ID
# if contract_info:
#     logging.info(f"Contract Info: {contract_info[0]}")
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Python
IGNORE_WHEN_COPYING_END

Refer to the HTTP API Endpoint Reference for a list of available methods and their corresponding API calls.

3.3. Real-Time Data Streaming (real_time/)

tsxapipy provides classes for connecting to TopStep's SignalR hubs for real-time data.

Overview of SignalR Hubs

Market Hub: For public market data (quotes, trades, depth). Accessed via DataStream.

User Hub: For user-specific data (account updates, orders, positions, user trades). Accessed via UserHubStream.

DataStream (Market Hub)

Connects to MARKET_HUB_URL (from config.py).

# from tsxapipy.real_time import DataStream
# # ... (api_client initialized) ...

# def handle_market_trade(trade_data):
#     logging.info(f"Market Trade: {trade_data}")

# def handle_market_quote(quote_data):
#     logging.info(f"Market Quote: {quote_data.get('bp')}/{quote_data.get('ap')}")

# def handle_ds_state(state):
#     logging.info(f"DataStream state: {state}")

# contract_to_stream = api_client.config.default_contract_id or "CON.F.US.NQ.M25"

# market_stream = DataStream(
#     api_client=api_client, # DataStream uses APIClient for token
#     contract_id_to_subscribe=contract_to_stream,
#     on_quote_callback=handle_market_quote,
#     on_trade_callback=handle_market_trade,
#     on_state_change_callback=handle_ds_state
# )
# market_stream.start()
# # ... keep alive, then market_stream.stop() ...
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Python
IGNORE_WHEN_COPYING_END
UserHubStream (User Hub)

Connects to USER_HUB_URL (from config.py). Renamed from OrderStream (Changelog v0.2.0).

# from tsxapipy.real_time import UserHubStream
# # ... (api_client initialized) ...

# account_id_to_monitor = api_client.config.default_account_id_to_watch
# if not account_id_to_monitor:
#     logging.error("No default account ID to watch for UserHubStream.")
#     # Handle error or skip UserHubStream setup

# def handle_user_order(order_data):
#     logging.info(f"My Order Update: {order_data}")

# def handle_uhs_state(state):
#     logging.info(f"UserHubStream state: {state}")

# if account_id_to_monitor:
#     user_stream = UserHubStream(
#         api_client=api_client, # UserHubStream uses APIClient for token
#         account_id_to_watch=account_id_to_monitor,
#         on_order_update_callback=handle_user_order,
#         on_state_change_callback=handle_uhs_state
#         # ... other callbacks for account, position, user_trade
#     )
#     user_stream.start()
#     # ... keep alive, then user_stream.stop() ...
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Python
IGNORE_WHEN_COPYING_END
Token Refresh for Streams

Both DataStream and UserHubStream now accept an APIClient instance in their constructor.

They use an internal accessTokenFactory when building the SignalR connection. This factory will fetch api_client.current_token to get a fresh token for new connection attempts (including reconnections after drops).

The update_token(new_token) method still exists on stream classes. It can be called by the application to force the stream to stop, reconfigure its connection URL with the new_token, and restart. This is useful if the application knows APIClient has a new token and wants to proactively update the stream, rather than waiting for the stream's next natural reconnection attempt.

3.4. Historical Data (historical/)
HistoricalDataUpdater

The tsxapipy.historical.HistoricalDataUpdater class is responsible for:

Fetching historical bar data for specified instruments.

Storing data in Parquet format.

Intelligently filling gaps in the data.

Requires an APIClient instance. (Changelog v0.2.0)

# from tsxapipy.historical import HistoricalDataUpdater
# # ... (api_client initialized) ...

# updater = HistoricalDataUpdater(
#     api_client=api_client,
#     symbol_root="NQ",
#     main_parquet_file="data/historical_data/nq_1min.parquet", # Adjusted path
#     temp_file_suffix="_update_temp",
#     api_bar_unit=2, # Minute
#     api_bar_unit_number=1, # 1-minute bars
#     fetch_days_if_new=90
# )
# updater.update_data()
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Python
IGNORE_WHEN_COPYING_END
Parquet Handling

Modules like historical.parquet_handler provide functions (get_last_timestamp_from_parquet, append_bars_to_parquet) for efficient I/O with Parquet files using pandas and pyarrow.

Gap Detection

historical.gap_detector.find_missing_trading_days helps identify missing periods in downloaded data.

3.5. Trading Utilities (trading/)
OrderPlacer

The tsxapipy.trading.OrderPlacer class simplifies order operations.

Uses an APIClient instance. (Changelog v0.2.0)

Provides methods like place_market_order, place_limit_order, cancel_order, modify_order.

Includes get_order_details for polling order status.

# from tsxapipy.trading import OrderPlacer
# # ... (api_client initialized, and default_account_id / default_contract_id are known) ...
# # account_id = int(api_client.config.default_account_id_to_watch)
# # contract_id = api_client.config.default_contract_id

# order_placer = OrderPlacer(
#     api_client=api_client,
#     account_id=account_id,
#     default_contract_id=contract_id
# )

# # Example: Place a market order
# order_id = order_placer.place_market_order(side="BUY", size=1)
# if order_id:
#     logging.info(f"Market buy order placed, ID: {order_id}")
# else:
#     logging.error("Failed to place market buy order.")
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Python
IGNORE_WHEN_COPYING_END
Order Types & Sides

Constants are defined in trading.order_handler (e.g., ORDER_TYPES_MAP, ORDER_SIDES_MAP) to map user-friendly strings to API integer codes.

ORDER_TYPES_MAP: {"LIMIT": 1, "MARKET": 2, "STOP": 3, ...}

ORDER_SIDES_MAP: {"BUY": 0, "SELL": 1}

Order Statuses

Constants like ORDER_STATUS_WORKING, ORDER_STATUS_FILLED etc., are defined in trading.order_handler. (Changelog v0.2.0 notes these require API verification).

Technical Indicators

Basic indicators like simple_moving_average and exponential_moving_average are available in trading.indicators.

Trading Logic

Example decision logic (e.g., decide_trade based on SMA crossover) is in trading.logic.

3.6. Contract Utilities (api/contract_utils.py)

The get_futures_contract_details function helps determine the active futures contract string ID and its potential numeric ID for a given symbol root and date. It now requires an APIClient instance. (Changelog v0.2.0)

3.7. Error Handling & Custom Exceptions (api/exceptions.py)

The library defines custom exceptions for more specific error handling:

LibraryError (base for library-specific errors)

ConfigurationError

APIError (base for API interaction errors)

AuthenticationError

APITimeoutError

APIHttpError (for HTTP status code errors)

APIResponseError (for success:false in API JSON response)

More specific errors like ContractNotFoundError, InvalidParameterError, OrderNotFoundError, OrderRejectedError, MarketClosedError, RateLimitExceededError.

Always wrap library calls in try...except blocks.

# try:
#     # API call
#     accounts = api_client.get_accounts()
# except AuthenticationError as e:
#     logging.error(f"Auth error: {e}")
# except APIHttpError as e:
#     logging.error(f"HTTP error {e.status_code}: {e}")
# except APIResponseError as e:
#     logging.error(f"API business logic error (Code {e.error_code}): {e}")
# except APIError as e: # General API error
#     logging.error(f"API error: {e}")
# except ConfigurationError as e:
#     logging.error(f"Config error: {e}")
# except Exception as e:
#     logging.error(f"Unexpected error: {e}")
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Python
IGNORE_WHEN_COPYING_END
3.8. Configuration Management (config.py)

Loads settings from a .env file at the project root.

Defines URL sets for "LIVE" and "DEMO" environments, selectable via TRADING_ENVIRONMENT in .env.

Provides access to API_KEY, USERNAME, default CONTRACT_ID, ACCOUNT_ID_TO_WATCH, etc.

Handles URL overrides via environment variables (e.g., API_BASE_URL_OVERRIDE_ENV).

Configuration logging is now handled within config.py itself, and logging.basicConfig() is no longer called from config.py.

Critical configuration checks (API_KEY, USERNAME) are performed at import time in config.py.

4. HTTP API Endpoint Reference

This section details the API endpoints wrapped by APIClient methods, based on the OCR'd API documentation and library implementation.
Note: The API URLs and behavior described here are based on the "gateway-api-demo.s2f.projectx.com" endpoint shown in OCR examples. The TRADING_ENVIRONMENT setting in your .env file will determine the actual base URL used by APIClient.

4.1. Authentication Endpoints
Login with API Key (/api/Auth/loginKey)

Method: POST

URL: {API_BASE_URL}/api/Auth/loginKey

Description: Authenticates a user with their username and API key to obtain a session token.

Parameters (JSON Body):

userName (string): User's username.

apiKey (string): User's API key.

Response (Success):

{
  "token": "your_session_token_here",
  "success": true,
  "errorCode": 0,
  "errorMessage": null
}
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Json
IGNORE_WHEN_COPYING_END

tsxapipy Usage:

Internally by tsxapipy.auth.authenticate().

Internally by APIClient for re-authentication.

Accessible via static method APIClient._perform_initial_authentication(username, api_key, api_url_override).

Login for Authorized Application (/api/Auth/loginApp)

Method: POST

URL: {API_BASE_URL}/api/Auth/loginApp

Description: Authenticates an authorized application.

Parameters (JSON Body):

userName (string)

password (string)

appId (string)

verifyKey (string)

tsxapipy Usage:

Static method: APIClient.initial_authenticate_app(...)

Validate Session (/api/Auth/validate)

Method: POST

URL: {API_BASE_URL}/api/Auth/validate

Description: Validates the current session token. May return a new token if revalidation occurred.

Parameters (JSON Body): None required in the cURL example (empty body "{}" or -d ""). The token is sent via Authorization: Bearer <token> header.

Response (Success - typical):

{
  "success": true,
  "errorCode": 0,
  "errorMessage": null,
  "newToken": "potentially_new_token_or_null" // Field name hypothetical
}
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Json
IGNORE_WHEN_COPYING_END

tsxapipy Usage:

Internally by APIClient._validate_current_token_internal() as part of its automatic token revalidation logic.

4.2. Account Endpoints
Search for Account (/api/Account/search)

Method: POST

URL: {API_BASE_URL}/api/Account/search

Description: Searches for user accounts.

Parameters (JSON Body):

onlyActiveAccounts (boolean, required): Filter for only active accounts.

Response (Success):

{
  "accounts": [
    {
      "id": 1,
      "name": "TEST ACCOUNT 1",
      "balance": 50000,
      "canTrade": true,
      "isVisible": true
    }
  ],
  "success": true,
  "errorCode": 0,
  "errorMessage": null
}
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Json
IGNORE_WHEN_COPYING_END

tsxapipy Usage: api_client.get_accounts(only_active=True)

4.3. Contract Endpoints
Search for Contracts (/api/Contract/search)

Method: POST

URL: {API_BASE_URL}/api/Contract/search

Description: Searches for contracts by text.

Parameters (JSON Body):

searchText (string, required): The name or symbol to search for (e.g., "NQ").

live (boolean, required): Whether to search live/sim contracts.

Response (Success):

{
  "contracts": [
    {
      "id": "CON.F.US.ENQ.H25",
      "name": "ENQH25",
      "description": "E-mini NASDAQ-100: March 2025",
      "ticksize": 0.25,
      "tickValue": 0.5, // Note: OCR shows 0.5 here, but 5 for searchById. Verify.
      "activeContract": true
    }
  ],
  "success": true,
  "errorCode": 0,
  "errorMessage": null
}
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Json
IGNORE_WHEN_COPYING_END

tsxapipy Usage: api_client.search_contracts(search_text="NQ", live=False)

Search for Contract by ID (/api/Contract/searchById)

Method: POST

URL: {API_BASE_URL}/api/Contract/searchById

Description: Searches for a specific contract by its ID.

Parameters (JSON Body):

contractId (string, required): The exact contract ID.

Response (Success): (Similar to above, but usually a single contract in the list)

{
  "contracts": [
    {
      "id": "CON.F.US.ENQ.H25",
      "name": "ENQH25",
      "description": "E-mini NASDAQ-100: March 2025",
      "ticksize": 0.25,
      "tickValue": 5, // Note: OCR shows 5 here, but 0.5 for general search. Verify.
      "activeContract": true
    }
  ],
  "success": true,
  "errorCode": 0,
  "errorMessage": null
}
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Json
IGNORE_WHEN_COPYING_END

tsxapipy Usage: api_client.search_contract_by_id(contract_id="CON.F.US.ENQ.H25")

4.4. History Endpoints
Retrieve Bars (/api/History/retrieveBars)

Method: POST

URL: {API_BASE_URL}/api/History/retrieveBars

Description: Retrieves historical bar data.

Parameters (JSON Body):

contractId (integer/string, required): The contract ID. Note: OCR docs show integer type, but examples often use string IDs. APIClient allows Any. HistoricalDataUpdater prefers int if resolved, else str.

live (boolean, required): Use sim/live data subscription.

startTime (string, required): Start timestamp (ISO 8601 format, e.g., "2024-12-31T20:00:00Z").

endTime (string, required): End timestamp (ISO 8601 format).

unit (integer, required): Aggregation unit (1=Second, 2=Minute, 3=Hour, 4=Day, 5=Week, 6=Month).

unitNumber (integer, required): Number of units to aggregate (e.g., 1 for 1-minute, 5 for 5-minute).

limit (integer, required): Maximum number of bars. APIClient caps this at MAX_BARS_PER_REQUEST (1000).

includePartialBar (boolean, required): Include current forming bar.

Response (Success):

{
  "bars": [
    {"t": "2024-12-20T14:00:00+00:00", "o": 2205.1, "h": 2205.1, "l": 2181.15, "c": 2181.15, "v": 87},
    {"t": "2024-12-20T13:00:00+00:00", "o": 2195.8, "h": 2198.1, "l": 2191.7, "c": 2192.0, "v": 536}
  ],
  "success": true,
  "errorCode": 0,
  "errorMessage": null
}
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Json
IGNORE_WHEN_COPYING_END

Note: API returns newest bars first. APIClient.get_historical_bars reverses this to oldest first.

tsxapipy Usage: api_client.get_historical_bars(...)

4.5. Order Endpoints
Place an Order (/api/Order/place)

Method: POST

URL: {API_BASE_URL}/api/Order/place

Description: Places a new order.

Parameters (JSON Body):

accountId (integer, required)

contractId (string, required)

type (integer, required): Order type (1=Limit, 2=Market, 3=Stop, 5=TrailingStop, 6=JoinBid, 7=JoinAsk).

side (integer, required): Order side (0=Buy/Bid, 1=Sell/Ask).

size (integer, required): Order quantity.

limitPrice (decimal, optional, nullable): Limit price.

stopPrice (decimal, optional, nullable): Stop price.

trailPrice (decimal, optional, nullable): Trail price/offset.

customTag (string, optional, nullable): Custom tag.

linkedOrderId (integer, optional, nullable): Linked order ID. (Note: OCR shows linkedOrderld with lowercase L, D. APIClient uses linkedOrderId).

Response (Success):

{
  "orderId": 9056, // Example
  "success": true,
  "errorCode": 0,
  "errorMessage": null
}
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Json
IGNORE_WHEN_COPYING_END

tsxapipy Usage: api_client.place_order(order_details_dict) or via OrderPlacer methods.

Cancel an Order (/api/Order/cancel)

Method: POST

URL: {API_BASE_URL}/api/Order/cancel

Description: Cancels an open order.

Parameters (JSON Body):

accountId (integer, required)

orderId (integer, required) (Note: OCR shows orderld. APIClient uses orderId).

Response (Success):

{
  "success": true,
  "errorCode": 0,
  "errorMessage": null
}
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Json
IGNORE_WHEN_COPYING_END

tsxapipy Usage: api_client.cancel_order(account_id, order_id) or via OrderPlacer.cancel_order(order_id).

Modify an Order (/api/Order/modify)

Method: POST

URL: {API_BASE_URL}/api/Order/modify

Description: Modifies an open order.

Parameters (JSON Body):

accountId (integer, required)

orderId (integer, required) (Note: OCR shows orderld. APIClient uses orderId).

size (integer, optional): New size.

limitPrice (decimal, optional, nullable): New limit price.

stopPrice (decimal, optional, nullable): New stop price.

trailPrice (decimal, optional, nullable): New trail price.

Response (Success):

{
  "success": true,
  "errorCode": 0,
  "errorMessage": null
}
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Json
IGNORE_WHEN_COPYING_END

tsxapipy Usage: api_client.modify_order(modification_details_dict) or via OrderPlacer.modify_order(...).

Search for Orders (/api/Order/search)

Method: POST

URL: {API_BASE_URL}/api/Order/search

Description: Searches for orders within a time range.

Parameters (JSON Body):

accountId (integer, required)

startTimestamp (string, required, ISO 8601)

endTimestamp (string, optional, ISO 8601, nullable)

Response (Success):

{
  "orders": [
    {
      "id": 26060, "accountId": 545, "contractId": "CON.F.US.EP.M25",
      "creationTimestamp": "2025-04-14T17:49:10.142532+00:00",
      "updateTimestamp": null, "status": 2, "type": 1, "side": 0,
      "size": 1, "limitPrice": null, "stopPrice": null
      // ... other fields like cumQuantity, avgPx, leavesQuantity may appear
    }
  ],
  "success": true,
  "errorCode": 0,
  "errorMessage": null
}
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Json
IGNORE_WHEN_COPYING_END

tsxapipy Usage: api_client.search_orders(account_id, start_timestamp_iso, end_timestamp_iso=None)

4.6. Position Endpoints
Close Contract Position (/api/Position/closeContract)

Method: POST

URL: {API_BASE_URL}/api/Position/closeContract

Description: Closes the entire open position for a contract.

Parameters (JSON Body):

accountId (integer, required)

contractId (string, required)

Response (Success): {"success": true, "errorCode": 0, "errorMessage": null}

tsxapipy Usage: api_client.close_contract_position(account_id, contract_id)

Partially Close Contract Position (/api/Position/partialCloseContract)

Method: POST

URL: {API_BASE_URL}/api/Position/partialCloseContract

Description: Partially closes an open position.

Parameters (JSON Body):

accountId (integer, required)

contractId (string, required)

size (integer, required): Number of contracts to close.

Response (Success): {"success": true, "errorCode": 0, "errorMessage": null}

tsxapipy Usage: api_client.partial_close_contract_position(account_id, contract_id, size)

Search for Open Positions (/api/Position/searchOpen)

Method: POST

URL: {API_BASE_URL}/api/Position/searchOpen

Description: Retrieves currently open positions for an account.

Parameters (JSON Body):

accountId (integer, required)

Response (Success):

{
  "positions": [
    {
      "user": 2934, "accountId": 536, "contractId": "CON.F.US.GMET.J25",
      "creationTimestamp": "2025-04-21T19:52:32.175721+00:00",
      "type": 1, "size": 1, "averagePrice": 1575.75
    }
  ],
  "success": true,
  "errorCode": 0,
  "errorMessage": null
}
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Json
IGNORE_WHEN_COPYING_END

tsxapipy Usage: api_client.search_open_positions(account_id)

4.7. Trade Endpoints
Search for Trades (/api/Trade/search)

Method: POST

URL: {API_BASE_URL}/api/Trade/search

Description: Searches for executed trades.

Parameters (JSON Body):

accountId (integer, required)

startTimestamp (string, required, ISO 8601)

endTimestamp (string, optional, ISO 8601, nullable)

Response (Success):

{
  "trades": [
    {
      "id": 8604, "accountId": 203, "contractId": "CON.F.US.EP.H25",
      "creationTimestamp": "2025-01-21T16:13:52.523203+00:00",
      "price": 5054.25, "profitAndLoss": 50.0, "fees": 1.4,
      "side": 1, "size": 1, "voided": false, "orderId": 14328 // OCR shows 'orderld'
    }
  ],
  "success": true,
  "errorCode": 0,
  "errorMessage": null
}
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Json
IGNORE_WHEN_COPYING_END

tsxapipy Usage: api_client.search_trades(account_id, start_timestamp_iso, end_timestamp_iso=None)

5. Real-Time API (SignalR) Reference

Based on OCR'd "Real Time Data Overview" documentation.
Note: The SignalR URLs and behavior described here are based on the "gateway-rtc-demo.s2f.projectx.com" endpoint shown in OCR examples. The TRADING_ENVIRONMENT setting in your .env file will determine the actual base URL used by tsxapipy stream classes.

5.1. Connection URLs

(From OCR page 24, Connection URLs section)

API Endpoint (HTTP): https://api.topstepx.com (Live) / https://gateway-api-demo.s2f.projectx.com (Demo)

User Hub (SignalR): https://rtc.topstepx.com/hubs/user (Live) / https://gateway-rtc-demo.s2f.projectx.com/hubs/user (Demo)

Market Hub (SignalR): https://rtc.topstepx.com/hubs/market (Live) / https://gateway-rtc-demo.s2f.projectx.com/hubs/market (Demo)

tsxapipy stream classes derive WebSocket URLs (e.g., wss://...) from these HTTP/HTTPS base URLs and append ?access_token=YOUR_JWT_TOKEN.

5.2. What is SignalR?

SignalR is a Microsoft framework for real-time web functionality, enabling bidirectional communication between clients and servers using transports like WebSockets. tsxapipy uses signalrcore library which typically uses WebSockets and supports skip_negotiation=True if the server allows, connecting directly via WebSocket.

5.3. User Hub (/hubs/user)

Provides real-time updates specific to the authenticated user (accounts, orders, positions).

Connection Setup

(Based on OCR page 25-26, User Hub example, adapted for tsxapipy.real_time.UserHubStream)
The UserHubStream class handles connection setup. It requires an APIClient instance to obtain the JWT token via api_client.current_token.
The connection URL is formed like: wss://{USER_HUB_BASE_URL}?access_token={JWT_TOKEN}.
skipNegotiation: true is used by tsxapipy.

Subscribing to Events

After connection, invoke server-side methods:

SubscribeAccounts: (No account ID parameter per OCR)

SubscribeOrders, SELECTED_ACCOUNT_ID

SubscribePositions, SELECTED_ACCOUNT_ID

SubscribeTrades, SELECTED_ACCOUNT_ID (for user's own trade executions)
UserHubStream sends these based on provided callbacks and account_id_to_watch.

Unsubscribing from Events

UnsubscribeAccounts, SELECTED_ACCOUNT_ID

UnsubscribeOrders, SELECTED_ACCOUNT_ID

UnsubscribePositions, SELECTED_ACCOUNT_ID

UnsubscribeTrades, SELECTED_ACCOUNT_ID
UserHubStream.stop() closes the connection; explicit unsubscription methods are not typically called by tsxapipy before stopping.

Event Handlers (Callbacks)

Listen for server-invoked client methods:

GatewayUserAccount: For account updates.

GatewayUserOrder: For order lifecycle events.

GatewayUserPosition: For position changes.

GatewayUserTrade: For user's trade executions.
UserHubStream invokes user-provided Python callbacks for these.

5.4. Market Hub (/hubs/market)

Provides public market data (quotes, trades, depth).

Connection Setup

(Based on OCR page 27-28, Market Hub example, adapted for tsxapipy.real_time.DataStream)
DataStream handles connection similarly to UserHubStream, using api_client.current_token.
URL: wss://{MARKET_HUB_BASE_URL}?access_token={JWT_TOKEN}.

Subscribing to Events

SubscribeContractQuotes, CONTRACT_ID

SubscribeContractTrades, CONTRACT_ID (This is for market trades, not user trades)

SubscribeContractMarketDepth, CONTRACT_ID
DataStream sends these based on provided callbacks and contract_id_to_subscribe.

Unsubscribing from Events

UnsubscribeContractQuotes, CONTRACT_ID

UnsubscribeContractMarketDepth, CONTRACT_ID
DataStream.stop() closes connection.

Event Handlers (Callbacks)

GatewayQuote: For best bid/ask updates.

GatewayTrade: For market trade events.

GatewayDepth: For depth of market (DOM) updates.
DataStream invokes user-provided Python callbacks for these.

6. CLI Scripts (scripts/)

The scripts/ directory contains runnable Python applications demonstrating library features:

dump_accounts_cli.py: Fetches and displays details of your trading accounts.

fetch_historical_cli.py: Downloads and updates historical bar data into Parquet files.

market_data_tester_cli.py: Connects to Market Hub to stream real-time quotes/trades for a contract.

order_watcher_cli.py (now user_data_tester_cli.py per README): Connects to User Hub for real-time account, order, position, and trade updates.

trading_bot_cli.py: Example trading bot with SMA crossover logic, order placement, and status tracking.

Running Scripts:
Navigate to the topstep_data_suite root directory. Ensure your virtual environment is activated and .env is configured.

python scripts/<script_name.py> [arguments]
# Example:
# python scripts/fetch_historical_cli.py --symbol_root NQ --api_period 1min
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Bash
IGNORE_WHEN_COPYING_END

Use --help for each script's specific arguments.

7. Project Structure

(As per README.md)

topstep_data_suite/
├── src/
│   └── tsxapipy/       # The core Python library
│       ├── __init__.py
│       ├── api/          # APIClient, contract utils, custom exceptions, error_mapper
│       ├── auth.py       # Authentication logic
│       ├── common/       # Shared utilities (e.g., time_utils)
│       ├── config.py     # Configuration loading from .env
│       ├── historical/   # HistoricalDataUpdater, Parquet I/O, gap_detector
│       ├── real_time/    # DataStream (Market Hub), UserHubStream (User Hub)
│       └── trading/      # Indicators, trade decision logic, OrderPlacer
├── scripts/            # Runnable CLI applications
├── tests/              # Unit and integration tests (e.g., conftest.py)
│   ├── conftest.py
│   ├── unit/
│   └── integration/
├── examples/           # Standalone examples using the library
│   ├── test_error_codes/ # Scripts for testing specific API error code handling
│   └── test_idempotency/ # Scripts for testing idempotency
├── .env.example        # Example environment file
├── requirements.txt    # Python dependencies
├── README.md
├── CHANGELOG.md
└── LICENSE
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
IGNORE_WHEN_COPYING_END
8. Development and Testing
Running Tests

Tests are located in tests/. Pytest is used.
From the topstep_data_suite root directory:

pytest
IGNORE_WHEN_COPYING_START
content_copy
download
Use code with caution.
Bash
IGNORE_WHEN_COPYING_END

tests/conftest.py includes a fixture to ensure src/ is in sys.path.

Linters/Formatters

Flake8 for linting.

Black for code formatting.

Mypy for static type checking (optional).

9. Contributing

(Guidelines as per README.md - Fork, branch, code, test, document, PR).

10. Changelog

(Summary of CHANGELOG.md - focused on v0.2.0 as it's the detailed one provided. The library is at v0.4.0, so this section would ideally be updated with changes for 0.3.0 and 0.4.0 if available.)

Version 0.2.0

APIClient Implementation: Primary interface for HTTP REST API calls, managing token state and revalidation.

Automatic session token revalidation (checks expiry, validates via /api/Auth/validate, re-auths if needed).

Retries API call once on 401 after re-auth attempt.

Implemented methods for most documented HTTP API endpoints (Order, Position, Trade, Contract, Auth).

OrderPlacer Updates:

Uses APIClient instance.

Methods return more meaningful values (order ID, boolean).

Added get_order_details for polling.

Stream Enhancements (UserHubStream, DataStream):

update_token(new_token) method for manual token refresh and stream restart.

UserHubStream renamed from OrderStream.

TradingBot Enhancements:

Uses new APIClient and updated OrderPlacer.

Basic active order and position size tracking.

Handles order events from UserHubStream.

Periodic polling of active order statuses.

CLI Scripts Updated:

Use new auth.authenticate() signature.

Instantiate and use APIClient.

Standardized logging.

Other Changes:

auth.authenticate() returns (token_str, acquired_at_datetime_utc).

Various components updated to take APIClient instance.

Improved .env loading and logging in config.py.

Version 0.1.0

Initial project structure.

Core modules: auth, config, api/client (functional), api/contract_utils, api/exceptions.

Historical data: HistoricalDataUpdater, ParquetHandler.

Real-time streaming: DataStream, OrderStream (basic).

Trading utilities: Indicators, Logic, OrderHandler (simulated).

Basic CLI scripts and tests.

11. License

This project is licensed under the Apache License 2.0. See the LICENSE file.