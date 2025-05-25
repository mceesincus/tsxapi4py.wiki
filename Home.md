# tsxapipy Library Wiki

**Version:** 0.5.0 (Pydantic Integration & Stream Stability Refactor)

## Overview

`tsxapipy` is a Python library designed for interacting with the TopStep (also referred to as ProjectX in some API documentation contexts) trading API. It provides a comprehensive toolkit for developers and traders looking to:

*   Programmatically manage TopStep accounts.
*   Fetch contract information and historical market data.
*   Execute and manage orders.
*   Stream real-time market data and user-specific account/trade updates.
*   Build custom trading applications and automated strategies.

This version (0.5.0) marks a significant refactor, primarily integrating **Pydantic V2** for robust request payload construction and response parsing/validation across all core API interactions. This enhances data integrity and the developer experience when working with API data.

## Core Features

*   **Pydantic-Driven API Client (`APIClient`):**
    *   All public methods utilize Pydantic models (from `tsxapipy.api.schemas`) for:
        *   Constructing request payloads.
        *   Parsing, validating, and returning API responses as Pydantic model instances.
    *   Raises `APIResponseParsingError` on Pydantic validation failures (`pydantic.ValidationError`).
*   **Authentication & Session Management:**
    *   Flexible API Key-based authentication (`tsxapipy.auth.authenticate()`).
    *   `APIClient` manages session tokens, including automatic re-validation and re-authentication.
*   **Comprehensive REST API Coverage:**
    *   **Accounts:** Retrieve account details and lists.
    *   **Contracts:** Search for contracts by text or ID.
    *   **Historical Data:** Fetch historical bar data (OHLCV).
    *   **Order Management:** Place, modify, and cancel orders. Search order history.
    *   **Position Management:** Search open positions, close/partially close positions.
    *   **Trade History:** Retrieve records of executed trades.
*   **Real-Time Data Streaming (SignalR):**
    *   `DataStream` for Market Hub (quotes, market trades, depth).
    *   `UserHubStream` for User Hub (account updates, orders, positions, user trades).
    *   **Token Management:** Streams require an `APIClient` instance for initialization. The application is responsible for calling `stream_instance.update_token(new_api_token)` if the `APIClient`'s token is refreshed. Streams use direct WebSocket connections with the token embedded in the URL (`skip_negotiation: True`).
    *   **State Management:** Uses a shared `StreamConnectionState` enum for clear connection status tracking. `on_state_change_callback` provides string names of states.
*   **Historical Data Pipeline (`tsxapipy.historical.updater.HistoricalDataUpdater`):**
    *   Efficiently fetches, stores (in Parquet format), and updates historical bar data.
    *   Includes gap-filling logic and daily contract determination.
*   **Trading Utilities (`tsxapipy.trading.order_handler.OrderPlacer`):**
    *   Higher-level class for simplified order management, using Pydantic models internally.
*   **Configuration (`tsxapipy.config`):**
    *   Supports `.env` files for credentials and settings.
    *   Manages `LIVE`/`DEMO` environments.
    *   Warns for missing global API Key/Username (authentication will fail if not provided programmatically).
*   **Custom Exceptions (`tsxapipy.api.exceptions`):**
    *   Specific exceptions for API errors, configuration issues, and Pydantic parsing failures.
*   **Data Processing Pipeline (`tsxapipy.pipeline.DataManager`, `tsxapipy.pipeline.LiveCandleAggregator`):**
    *   `LiveCandleAggregator` aggregates trades into candles and passes `pd.Series` to its callback.
    *   `DataManager` orchestrates `APIClient`, `DataStream`, and `LiveCandleAggregator` instances (one per supported timeframe) to provide processed `pd.DataFrame` candle data, suitable for applications like charting.

## Installation

1.  **Prerequisites:**
    *   Python 3.8+
    *   Git (for cloning the repository)

2.  **Clone the Repository:**
    ```bash
    git clone <your-repository-url> tsxapipy_project
    cd tsxapipy_project
    ```

3.  **Create and Activate a Virtual Environment (Recommended):**
    ```bash
    python -m venv .venv
    # Windows PowerShell:
    .\.venv\Scripts\activate
    # macOS/Linux:
    source .venv/bin/activate
    ```

4.  **Install Dependencies:**
    The library's dependencies are listed in `requirements.txt` at the project root.
    ```bash
    pip install -r requirements.txt
    ```
    If you are developing the library itself, install it in editable mode from the project root:
    ```bash
    pip install -e .
    ```

## Configuration

The library uses a `.env` file at the project root to manage API credentials and other settings.

1.  **Create `.env` file:**
    Copy the provided `.env.example` to `.env` in the project root (e.g., `tsxapipy_project/.env`).

2.  **Edit `.env`:**
    ```dotenv
    # == Environment: "LIVE" or "DEMO" (defaults to "DEMO" if not set) ==
    TRADING_ENVIRONMENT="DEMO"

    # == Core API Credentials (Required for API Key Auth) ==
    API_KEY="YOUR_TOPSTEP_API_KEY"
    USERNAME="YOUR_TOPSTEP_USERNAME"

    # == Optional: Default values for scripts & library components ==
    # CONTRACT_ID="CON.F.US.NQ.M25" # Example
    # ACCOUNT_ID_TO_WATCH=""       # Example (set your specific account ID)

    # == Optional: Token Management Settings (defaults are usually fine) ==
    # TOKEN_EXPIRY_SAFETY_MARGIN_MINUTES="30"
    # DEFAULT_TOKEN_LIFETIME_HOURS="23.5"

    # == Optional: API URL Overrides (only if absolutely necessary) ==
    # API_BASE_URL_OVERRIDE_ENV="https://custom-gateway-api.yourdomain.com"
    # MARKET_HUB_URL_OVERRIDE_ENV="https://custom-rtc.yourdomain.com/hubs/market"
    # USER_HUB_URL_OVERRIDE_ENV="https://custom-rtc.yourdomain.com/hubs/user"
    ```
    The library (`tsxapipy.config`) will load these. `API_KEY` and `USERNAME` are essential; warnings will be issued if they are missing, and authentication will fail unless they are provided programmatically.

## Core Components & Usage

### 1. Authentication

All interactions start with authentication. `tsxapipy.auth.authenticate()` handles this and returns a token string and its acquisition time.

```python
import logging
from tsxapipy import authenticate, APIClient, ConfigurationError, AuthenticationError
from tsxapipy.api.exceptions import APIResponseParsingError # If auth response is malformed

# Basic logging setup for your application
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s [%(levelname)s]: %(message)s')
logger = logging.getLogger("MyApp")

try:
    # Credentials can be passed directly:
    # token_str, acquired_at_dt = authenticate(username="myuser", api_key="mykey")
    # Or loaded from .env by default:
    token_str, acquired_at_dt = authenticate()

    logger.info(f"Authenticated successfully. Token acquired at: {acquired_at_dt.isoformat()}")

    # Initialize APIClient with the token and acquisition time
    api_client = APIClient(initial_token=token_str, token_acquired_at=acquired_at_dt)
    logger.info("APIClient initialized.")

except ConfigurationError as e:
    logger.error(f"Configuration Error: {e}. Ensure API_KEY/USERNAME are set.")
except AuthenticationError as e:
    logger.error(f"Authentication Failed: {e}")
except APIResponseParsingError as e: # Could happen if auth response is malformed
    logger.error(f"Auth Response Parsing Error: {e}. Raw response: {e.raw_response_text}")
except Exception as e:
    logger.error(f"Unexpected error during APIClient setup: {e}", exc_info=True)

2. APIClient - Interacting with the REST API

The APIClient is the primary interface for all REST API calls. Its methods now construct Pydantic request models and return Pydantic response model instances, ensuring data validation.

# Assuming api_client is initialized as above
from tsxapipy import api_schemas, APIError # Import schemas and base APIError
from tsxapipy.api.exceptions import APIResponseParsingError # For specific parsing errors
from typing import List # For type hinting

# Example: Get Active Accounts
try:
    active_accounts: List[api_schemas.Account] = api_client.get_accounts(only_active=True)
    if active_accounts:
        for account in active_accounts:
            logger.info(f"Account ID: {account.id}, Name: {account.name}, Balance: {account.balance}")
    else:
        logger.info("No active accounts found.")
except APIResponseParsingError as e_parse:
    logger.error(f"Error parsing account response: {e_parse}. Raw data: {e_parse.raw_response_text}")
except APIError as e_api: # Catch other API errors
    logger.error(f"API Error getting accounts: {e_api}")

Key APIClient Methods (all return Pydantic models defined in tsxapipy.api.schemas):

Accounts:

get_accounts(only_active: bool = True) -> List[api_schemas.Account]

Contracts:

search_contracts(search_text: str, live: bool = False) -> List[api_schemas.Contract]

search_contract_by_id(contract_id: str) -> List[api_schemas.Contract]

Historical Data:

get_historical_bars(contract_id: Union[str, int], start_time_iso: str, end_time_iso: str, unit: int, unit_number: int, limit: int, ...) -> api_schemas.HistoricalBarsResponse
(The .bars attribute of the response is List[api_schemas.BarData])

Orders:

place_order(order_payload_model: api_schemas.OrderBase) -> api_schemas.OrderPlacementResponse

cancel_order(account_id: int, order_id: int) -> api_schemas.CancelOrderResponse

modify_order(modification_request_model: api_schemas.ModifyOrderRequest) -> api_schemas.ModifyOrderResponse

search_orders(account_id: int, start_timestamp_iso: str, ...) -> List[api_schemas.OrderDetails]

Positions:

search_open_positions(account_id: int) -> List[api_schemas.Position]

close_contract_position(account_id: int, contract_id: str) -> api_schemas.PositionManagementResponse

partial_close_contract_position(account_id: int, contract_id: str, size: int) -> api_schemas.PositionManagementResponse

Trades:

search_trades(account_id: int, start_timestamp_iso: str, ...) -> List[api_schemas.Trade]

Refer to tsxapipy/api/schemas.py for the structure of all request and response Pydantic models.

3. Real-Time Data Streams (DataStream & UserHubStream)

Both DataStream (for market data) and UserHubStream (for user-specific data) connect via SignalR.

Common Initialization & Token Management:

Both stream classes require an initialized APIClient instance in their constructor. They use this client to fetch their initial authentication token.

The token is embedded directly into the WebSocket connection URL (using skip_negotiation: True).

Application Responsibility for Token Refresh: If the APIClient's session token is refreshed (e.g., due to its internal revalidation or explicit re-authentication), the application code must propagate this new token to active stream instances by:

Obtaining the latest token: new_token = api_client.current_token

Calling your_stream_instance.update_token(new_token)
The update_token() method within the stream classes handles stopping the current connection, reconfiguring its URL with the new token, and restarting the stream.

Connection State: Both streams use tsxapipy.real_time.StreamConnectionState (an Enum) to manage their connection status. The connection_status property returns the Enum instance. The on_state_change_callback receives the string name of the Enum state (e.g., "CONNECTED", "RECONNECTING_TOKEN").

Example: DataStream (Market Data)

from tsxapipy import DataStream, StreamConnectionState # Assuming api_client is initialized

# Define callbacks
def my_market_quote_handler(quote_data: dict): # Payload is a dict
    logger.info(f"Market Quote: {quote_data}")

def my_market_state_handler(state_name: str): # state_name is e.g., "CONNECTED"
    logger.info(f"Market Stream State: {state_name}")

MARKET_CONTRACT_ID = "CON.F.US.NQ.M25" # Example

try:
    market_stream = DataStream(
        api_client=api_client,
        contract_id_to_subscribe=MARKET_CONTRACT_ID,
        on_quote_callback=my_market_quote_handler,
        on_state_change_callback=my_market_state_handler
        # on_trade_callback=..., on_depth_callback=..., on_error_callback=...
    )
    if market_stream.start():
        logger.info(f"Market stream started for {MARKET_CONTRACT_ID}. Status: {market_stream.connection_status.name}")
        # Keep alive, e.g., time.sleep(60) or run in a loop
        # In a long-running app, periodically check and call market_stream.update_token(api_client.current_token)
    else:
        logger.error(f"Failed to start market stream. Status: {market_stream.connection_status.name}")

    # time.sleep(60) # Example keep-alive
    # market_stream.stop()

except Exception as e:
    logger.error(f"Error with DataStream: {e}", exc_info=True)

Example: UserHubStream (User Data)

from tsxapipy import UserHubStream # Assuming api_client is initialized

# Define callbacks
def my_user_order_handler(order_data: dict): # Payload is a dict
    logger.info(f"User Order Update: {order_data}")

def my_user_state_handler(state_name: str):
    logger.info(f"User Stream State: {state_name}")

ACCOUNT_ID_TO_MONITOR = 12345 # Replace with your actual account ID

try:
    user_stream = UserHubStream(
        api_client=api_client,
        account_id_to_watch=ACCOUNT_ID_TO_MONITOR,
        on_order_update=my_user_order_handler,
        on_state_change_callback=my_user_state_handler
        # on_account_update=..., on_position_update=..., on_user_trade_update=..., on_error_callback=...
    )
    if user_stream.start():
        logger.info(f"User stream started for account {ACCOUNT_ID_TO_MONITOR}. Status: {user_stream.connection_status.name}")
        # Keep alive
    else:
        logger.error(f"Failed to start user stream. Status: {user_stream.connection_status.name}")

    # time.sleep(60)
    # user_stream.stop()

except Exception as e:
    logger.error(f"Error with UserHubStream: {e}", exc_info=True)

4. OrderPlacer - Simplified Order Management

tsxapipy.trading.order_handler.OrderPlacer provides a convenient way to place and manage orders. It uses the APIClient internally and works with Pydantic models for request/response.

from tsxapipy.trading import OrderPlacer # Assuming api_client and ACCOUNT_ID_TO_MONITOR initialized

try:
    order_placer = OrderPlacer(
        api_client=api_client,
        account_id=ACCOUNT_ID_TO_MONITOR,
        default_contract_id=MARKET_CONTRACT_ID # Optional default
    )

    # Example: Place a market order
    buy_order_id: Optional[int] = order_placer.place_market_order(side="BUY", size=1)
    if buy_order_id:
        logger.info(f"Market BUY order submitted, API Order ID: {buy_order_id}")
        # Further logic to track order status via UserHubStream or polling get_order_details
    else:
        logger.error("Failed to place market BUY order.")

except APIError as e:
    logger.error(f"API Error with OrderPlacer: {e}")

5. HistoricalDataUpdater - Managing Historical Data

tsxapipy.historical.updater.HistoricalDataUpdater fetches and stores historical bar data in Parquet files, handling contract rolls and gap filling.

from tsxapipy.historical import HistoricalDataUpdater # Assuming api_client initialized

SYMBOL_ROOT = "NQ"
MAIN_PARQUET_FILE = f"data/{SYMBOL_ROOT.lower()}_1min_data.parquet" # Ensure 'data' dir exists

try:
    updater = HistoricalDataUpdater(
        api_client=api_client,
        symbol_root=SYMBOL_ROOT,
        main_parquet_file=MAIN_PARQUET_FILE,
        temp_file_suffix="_update_temp",
        api_bar_unit=2, # Minute
        api_bar_unit_number=1, # 1-minute bars
        fetch_days_if_new=90
    )
    logger.info(f"Updating historical data for {SYMBOL_ROOT}...")
    updater.update_data()
    logger.info(f"Historical data update complete for {SYMBOL_ROOT}.")

except APIError as e:
    logger.error(f"API Error during historical data update: {e}")
except Exception as e:
    logger.error(f"Unexpected error during historical update: {e}", exc_info=True)

6. Data Processing Pipeline (DataManager & LiveCandleAggregator)

tsxapipy.pipeline.LiveCandleAggregator processes raw trades from DataStream into candles (as pd.Series). tsxapipy.pipeline.DataManager orchestrates this, along with APIClient and DataStream, to provide multiple timeframes of candle data (as pd.DataFrame) suitable for applications.

from tsxapipy.pipeline import DataManager # Assuming api_client initialized if using load_initial_history

# DataManager handles APIClient, DataStream, and LiveCandleAggregators internally
# when initialized with a contract_id.

# For application use (e.g., a charting app):
# 1. Initialize DataManager:
#    my_data_manager = DataManager()
#    my_data_manager.initialize_components(contract_id="CON.F.US.NQ.M25")

# 2. Load initial history (optional, but good for charting):
#    my_data_manager.load_initial_history(num_candles_to_load=200)

# 3. Start streaming:
#    my_data_manager.start_streaming()

# 4. Get data for a specific timeframe (e.g., 5-minute candles = 300 seconds):
#    candles_df_5min = my_data_manager.get_chart_data(timeframe_seconds=300)
#    if not candles_df_5min.empty:
#        logger.info(f"5-min Candles (latest 2):\n{candles_df_5min.tail(2)}")

# 5. Periodically update stream token:
#    my_data_manager.update_stream_token_if_needed()

# 6. Stop streaming when done:
#    my_data_manager.stop_streaming()

Pydantic Schemas (tsxapipy.api.schemas)

All API request and response data structures are defined as Pydantic models in tsxapipy.api.schemas. This ensures type safety and clear data contracts.

Key models include:

api_schemas.AuthLoginKeyRequest, api_schemas.AuthResponse

api_schemas.Account, api_schemas.AccountSearchResponse

api_schemas.Contract, api_schemas.ContractSearchResponse

api_schemas.BarData, api_schemas.HistoricalBarsResponse

api_schemas.OrderBase (and specific request types like PlaceMarketOrderRequest, PlaceLimitOrderRequest)

api_schemas.OrderPlacementResponse, api_schemas.OrderDetails, api_schemas.OrderSearchResponse

api_schemas.Position, api_schemas.SearchOpenPositionsResponse

api_schemas.Trade, api_schemas.TradeSearchResponse

Consult tsxapipy/api/schemas.py for the complete list and detailed field definitions.

Error Handling

The library defines a hierarchy of custom exceptions in tsxapipy.api.exceptions. Key exceptions include:

LibraryError: Base for all library-specific errors.

ConfigurationError: For issues with .env or setup.

APIError: Base for errors related to API interactions.

AuthenticationError: For login/token issues.

APITimeoutError: For request timeouts.

APIHttpError: For HTTP status code errors (4xx, 5xx).

APIResponseError: For API success=false responses with error codes/messages.

APIResponseParsingError: Raised when API response fails Pydantic validation.

Specific mapped errors like ContractNotFoundError, InvalidParameterError, OrderNotFoundError, MarketClosedError.

Always wrap tsxapipy calls in try...except blocks:

try:
    # ... tsxapipy calls ...
    accounts = api_client.get_accounts()
except APIResponseParsingError as e_parse:
    logger.error(f"Failed to parse API response: {e_parse}. Raw: {e_parse.raw_response_text}")
except APIError as e_api:
    logger.error(f"An API error occurred: {e_api}")
except ConfigurationError as e_conf:
    logger.error(f"Configuration issue: {e_conf}")
except LibraryError as e_lib: # Catch other library-specific errors
    logger.error(f"A library error occurred: {e_lib}")
except Exception as e_general:
    logger.error(f"An unexpected error occurred: {e_general}", exc_info=True)

Key Known Points / TODOs (v0.5.0)

The following are areas identified for further review or verification:

API_NUMERIC_ID_FIELD_HYPOTHESIS: The instrument_id field in api.schemas.Contract (corresponds to instrumentId from API contract search) is hypothesized to be the numeric ID suitable for history API calls. This needs live API verification across various futures contracts (e.g., NQ, ES, CL, GC) to confirm its consistent presence, integer type, and validity for /api/History/retrieveBars. The robustness of tsxapipy.api.contract_utils.get_futures_contract_details depends on this.

OrderBase.linked_order_id Alias: The Pydantic alias linkedOrderld (lowercase 'L' in "ld") for the linked_order_id field in api.schemas.OrderBase seems like a potential typo. It should be verified against the API documentation for the exact casing of the field expected by the API. If the API indeed expects linkedOrderld, the alias is correct but the API field name is unusual.

Pydantic Model Refinements: A thorough review of Optional fields and Any type hints in api.schemas.py is recommended.

Determine if fields marked Optional are truly optional from the API or only in specific request contexts.

Refine Any type hints (e.g., errorCode in api.schemas.BaseResponseModel) to more specific types like Union[str, int, None] if possible.

Command-Line Interface (CLI) Scripts & Examples

The scripts/ directory (at the project root) contains several ready-to-run CLI applications demonstrating library usage:

dump_accounts_cli.py: Fetches and displays account details.

fetch_historical_cli.py: Downloads historical bar data.

market_data_tester_cli.py: Connects to Market Hub for live data.

order_watcher_cli.py (or user_data_tester_cli.py): Connects to User Hub for user events.

trading_bot_cli.py: An example trading bot.

The examples/ directory (under src/) contains focused code snippets for specific functionalities (e.g., 01_authenticate_and_get_accounts.py, 11_handling_api_exceptions.py). These are excellent for understanding individual components. All examples have been updated for v0.5.0 Pydantic changes.

Development & Testing

Tests: Located in the tests/ directory.

Running Tests: From the project root, use pytest:

pytest

Linters/Formatters: flake8 and black are recommended. mypy for type checking.

Troubleshooting (Brief)

Configuration Issues: Most common issue. Double-check .env file for correct API_KEY, USERNAME, and TRADING_ENVIRONMENT. Ensure the .env file is at the project root where tsxapipy.config expects to find it.

Authentication Failures: Verify credentials. Check for AuthenticationError.

API Errors: Check logs for specific APIError subclasses or messages. APIResponseParsingError often means the API returned data in an unexpected format; inspect the raw_response_text attribute of the exception.

Network Issues: Ensure connectivity to TopStep API/Hub URLs.

Logging: Enable DEBUG logging for more detailed output if troubleshooting.

Contributing

Contributions are welcome! Please refer to CONTRIBUTING.md (if available) or open an issue to discuss your ideas. General guidelines:

Fork the repository.

Create a feature or bugfix branch.

Write clean, PEP 8 compliant code with docstrings and type hints.

Add unit tests for new functionality or bug fixes. Ensure all tests pass.

Update this Wiki or other documentation if your changes affect usage.

Format code with black and lint with flake8.

Submit a Pull Request with a clear description of your changes.

License

This project is licensed under the Apache License 2.0. A copy of the license can be found in the LICENSE file in the root directory of this source tree.

