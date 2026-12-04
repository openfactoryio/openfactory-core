
import requests
from openfactory.exceptions import OFANATSDiscoveryException


def get_nats_cluster_url(asset_uuid: str, asset_router_url: str) -> str:
    """
    Fetch the NATS URL for a given asset UUID.

    Args:
        asset_uuid (str): The asset UUID.
        asset_router_url (str): Asset Router URL.

    Returns:
        str: The NATS URL of the asset.

    Raises:
        OFANATSDiscoveryException: If NATS cluster discovery fails.
    """
    url = f"{asset_router_url.rstrip('/')}/asset/{asset_uuid}"
    context = (
        f"Failed to discover NATS cluster for asset '{asset_uuid}' "
        f"via Asset Router '{asset_router_url}'."
    )

    try:
        response = requests.get(url, timeout=5)
        response.raise_for_status()

    except requests.exceptions.Timeout as e:
        raise OFANATSDiscoveryException(
            f"{context} Request timed out. "
            "Check Asset Router availability."
        ) from e

    except requests.exceptions.ConnectionError as e:
        raise OFANATSDiscoveryException(
            f"{context} Could not connect to Asset Router. "
            "Check ASSET_ROUTER_URL and Asset Router availability."
        ) from e

    except requests.exceptions.HTTPError as e:
        raise OFANATSDiscoveryException(
            f"{context} HTTP {response.status_code} {response.reason}. "
            f"Response: {response.text[:500]}. "
            "Check Asset Router service logs."
        ) from e

    except requests.exceptions.RequestException as e:
        raise OFANATSDiscoveryException(
            f"{context} HTTP request failed: {e}"
        ) from e

    try:
        data = response.json()
    except ValueError as e:
        raise OFANATSDiscoveryException(
            f"{context} Asset Router returned invalid JSON."
        ) from e

    if not isinstance(data, dict):
        raise OFANATSDiscoveryException(
            f"{context} Expected a JSON object from Asset Router."
        )

    nats_url = data.get("nats_url")

    if not isinstance(nats_url, str) or not nats_url.strip():
        raise OFANATSDiscoveryException(
            f"{context} Missing or invalid 'nats_url' in Asset Router response."
        )

    return nats_url
