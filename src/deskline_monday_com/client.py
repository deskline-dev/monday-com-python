"""Sync Deskline Monday.com client.

Zero runtime dependencies: the client uses ``urllib.request`` from
the standard library.

A transport is any callable with this shape::

    transport(method, url, headers, body_bytes, timeout_seconds)
        -> (status, response_headers, response_body_bytes)

Response header names may use any case. A transport raises an
exception for network-level failures; HTTP error statuses are
returned, not raised.
"""

from __future__ import annotations

import json
import os
import random
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from email.utils import parsedate_to_datetime
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

from .errors import APIConnectionError, APIConnectionTimeoutError, DesklineError

__version__ = "0.1.0"

SERVICE_ID = "monday-com"
CATEGORY = "crm"

RESOURCES = [
    {
        "resource": "accounts",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "activities",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "companies",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "contacts",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "custom-object-schemas",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "custom-objects",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "deals",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "leads",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "lists",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "notes",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "opportunities",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "pipelines",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "users",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    },
    {
        "resource": "items",
        "operations": [
            "list",
            "get",
            "create",
            "update",
            "void",
            "delete",
            "batch"
        ]
    }
]

_RETRYABLE_STATUSES = (429, 502, 503, 504)
_DEFAULT_BASE_URL = "https://deskline.dev"

Transport = Callable[
    [str, str, Dict[str, str], Optional[bytes], float],
    Tuple[int, Mapping[str, str], bytes],
]


def _urllib_transport(method, url, headers, body, timeout):
    request = urllib.request.Request(url, data=body, method=method)
    for key, value in headers.items():
        request.add_header(key, value)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, dict(response.headers.items()), response.read()
    except urllib.error.HTTPError as err:
        return err.code, dict(err.headers.items()) if err.headers else {}, err.read()


def _header(headers: Mapping[str, str], name: str) -> Optional[str]:
    for key, value in headers.items():
        if key.lower() == name.lower():
            return value
    return None


def _parse(status, headers, raw):
    parsed: Any = {}
    if raw:
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            parsed = {}
    if 200 <= status < 300:
        return parsed
    raise DesklineError(status, parsed, _header(headers, "x-request-id"))


class _Base:
    def __init__(self, api_key=None, base_url=None, timeout_seconds=60.0,
                 max_retries=2, retry_base_seconds=0.25, transport=None,
                 sleep=time.sleep):
        self.api_key = api_key if api_key is not None else os.environ.get("DESKLINE_API_KEY")
        if not self.api_key:
            raise ValueError(
                "A Deskline API key is required: pass api_key or set DESKLINE_API_KEY.")
        self.base_url = (base_url or os.environ.get("DESKLINE_BASE_URL")
                         or _DEFAULT_BASE_URL).rstrip("/")
        self.timeout_seconds = float(timeout_seconds)
        self.max_retries = int(max_retries)
        self.retry_base_seconds = float(retry_base_seconds)
        self.transport = transport or _urllib_transport
        self.sleep = sleep

    def _headers(self, extra=None):
        headers = {
            "authorization": "Bearer " + self.api_key,
            "content-type": "application/json",
            "accept": "application/json",
            "user-agent": "deskline-monday-com-python/" + __version__,
        }
        if extra:
            headers.update(extra)
        return headers

    def _backoff(self, attempt, headers):
        retry_after = _header(headers, "retry-after") if headers else None
        if retry_after:
            try:
                return min(max(float(retry_after), 0.0), 30.0)
            except ValueError:
                try:
                    when = parsedate_to_datetime(retry_after)
                    return min(max(when.timestamp() - time.time(), 0.0), 30.0)
                except (TypeError, ValueError):
                    pass
        return self.retry_base_seconds * (2 ** attempt) + random.random() * self.retry_base_seconds

    def _dispatch_body(self, resource, operation, consumer_id=None,
                       company_id=None, record=None, record_id=None,
                       limit=None, cursor=None, scopes=None, extra=None):
        body: Dict[str, Any] = {
            "serviceId": SERVICE_ID,
            "category": CATEGORY,
            "resource": resource,
            "operation": operation,
            "scopes": scopes or [
                resource + ":read", resource + ":write", resource + ":delete"],
        }
        if consumer_id:
            body["consumerId"] = consumer_id
        if company_id:
            body["companyId"] = company_id
        if record is not None:
            body["record"] = record
        if record_id is not None:
            body["id"] = record_id
        if limit is not None:
            body["limit"] = limit
        if cursor is not None:
            body["cursor"] = cursor
        if extra:
            body.update(extra)
        return body

    def _dispatch_headers(self, consumer_id=None):
        headers = {"x-deskline-service-id": SERVICE_ID}
        if consumer_id:
            headers["x-deskline-consumer-id"] = consumer_id
        return headers


class DesklineMondayComClient(_Base):
    """Deskline client for Monday.com. Server-side only: the API key
    is a secret, so never ship it in a browser or a mobile app."""

    def _client_call(self, _kind, body, consumer_id=None):
        return self.dispatch_raw(body, consumer_id=consumer_id)

    def request(self, method, path, body=None, extra_headers=None,
                idempotency_key=None):
        """Generic request helper for any documented operation."""
        headers = self._headers(extra_headers)
        safe = method.upper() == "GET"
        if method.upper() != "GET":
            if isinstance(idempotency_key, str) and idempotency_key:
                headers["idempotency-key"] = idempotency_key
                safe = True
            elif idempotency_key is not False:
                headers["idempotency-key"] = str(uuid.uuid4())
                safe = True
        payload = None if body is None else json.dumps(body).encode("utf-8")
        last_error: Optional[Exception] = None
        for attempt in range(self.max_retries + 1):
            try:
                status, resp_headers, raw = self.transport(
                    method.upper(), self.base_url + path, headers, payload,
                    self.timeout_seconds)
            except Exception as err:  # network-level failure
                last_error = APIConnectionError("Deskline request did not complete.")
                last_error.__cause__ = err
                if not safe or attempt == self.max_retries:
                    raise last_error
                self.sleep(self._backoff(attempt, None))
                continue
            try:
                return _parse(status, resp_headers, raw)
            except DesklineError as err:
                last_error = err
                if not safe or status not in _RETRYABLE_STATUSES or attempt == self.max_retries:
                    raise
                self.sleep(self._backoff(attempt, resp_headers))
        raise last_error if last_error else RuntimeError("Request failed.")

    def health(self):
        """Service health."""
        return self.request("GET", "/health")

    def dispatch(self, resource, operation, consumer_id=None, **fields):
        """One unified dispatch call for Monday.com."""
        body = self._dispatch_body(resource, operation, consumer_id=consumer_id,
                                   **fields)
        return self.dispatch_raw(body, consumer_id=consumer_id)

    def dispatch_raw(self, body, consumer_id=None):
        return self.request("POST", "/v1/platform/dispatch", body,
                            extra_headers=self._dispatch_headers(consumer_id))

    def for_consumer(self, consumer_id):
        """Bind the client to one end user so calls stay scoped."""
        return BoundMondayComConsumer(self, consumer_id)

    # Hosted connect and webhooks, shared by every Deskline connector.

    def list_end_users(self):
        return self.request("GET", "/v1/end-users")

    def create_end_user(self, input_data):
        return self.request("POST", "/v1/end-users", dict(input_data))

    def get_end_user(self, end_user_id):
        return self.request("GET", "/v1/end-users/" + urllib.parse.quote(str(end_user_id), safe=""))

    def create_auth_session(self, input_data):
        return self.request("POST", "/v1/auth-sessions", dict(input_data))

    def list_webhook_endpoints(self):
        return self.request("GET", "/v1/webhook-endpoints")

    def create_webhook_endpoint(self, input_data):
        return self.request("POST", "/v1/webhook-endpoints", dict(input_data))

    def list_accounts(self, consumer_id=None, limit=None, cursor=None):
        """List one page of accounts records."""
        return self._client_call("dispatch", self._dispatch_body(
            "accounts", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_accounts(self, consumer_id=None, limit=None):
        """Fetch every accounts record, following cursors."""
        return list(self.iterate_accounts(consumer_id=consumer_id, limit=limit))

    def iterate_accounts(self, consumer_id=None, limit=None):
        """Yield every accounts record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_accounts(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_accounts(self, record_id, consumer_id=None):
        """Get one accounts record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "accounts", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_accounts(self, record, consumer_id=None):
        """Create a accounts record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "accounts", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_accounts(self, record_id, record, consumer_id=None):
        """Update a accounts record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "accounts", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_accounts(self, record_id, consumer_id=None):
        """Void a accounts record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "accounts", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_accounts(self, record_id, consumer_id=None):
        """Delete a accounts record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "accounts", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_accounts(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many accounts records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "accounts", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_activities(self, consumer_id=None, limit=None, cursor=None):
        """List one page of activities records."""
        return self._client_call("dispatch", self._dispatch_body(
            "activities", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_activities(self, consumer_id=None, limit=None):
        """Fetch every activities record, following cursors."""
        return list(self.iterate_activities(consumer_id=consumer_id, limit=limit))

    def iterate_activities(self, consumer_id=None, limit=None):
        """Yield every activities record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_activities(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_activities(self, record_id, consumer_id=None):
        """Get one activities record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "activities", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_activities(self, record, consumer_id=None):
        """Create a activities record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "activities", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_activities(self, record_id, record, consumer_id=None):
        """Update a activities record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "activities", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_activities(self, record_id, consumer_id=None):
        """Void a activities record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "activities", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_activities(self, record_id, consumer_id=None):
        """Delete a activities record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "activities", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_activities(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many activities records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "activities", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_companies(self, consumer_id=None, limit=None, cursor=None):
        """List one page of companies records."""
        return self._client_call("dispatch", self._dispatch_body(
            "companies", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_companies(self, consumer_id=None, limit=None):
        """Fetch every companies record, following cursors."""
        return list(self.iterate_companies(consumer_id=consumer_id, limit=limit))

    def iterate_companies(self, consumer_id=None, limit=None):
        """Yield every companies record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_companies(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_companies(self, record_id, consumer_id=None):
        """Get one companies record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "companies", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_companies(self, record, consumer_id=None):
        """Create a companies record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "companies", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_companies(self, record_id, record, consumer_id=None):
        """Update a companies record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "companies", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_companies(self, record_id, consumer_id=None):
        """Void a companies record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "companies", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_companies(self, record_id, consumer_id=None):
        """Delete a companies record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "companies", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_companies(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many companies records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "companies", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_contacts(self, consumer_id=None, limit=None, cursor=None):
        """List one page of contacts records."""
        return self._client_call("dispatch", self._dispatch_body(
            "contacts", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_contacts(self, consumer_id=None, limit=None):
        """Fetch every contacts record, following cursors."""
        return list(self.iterate_contacts(consumer_id=consumer_id, limit=limit))

    def iterate_contacts(self, consumer_id=None, limit=None):
        """Yield every contacts record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_contacts(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_contacts(self, record_id, consumer_id=None):
        """Get one contacts record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "contacts", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_contacts(self, record, consumer_id=None):
        """Create a contacts record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "contacts", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_contacts(self, record_id, record, consumer_id=None):
        """Update a contacts record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "contacts", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_contacts(self, record_id, consumer_id=None):
        """Void a contacts record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "contacts", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_contacts(self, record_id, consumer_id=None):
        """Delete a contacts record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "contacts", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_contacts(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many contacts records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "contacts", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_custom_object_schemas(self, consumer_id=None, limit=None, cursor=None):
        """List one page of custom-object-schemas records."""
        return self._client_call("dispatch", self._dispatch_body(
            "custom-object-schemas", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_custom_object_schemas(self, consumer_id=None, limit=None):
        """Fetch every custom-object-schemas record, following cursors."""
        return list(self.iterate_custom_object_schemas(consumer_id=consumer_id, limit=limit))

    def iterate_custom_object_schemas(self, consumer_id=None, limit=None):
        """Yield every custom-object-schemas record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_custom_object_schemas(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_custom_object_schemas(self, record_id, consumer_id=None):
        """Get one custom-object-schemas record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "custom-object-schemas", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_custom_object_schemas(self, record, consumer_id=None):
        """Create a custom-object-schemas record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "custom-object-schemas", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_custom_object_schemas(self, record_id, record, consumer_id=None):
        """Update a custom-object-schemas record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "custom-object-schemas", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_custom_object_schemas(self, record_id, consumer_id=None):
        """Void a custom-object-schemas record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "custom-object-schemas", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_custom_object_schemas(self, record_id, consumer_id=None):
        """Delete a custom-object-schemas record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "custom-object-schemas", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_custom_object_schemas(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many custom-object-schemas records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "custom-object-schemas", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_custom_objects(self, consumer_id=None, limit=None, cursor=None):
        """List one page of custom-objects records."""
        return self._client_call("dispatch", self._dispatch_body(
            "custom-objects", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_custom_objects(self, consumer_id=None, limit=None):
        """Fetch every custom-objects record, following cursors."""
        return list(self.iterate_custom_objects(consumer_id=consumer_id, limit=limit))

    def iterate_custom_objects(self, consumer_id=None, limit=None):
        """Yield every custom-objects record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_custom_objects(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_custom_objects(self, record_id, consumer_id=None):
        """Get one custom-objects record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "custom-objects", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_custom_objects(self, record, consumer_id=None):
        """Create a custom-objects record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "custom-objects", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_custom_objects(self, record_id, record, consumer_id=None):
        """Update a custom-objects record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "custom-objects", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_custom_objects(self, record_id, consumer_id=None):
        """Void a custom-objects record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "custom-objects", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_custom_objects(self, record_id, consumer_id=None):
        """Delete a custom-objects record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "custom-objects", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_custom_objects(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many custom-objects records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "custom-objects", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_deals(self, consumer_id=None, limit=None, cursor=None):
        """List one page of deals records."""
        return self._client_call("dispatch", self._dispatch_body(
            "deals", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_deals(self, consumer_id=None, limit=None):
        """Fetch every deals record, following cursors."""
        return list(self.iterate_deals(consumer_id=consumer_id, limit=limit))

    def iterate_deals(self, consumer_id=None, limit=None):
        """Yield every deals record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_deals(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_deals(self, record_id, consumer_id=None):
        """Get one deals record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "deals", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_deals(self, record, consumer_id=None):
        """Create a deals record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "deals", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_deals(self, record_id, record, consumer_id=None):
        """Update a deals record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "deals", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_deals(self, record_id, consumer_id=None):
        """Void a deals record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "deals", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_deals(self, record_id, consumer_id=None):
        """Delete a deals record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "deals", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_deals(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many deals records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "deals", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_leads(self, consumer_id=None, limit=None, cursor=None):
        """List one page of leads records."""
        return self._client_call("dispatch", self._dispatch_body(
            "leads", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_leads(self, consumer_id=None, limit=None):
        """Fetch every leads record, following cursors."""
        return list(self.iterate_leads(consumer_id=consumer_id, limit=limit))

    def iterate_leads(self, consumer_id=None, limit=None):
        """Yield every leads record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_leads(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_leads(self, record_id, consumer_id=None):
        """Get one leads record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "leads", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_leads(self, record, consumer_id=None):
        """Create a leads record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "leads", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_leads(self, record_id, record, consumer_id=None):
        """Update a leads record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "leads", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_leads(self, record_id, consumer_id=None):
        """Void a leads record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "leads", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_leads(self, record_id, consumer_id=None):
        """Delete a leads record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "leads", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_leads(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many leads records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "leads", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_lists(self, consumer_id=None, limit=None, cursor=None):
        """List one page of lists records."""
        return self._client_call("dispatch", self._dispatch_body(
            "lists", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_lists(self, consumer_id=None, limit=None):
        """Fetch every lists record, following cursors."""
        return list(self.iterate_lists(consumer_id=consumer_id, limit=limit))

    def iterate_lists(self, consumer_id=None, limit=None):
        """Yield every lists record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_lists(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_lists(self, record_id, consumer_id=None):
        """Get one lists record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "lists", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_lists(self, record, consumer_id=None):
        """Create a lists record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "lists", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_lists(self, record_id, record, consumer_id=None):
        """Update a lists record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "lists", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_lists(self, record_id, consumer_id=None):
        """Void a lists record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "lists", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_lists(self, record_id, consumer_id=None):
        """Delete a lists record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "lists", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_lists(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many lists records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "lists", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_notes(self, consumer_id=None, limit=None, cursor=None):
        """List one page of notes records."""
        return self._client_call("dispatch", self._dispatch_body(
            "notes", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_notes(self, consumer_id=None, limit=None):
        """Fetch every notes record, following cursors."""
        return list(self.iterate_notes(consumer_id=consumer_id, limit=limit))

    def iterate_notes(self, consumer_id=None, limit=None):
        """Yield every notes record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_notes(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_notes(self, record_id, consumer_id=None):
        """Get one notes record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "notes", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_notes(self, record, consumer_id=None):
        """Create a notes record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "notes", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_notes(self, record_id, record, consumer_id=None):
        """Update a notes record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "notes", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_notes(self, record_id, consumer_id=None):
        """Void a notes record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "notes", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_notes(self, record_id, consumer_id=None):
        """Delete a notes record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "notes", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_notes(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many notes records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "notes", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_opportunities(self, consumer_id=None, limit=None, cursor=None):
        """List one page of opportunities records."""
        return self._client_call("dispatch", self._dispatch_body(
            "opportunities", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_opportunities(self, consumer_id=None, limit=None):
        """Fetch every opportunities record, following cursors."""
        return list(self.iterate_opportunities(consumer_id=consumer_id, limit=limit))

    def iterate_opportunities(self, consumer_id=None, limit=None):
        """Yield every opportunities record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_opportunities(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_opportunities(self, record_id, consumer_id=None):
        """Get one opportunities record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "opportunities", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_opportunities(self, record, consumer_id=None):
        """Create a opportunities record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "opportunities", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_opportunities(self, record_id, record, consumer_id=None):
        """Update a opportunities record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "opportunities", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_opportunities(self, record_id, consumer_id=None):
        """Void a opportunities record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "opportunities", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_opportunities(self, record_id, consumer_id=None):
        """Delete a opportunities record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "opportunities", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_opportunities(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many opportunities records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "opportunities", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_pipelines(self, consumer_id=None, limit=None, cursor=None):
        """List one page of pipelines records."""
        return self._client_call("dispatch", self._dispatch_body(
            "pipelines", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_pipelines(self, consumer_id=None, limit=None):
        """Fetch every pipelines record, following cursors."""
        return list(self.iterate_pipelines(consumer_id=consumer_id, limit=limit))

    def iterate_pipelines(self, consumer_id=None, limit=None):
        """Yield every pipelines record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_pipelines(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_pipelines(self, record_id, consumer_id=None):
        """Get one pipelines record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "pipelines", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_pipelines(self, record, consumer_id=None):
        """Create a pipelines record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "pipelines", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_pipelines(self, record_id, record, consumer_id=None):
        """Update a pipelines record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "pipelines", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_pipelines(self, record_id, consumer_id=None):
        """Void a pipelines record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "pipelines", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_pipelines(self, record_id, consumer_id=None):
        """Delete a pipelines record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "pipelines", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_pipelines(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many pipelines records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "pipelines", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_users(self, consumer_id=None, limit=None, cursor=None):
        """List one page of users records."""
        return self._client_call("dispatch", self._dispatch_body(
            "users", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_users(self, consumer_id=None, limit=None):
        """Fetch every users record, following cursors."""
        return list(self.iterate_users(consumer_id=consumer_id, limit=limit))

    def iterate_users(self, consumer_id=None, limit=None):
        """Yield every users record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_users(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_users(self, record_id, consumer_id=None):
        """Get one users record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "users", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_users(self, record, consumer_id=None):
        """Create a users record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "users", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_users(self, record_id, record, consumer_id=None):
        """Update a users record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "users", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_users(self, record_id, consumer_id=None):
        """Void a users record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "users", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_users(self, record_id, consumer_id=None):
        """Delete a users record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "users", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_users(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many users records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "users", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)

    def list_items(self, consumer_id=None, limit=None, cursor=None):
        """List one page of items records."""
        return self._client_call("dispatch", self._dispatch_body(
            "items", "list", consumer_id=consumer_id, limit=limit, cursor=cursor),
            consumer_id=consumer_id)

    def list_all_items(self, consumer_id=None, limit=None):
        """Fetch every items record, following cursors."""
        return list(self.iterate_items(consumer_id=consumer_id, limit=limit))

    def iterate_items(self, consumer_id=None, limit=None):
        """Yield every items record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_items(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_items(self, record_id, consumer_id=None):
        """Get one items record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "items", "get", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def create_items(self, record, consumer_id=None):
        """Create a items record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._dispatch_body(
            "items", "create", consumer_id=consumer_id, record=record),
            consumer_id=consumer_id)

    def update_items(self, record_id, record, consumer_id=None):
        """Update a items record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "items", "update", consumer_id=consumer_id, record=record,
            record_id=record_id), consumer_id=consumer_id)

    def void_items(self, record_id, consumer_id=None):
        """Void a items record by ID."""
        return self._client_call("dispatch", self._dispatch_body(
            "items", "void", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def delete_items(self, record_id, consumer_id=None):
        """Delete a items record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._dispatch_body(
            "items", "delete", consumer_id=consumer_id, record_id=record_id),
            consumer_id=consumer_id)

    def batch_items(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many items records in a single dispatch."""
        return self._client_call("dispatch", self._dispatch_body(
            "items", "batch", consumer_id=consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=consumer_id)


class BoundMondayComConsumer:
    """A Monday.com client bound to one end user (consumer)."""

    def __init__(self, client, consumer_id):
        self._client = client
        self._consumer_id = consumer_id

    def _client_call(self, _kind, body, consumer_id=None):
        return self._client.dispatch_raw(body, consumer_id=self._consumer_id)

    def dispatch(self, resource, operation, **fields):
        return self._client.dispatch(resource, operation,
                                     consumer_id=self._consumer_id, **fields)

    def list_accounts(self, limit=None, cursor=None):
        """List one page of accounts records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "accounts", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_accounts(self, limit=None):
        """Fetch every accounts record, following cursors."""
        return list(self.iterate_accounts(limit=limit))

    def iterate_accounts(self, limit=None):
        """Yield every accounts record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_accounts(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_accounts(self, record_id):
        """Get one accounts record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "accounts", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_accounts(self, record):
        """Create a accounts record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "accounts", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_accounts(self, record_id, record):
        """Update a accounts record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "accounts", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_accounts(self, record_id):
        """Void a accounts record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "accounts", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_accounts(self, record_id):
        """Delete a accounts record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "accounts", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_accounts(self, records, item_operation="create"):
        """Run one operation over many accounts records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "accounts", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_activities(self, limit=None, cursor=None):
        """List one page of activities records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "activities", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_activities(self, limit=None):
        """Fetch every activities record, following cursors."""
        return list(self.iterate_activities(limit=limit))

    def iterate_activities(self, limit=None):
        """Yield every activities record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_activities(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_activities(self, record_id):
        """Get one activities record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "activities", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_activities(self, record):
        """Create a activities record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "activities", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_activities(self, record_id, record):
        """Update a activities record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "activities", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_activities(self, record_id):
        """Void a activities record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "activities", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_activities(self, record_id):
        """Delete a activities record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "activities", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_activities(self, records, item_operation="create"):
        """Run one operation over many activities records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "activities", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_companies(self, limit=None, cursor=None):
        """List one page of companies records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "companies", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_companies(self, limit=None):
        """Fetch every companies record, following cursors."""
        return list(self.iterate_companies(limit=limit))

    def iterate_companies(self, limit=None):
        """Yield every companies record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_companies(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_companies(self, record_id):
        """Get one companies record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "companies", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_companies(self, record):
        """Create a companies record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "companies", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_companies(self, record_id, record):
        """Update a companies record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "companies", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_companies(self, record_id):
        """Void a companies record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "companies", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_companies(self, record_id):
        """Delete a companies record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "companies", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_companies(self, records, item_operation="create"):
        """Run one operation over many companies records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "companies", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_contacts(self, limit=None, cursor=None):
        """List one page of contacts records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "contacts", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_contacts(self, limit=None):
        """Fetch every contacts record, following cursors."""
        return list(self.iterate_contacts(limit=limit))

    def iterate_contacts(self, limit=None):
        """Yield every contacts record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_contacts(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_contacts(self, record_id):
        """Get one contacts record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "contacts", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_contacts(self, record):
        """Create a contacts record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "contacts", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_contacts(self, record_id, record):
        """Update a contacts record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "contacts", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_contacts(self, record_id):
        """Void a contacts record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "contacts", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_contacts(self, record_id):
        """Delete a contacts record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "contacts", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_contacts(self, records, item_operation="create"):
        """Run one operation over many contacts records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "contacts", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_custom_object_schemas(self, limit=None, cursor=None):
        """List one page of custom-object-schemas records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "custom-object-schemas", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_custom_object_schemas(self, limit=None):
        """Fetch every custom-object-schemas record, following cursors."""
        return list(self.iterate_custom_object_schemas(limit=limit))

    def iterate_custom_object_schemas(self, limit=None):
        """Yield every custom-object-schemas record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_custom_object_schemas(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_custom_object_schemas(self, record_id):
        """Get one custom-object-schemas record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "custom-object-schemas", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_custom_object_schemas(self, record):
        """Create a custom-object-schemas record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "custom-object-schemas", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_custom_object_schemas(self, record_id, record):
        """Update a custom-object-schemas record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "custom-object-schemas", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_custom_object_schemas(self, record_id):
        """Void a custom-object-schemas record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "custom-object-schemas", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_custom_object_schemas(self, record_id):
        """Delete a custom-object-schemas record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "custom-object-schemas", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_custom_object_schemas(self, records, item_operation="create"):
        """Run one operation over many custom-object-schemas records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "custom-object-schemas", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_custom_objects(self, limit=None, cursor=None):
        """List one page of custom-objects records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "custom-objects", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_custom_objects(self, limit=None):
        """Fetch every custom-objects record, following cursors."""
        return list(self.iterate_custom_objects(limit=limit))

    def iterate_custom_objects(self, limit=None):
        """Yield every custom-objects record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_custom_objects(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_custom_objects(self, record_id):
        """Get one custom-objects record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "custom-objects", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_custom_objects(self, record):
        """Create a custom-objects record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "custom-objects", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_custom_objects(self, record_id, record):
        """Update a custom-objects record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "custom-objects", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_custom_objects(self, record_id):
        """Void a custom-objects record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "custom-objects", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_custom_objects(self, record_id):
        """Delete a custom-objects record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "custom-objects", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_custom_objects(self, records, item_operation="create"):
        """Run one operation over many custom-objects records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "custom-objects", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_deals(self, limit=None, cursor=None):
        """List one page of deals records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "deals", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_deals(self, limit=None):
        """Fetch every deals record, following cursors."""
        return list(self.iterate_deals(limit=limit))

    def iterate_deals(self, limit=None):
        """Yield every deals record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_deals(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_deals(self, record_id):
        """Get one deals record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "deals", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_deals(self, record):
        """Create a deals record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "deals", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_deals(self, record_id, record):
        """Update a deals record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "deals", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_deals(self, record_id):
        """Void a deals record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "deals", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_deals(self, record_id):
        """Delete a deals record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "deals", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_deals(self, records, item_operation="create"):
        """Run one operation over many deals records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "deals", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_leads(self, limit=None, cursor=None):
        """List one page of leads records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "leads", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_leads(self, limit=None):
        """Fetch every leads record, following cursors."""
        return list(self.iterate_leads(limit=limit))

    def iterate_leads(self, limit=None):
        """Yield every leads record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_leads(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_leads(self, record_id):
        """Get one leads record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "leads", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_leads(self, record):
        """Create a leads record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "leads", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_leads(self, record_id, record):
        """Update a leads record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "leads", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_leads(self, record_id):
        """Void a leads record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "leads", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_leads(self, record_id):
        """Delete a leads record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "leads", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_leads(self, records, item_operation="create"):
        """Run one operation over many leads records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "leads", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_lists(self, limit=None, cursor=None):
        """List one page of lists records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "lists", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_lists(self, limit=None):
        """Fetch every lists record, following cursors."""
        return list(self.iterate_lists(limit=limit))

    def iterate_lists(self, limit=None):
        """Yield every lists record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_lists(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_lists(self, record_id):
        """Get one lists record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "lists", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_lists(self, record):
        """Create a lists record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "lists", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_lists(self, record_id, record):
        """Update a lists record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "lists", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_lists(self, record_id):
        """Void a lists record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "lists", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_lists(self, record_id):
        """Delete a lists record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "lists", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_lists(self, records, item_operation="create"):
        """Run one operation over many lists records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "lists", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_notes(self, limit=None, cursor=None):
        """List one page of notes records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "notes", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_notes(self, limit=None):
        """Fetch every notes record, following cursors."""
        return list(self.iterate_notes(limit=limit))

    def iterate_notes(self, limit=None):
        """Yield every notes record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_notes(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_notes(self, record_id):
        """Get one notes record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "notes", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_notes(self, record):
        """Create a notes record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "notes", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_notes(self, record_id, record):
        """Update a notes record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "notes", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_notes(self, record_id):
        """Void a notes record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "notes", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_notes(self, record_id):
        """Delete a notes record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "notes", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_notes(self, records, item_operation="create"):
        """Run one operation over many notes records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "notes", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_opportunities(self, limit=None, cursor=None):
        """List one page of opportunities records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "opportunities", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_opportunities(self, limit=None):
        """Fetch every opportunities record, following cursors."""
        return list(self.iterate_opportunities(limit=limit))

    def iterate_opportunities(self, limit=None):
        """Yield every opportunities record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_opportunities(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_opportunities(self, record_id):
        """Get one opportunities record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "opportunities", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_opportunities(self, record):
        """Create a opportunities record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "opportunities", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_opportunities(self, record_id, record):
        """Update a opportunities record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "opportunities", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_opportunities(self, record_id):
        """Void a opportunities record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "opportunities", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_opportunities(self, record_id):
        """Delete a opportunities record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "opportunities", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_opportunities(self, records, item_operation="create"):
        """Run one operation over many opportunities records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "opportunities", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_pipelines(self, limit=None, cursor=None):
        """List one page of pipelines records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "pipelines", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_pipelines(self, limit=None):
        """Fetch every pipelines record, following cursors."""
        return list(self.iterate_pipelines(limit=limit))

    def iterate_pipelines(self, limit=None):
        """Yield every pipelines record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_pipelines(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_pipelines(self, record_id):
        """Get one pipelines record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "pipelines", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_pipelines(self, record):
        """Create a pipelines record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "pipelines", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_pipelines(self, record_id, record):
        """Update a pipelines record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "pipelines", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_pipelines(self, record_id):
        """Void a pipelines record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "pipelines", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_pipelines(self, record_id):
        """Delete a pipelines record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "pipelines", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_pipelines(self, records, item_operation="create"):
        """Run one operation over many pipelines records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "pipelines", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_users(self, limit=None, cursor=None):
        """List one page of users records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "users", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_users(self, limit=None):
        """Fetch every users record, following cursors."""
        return list(self.iterate_users(limit=limit))

    def iterate_users(self, limit=None):
        """Yield every users record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_users(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_users(self, record_id):
        """Get one users record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "users", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_users(self, record):
        """Create a users record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "users", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_users(self, record_id, record):
        """Update a users record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "users", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_users(self, record_id):
        """Void a users record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "users", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_users(self, record_id):
        """Delete a users record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "users", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_users(self, records, item_operation="create"):
        """Run one operation over many users records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "users", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

    def list_items(self, limit=None, cursor=None):
        """List one page of items records."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "items", "list", consumer_id=self._consumer_id, limit=limit, cursor=cursor),
            consumer_id=self._consumer_id)

    def list_all_items(self, limit=None):
        """Fetch every items record, following cursors."""
        return list(self.iterate_items(limit=limit))

    def iterate_items(self, limit=None):
        """Yield every items record across pages."""
        cursor = None
        seen = set()
        while True:
            page = self.list_items(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    def get_items(self, record_id):
        """Get one items record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "items", "get", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def create_items(self, record):
        """Create a items record. Writes carry an idempotency key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "items", "create", consumer_id=self._consumer_id, record=record),
            consumer_id=self._consumer_id)

    def update_items(self, record_id, record):
        """Update a items record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "items", "update", consumer_id=self._consumer_id, record=record,
            record_id=record_id), consumer_id=self._consumer_id)

    def void_items(self, record_id):
        """Void a items record by ID."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "items", "void", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def delete_items(self, record_id):
        """Delete a items record by ID. Needs a delete-scoped API key."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "items", "delete", consumer_id=self._consumer_id, record_id=record_id),
            consumer_id=self._consumer_id)

    def batch_items(self, records, item_operation="create"):
        """Run one operation over many items records in a single dispatch."""
        return self._client_call("dispatch", self._client._dispatch_body(
            "items", "batch", consumer_id=self._consumer_id,
            extra={"records": records, "itemOperation": item_operation}),
            consumer_id=self._consumer_id)

