"""Async Deskline Monday.com client.

Zero runtime dependencies: the client uses ``urllib.request`` from
the standard library, and the async client runs the same transport in an executor unless you pass your own async transport.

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

import asyncio


class AsyncDesklineMondayComClient(_Base):
    """Async Deskline client for Monday.com."""

    def __init__(self, *args, async_transport=None, async_sleep=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.async_transport = async_transport
        self.async_sleep = async_sleep or asyncio.sleep

    async def request(self, method, path, body=None, extra_headers=None,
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
                if self.async_transport is not None:
                    status, resp_headers, raw = await self.async_transport(
                        method.upper(), self.base_url + path, headers, payload,
                        self.timeout_seconds)
                else:
                    loop = asyncio.get_running_loop()
                    status, resp_headers, raw = await loop.run_in_executor(
                        None,
                        lambda: self.transport(
                            method.upper(), self.base_url + path, headers,
                            payload, self.timeout_seconds),
                    )
            except Exception as err:
                last_error = APIConnectionError("Deskline request did not complete.")
                last_error.__cause__ = err
                if not safe or attempt == self.max_retries:
                    raise last_error
                await self.async_sleep(self._backoff(attempt, None))
                continue
            try:
                return _parse(status, resp_headers, raw)
            except DesklineError as err:
                last_error = err
                if not safe or status not in _RETRYABLE_STATUSES or attempt == self.max_retries:
                    raise
                await self.async_sleep(self._backoff(attempt, resp_headers))
        raise last_error if last_error else RuntimeError("Request failed.")

    async def health(self):
        return await self.request("GET", "/health")

    async def dispatch(self, resource, operation, consumer_id=None, **fields):
        """One unified dispatch call for Monday.com."""
        body = self._dispatch_body(resource, operation, consumer_id=consumer_id,
                                   **fields)
        return await self.request(
            "POST", "/v1/platform/dispatch", body,
            extra_headers=self._dispatch_headers(consumer_id))

    def for_consumer(self, consumer_id):
        return AsyncBoundMondayComConsumer(self, consumer_id)

    async def create_end_user(self, input_data):
        return await self.request("POST", "/v1/end-users", dict(input_data))

    async def create_auth_session(self, input_data):
        return await self.request("POST", "/v1/auth-sessions", dict(input_data))

    async def list_accounts(self, consumer_id=None, limit=None, cursor=None):
        """List one page of accounts records."""
        return await self.dispatch("accounts", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_accounts(self, consumer_id=None, limit=None):
        """Fetch every accounts record, following cursors."""
        out = []
        async for item in self.iterate_accounts(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_accounts(self, consumer_id=None, limit=None):
        """Yield every accounts record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_accounts(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_accounts(self, record_id, consumer_id=None):
        """Get one accounts record by ID."""
        return await self.dispatch("accounts", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_accounts(self, record, consumer_id=None):
        """Create a accounts record."""
        return await self.dispatch("accounts", "create", consumer_id=consumer_id, record=record)

    async def update_accounts(self, record_id, record, consumer_id=None):
        """Update a accounts record by ID."""
        return await self.dispatch("accounts", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_accounts(self, record_id, consumer_id=None):
        """Void a accounts record by ID."""
        return await self.dispatch("accounts", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_accounts(self, record_id, consumer_id=None):
        """Delete a accounts record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("accounts", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_accounts(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many accounts records in a single dispatch."""
        return await self.dispatch("accounts", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_activities(self, consumer_id=None, limit=None, cursor=None):
        """List one page of activities records."""
        return await self.dispatch("activities", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_activities(self, consumer_id=None, limit=None):
        """Fetch every activities record, following cursors."""
        out = []
        async for item in self.iterate_activities(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_activities(self, consumer_id=None, limit=None):
        """Yield every activities record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_activities(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_activities(self, record_id, consumer_id=None):
        """Get one activities record by ID."""
        return await self.dispatch("activities", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_activities(self, record, consumer_id=None):
        """Create a activities record."""
        return await self.dispatch("activities", "create", consumer_id=consumer_id, record=record)

    async def update_activities(self, record_id, record, consumer_id=None):
        """Update a activities record by ID."""
        return await self.dispatch("activities", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_activities(self, record_id, consumer_id=None):
        """Void a activities record by ID."""
        return await self.dispatch("activities", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_activities(self, record_id, consumer_id=None):
        """Delete a activities record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("activities", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_activities(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many activities records in a single dispatch."""
        return await self.dispatch("activities", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_companies(self, consumer_id=None, limit=None, cursor=None):
        """List one page of companies records."""
        return await self.dispatch("companies", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_companies(self, consumer_id=None, limit=None):
        """Fetch every companies record, following cursors."""
        out = []
        async for item in self.iterate_companies(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_companies(self, consumer_id=None, limit=None):
        """Yield every companies record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_companies(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_companies(self, record_id, consumer_id=None):
        """Get one companies record by ID."""
        return await self.dispatch("companies", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_companies(self, record, consumer_id=None):
        """Create a companies record."""
        return await self.dispatch("companies", "create", consumer_id=consumer_id, record=record)

    async def update_companies(self, record_id, record, consumer_id=None):
        """Update a companies record by ID."""
        return await self.dispatch("companies", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_companies(self, record_id, consumer_id=None):
        """Void a companies record by ID."""
        return await self.dispatch("companies", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_companies(self, record_id, consumer_id=None):
        """Delete a companies record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("companies", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_companies(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many companies records in a single dispatch."""
        return await self.dispatch("companies", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_contacts(self, consumer_id=None, limit=None, cursor=None):
        """List one page of contacts records."""
        return await self.dispatch("contacts", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_contacts(self, consumer_id=None, limit=None):
        """Fetch every contacts record, following cursors."""
        out = []
        async for item in self.iterate_contacts(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_contacts(self, consumer_id=None, limit=None):
        """Yield every contacts record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_contacts(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_contacts(self, record_id, consumer_id=None):
        """Get one contacts record by ID."""
        return await self.dispatch("contacts", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_contacts(self, record, consumer_id=None):
        """Create a contacts record."""
        return await self.dispatch("contacts", "create", consumer_id=consumer_id, record=record)

    async def update_contacts(self, record_id, record, consumer_id=None):
        """Update a contacts record by ID."""
        return await self.dispatch("contacts", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_contacts(self, record_id, consumer_id=None):
        """Void a contacts record by ID."""
        return await self.dispatch("contacts", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_contacts(self, record_id, consumer_id=None):
        """Delete a contacts record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("contacts", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_contacts(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many contacts records in a single dispatch."""
        return await self.dispatch("contacts", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_custom_object_schemas(self, consumer_id=None, limit=None, cursor=None):
        """List one page of custom-object-schemas records."""
        return await self.dispatch("custom-object-schemas", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_custom_object_schemas(self, consumer_id=None, limit=None):
        """Fetch every custom-object-schemas record, following cursors."""
        out = []
        async for item in self.iterate_custom_object_schemas(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_custom_object_schemas(self, consumer_id=None, limit=None):
        """Yield every custom-object-schemas record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_custom_object_schemas(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_custom_object_schemas(self, record_id, consumer_id=None):
        """Get one custom-object-schemas record by ID."""
        return await self.dispatch("custom-object-schemas", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_custom_object_schemas(self, record, consumer_id=None):
        """Create a custom-object-schemas record."""
        return await self.dispatch("custom-object-schemas", "create", consumer_id=consumer_id, record=record)

    async def update_custom_object_schemas(self, record_id, record, consumer_id=None):
        """Update a custom-object-schemas record by ID."""
        return await self.dispatch("custom-object-schemas", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_custom_object_schemas(self, record_id, consumer_id=None):
        """Void a custom-object-schemas record by ID."""
        return await self.dispatch("custom-object-schemas", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_custom_object_schemas(self, record_id, consumer_id=None):
        """Delete a custom-object-schemas record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("custom-object-schemas", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_custom_object_schemas(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many custom-object-schemas records in a single dispatch."""
        return await self.dispatch("custom-object-schemas", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_custom_objects(self, consumer_id=None, limit=None, cursor=None):
        """List one page of custom-objects records."""
        return await self.dispatch("custom-objects", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_custom_objects(self, consumer_id=None, limit=None):
        """Fetch every custom-objects record, following cursors."""
        out = []
        async for item in self.iterate_custom_objects(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_custom_objects(self, consumer_id=None, limit=None):
        """Yield every custom-objects record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_custom_objects(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_custom_objects(self, record_id, consumer_id=None):
        """Get one custom-objects record by ID."""
        return await self.dispatch("custom-objects", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_custom_objects(self, record, consumer_id=None):
        """Create a custom-objects record."""
        return await self.dispatch("custom-objects", "create", consumer_id=consumer_id, record=record)

    async def update_custom_objects(self, record_id, record, consumer_id=None):
        """Update a custom-objects record by ID."""
        return await self.dispatch("custom-objects", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_custom_objects(self, record_id, consumer_id=None):
        """Void a custom-objects record by ID."""
        return await self.dispatch("custom-objects", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_custom_objects(self, record_id, consumer_id=None):
        """Delete a custom-objects record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("custom-objects", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_custom_objects(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many custom-objects records in a single dispatch."""
        return await self.dispatch("custom-objects", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_deals(self, consumer_id=None, limit=None, cursor=None):
        """List one page of deals records."""
        return await self.dispatch("deals", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_deals(self, consumer_id=None, limit=None):
        """Fetch every deals record, following cursors."""
        out = []
        async for item in self.iterate_deals(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_deals(self, consumer_id=None, limit=None):
        """Yield every deals record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_deals(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_deals(self, record_id, consumer_id=None):
        """Get one deals record by ID."""
        return await self.dispatch("deals", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_deals(self, record, consumer_id=None):
        """Create a deals record."""
        return await self.dispatch("deals", "create", consumer_id=consumer_id, record=record)

    async def update_deals(self, record_id, record, consumer_id=None):
        """Update a deals record by ID."""
        return await self.dispatch("deals", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_deals(self, record_id, consumer_id=None):
        """Void a deals record by ID."""
        return await self.dispatch("deals", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_deals(self, record_id, consumer_id=None):
        """Delete a deals record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("deals", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_deals(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many deals records in a single dispatch."""
        return await self.dispatch("deals", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_leads(self, consumer_id=None, limit=None, cursor=None):
        """List one page of leads records."""
        return await self.dispatch("leads", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_leads(self, consumer_id=None, limit=None):
        """Fetch every leads record, following cursors."""
        out = []
        async for item in self.iterate_leads(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_leads(self, consumer_id=None, limit=None):
        """Yield every leads record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_leads(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_leads(self, record_id, consumer_id=None):
        """Get one leads record by ID."""
        return await self.dispatch("leads", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_leads(self, record, consumer_id=None):
        """Create a leads record."""
        return await self.dispatch("leads", "create", consumer_id=consumer_id, record=record)

    async def update_leads(self, record_id, record, consumer_id=None):
        """Update a leads record by ID."""
        return await self.dispatch("leads", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_leads(self, record_id, consumer_id=None):
        """Void a leads record by ID."""
        return await self.dispatch("leads", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_leads(self, record_id, consumer_id=None):
        """Delete a leads record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("leads", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_leads(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many leads records in a single dispatch."""
        return await self.dispatch("leads", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_lists(self, consumer_id=None, limit=None, cursor=None):
        """List one page of lists records."""
        return await self.dispatch("lists", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_lists(self, consumer_id=None, limit=None):
        """Fetch every lists record, following cursors."""
        out = []
        async for item in self.iterate_lists(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_lists(self, consumer_id=None, limit=None):
        """Yield every lists record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_lists(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_lists(self, record_id, consumer_id=None):
        """Get one lists record by ID."""
        return await self.dispatch("lists", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_lists(self, record, consumer_id=None):
        """Create a lists record."""
        return await self.dispatch("lists", "create", consumer_id=consumer_id, record=record)

    async def update_lists(self, record_id, record, consumer_id=None):
        """Update a lists record by ID."""
        return await self.dispatch("lists", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_lists(self, record_id, consumer_id=None):
        """Void a lists record by ID."""
        return await self.dispatch("lists", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_lists(self, record_id, consumer_id=None):
        """Delete a lists record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("lists", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_lists(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many lists records in a single dispatch."""
        return await self.dispatch("lists", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_notes(self, consumer_id=None, limit=None, cursor=None):
        """List one page of notes records."""
        return await self.dispatch("notes", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_notes(self, consumer_id=None, limit=None):
        """Fetch every notes record, following cursors."""
        out = []
        async for item in self.iterate_notes(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_notes(self, consumer_id=None, limit=None):
        """Yield every notes record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_notes(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_notes(self, record_id, consumer_id=None):
        """Get one notes record by ID."""
        return await self.dispatch("notes", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_notes(self, record, consumer_id=None):
        """Create a notes record."""
        return await self.dispatch("notes", "create", consumer_id=consumer_id, record=record)

    async def update_notes(self, record_id, record, consumer_id=None):
        """Update a notes record by ID."""
        return await self.dispatch("notes", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_notes(self, record_id, consumer_id=None):
        """Void a notes record by ID."""
        return await self.dispatch("notes", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_notes(self, record_id, consumer_id=None):
        """Delete a notes record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("notes", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_notes(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many notes records in a single dispatch."""
        return await self.dispatch("notes", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_opportunities(self, consumer_id=None, limit=None, cursor=None):
        """List one page of opportunities records."""
        return await self.dispatch("opportunities", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_opportunities(self, consumer_id=None, limit=None):
        """Fetch every opportunities record, following cursors."""
        out = []
        async for item in self.iterate_opportunities(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_opportunities(self, consumer_id=None, limit=None):
        """Yield every opportunities record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_opportunities(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_opportunities(self, record_id, consumer_id=None):
        """Get one opportunities record by ID."""
        return await self.dispatch("opportunities", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_opportunities(self, record, consumer_id=None):
        """Create a opportunities record."""
        return await self.dispatch("opportunities", "create", consumer_id=consumer_id, record=record)

    async def update_opportunities(self, record_id, record, consumer_id=None):
        """Update a opportunities record by ID."""
        return await self.dispatch("opportunities", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_opportunities(self, record_id, consumer_id=None):
        """Void a opportunities record by ID."""
        return await self.dispatch("opportunities", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_opportunities(self, record_id, consumer_id=None):
        """Delete a opportunities record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("opportunities", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_opportunities(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many opportunities records in a single dispatch."""
        return await self.dispatch("opportunities", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_pipelines(self, consumer_id=None, limit=None, cursor=None):
        """List one page of pipelines records."""
        return await self.dispatch("pipelines", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_pipelines(self, consumer_id=None, limit=None):
        """Fetch every pipelines record, following cursors."""
        out = []
        async for item in self.iterate_pipelines(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_pipelines(self, consumer_id=None, limit=None):
        """Yield every pipelines record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_pipelines(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_pipelines(self, record_id, consumer_id=None):
        """Get one pipelines record by ID."""
        return await self.dispatch("pipelines", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_pipelines(self, record, consumer_id=None):
        """Create a pipelines record."""
        return await self.dispatch("pipelines", "create", consumer_id=consumer_id, record=record)

    async def update_pipelines(self, record_id, record, consumer_id=None):
        """Update a pipelines record by ID."""
        return await self.dispatch("pipelines", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_pipelines(self, record_id, consumer_id=None):
        """Void a pipelines record by ID."""
        return await self.dispatch("pipelines", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_pipelines(self, record_id, consumer_id=None):
        """Delete a pipelines record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("pipelines", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_pipelines(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many pipelines records in a single dispatch."""
        return await self.dispatch("pipelines", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_users(self, consumer_id=None, limit=None, cursor=None):
        """List one page of users records."""
        return await self.dispatch("users", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_users(self, consumer_id=None, limit=None):
        """Fetch every users record, following cursors."""
        out = []
        async for item in self.iterate_users(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_users(self, consumer_id=None, limit=None):
        """Yield every users record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_users(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_users(self, record_id, consumer_id=None):
        """Get one users record by ID."""
        return await self.dispatch("users", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_users(self, record, consumer_id=None):
        """Create a users record."""
        return await self.dispatch("users", "create", consumer_id=consumer_id, record=record)

    async def update_users(self, record_id, record, consumer_id=None):
        """Update a users record by ID."""
        return await self.dispatch("users", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_users(self, record_id, consumer_id=None):
        """Void a users record by ID."""
        return await self.dispatch("users", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_users(self, record_id, consumer_id=None):
        """Delete a users record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("users", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_users(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many users records in a single dispatch."""
        return await self.dispatch("users", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_items(self, consumer_id=None, limit=None, cursor=None):
        """List one page of items records."""
        return await self.dispatch("items", "list", consumer_id=consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_items(self, consumer_id=None, limit=None):
        """Fetch every items record, following cursors."""
        out = []
        async for item in self.iterate_items(consumer_id=consumer_id, limit=limit):
            out.append(item)
        return out

    async def iterate_items(self, consumer_id=None, limit=None):
        """Yield every items record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_items(consumer_id=consumer_id, limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_items(self, record_id, consumer_id=None):
        """Get one items record by ID."""
        return await self.dispatch("items", "get", consumer_id=consumer_id, record_id=record_id)

    async def create_items(self, record, consumer_id=None):
        """Create a items record."""
        return await self.dispatch("items", "create", consumer_id=consumer_id, record=record)

    async def update_items(self, record_id, record, consumer_id=None):
        """Update a items record by ID."""
        return await self.dispatch("items", "update", consumer_id=consumer_id, record_id=record_id, record=record)

    async def void_items(self, record_id, consumer_id=None):
        """Void a items record by ID."""
        return await self.dispatch("items", "void", consumer_id=consumer_id, record_id=record_id)

    async def delete_items(self, record_id, consumer_id=None):
        """Delete a items record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("items", "delete", consumer_id=consumer_id, record_id=record_id)

    async def batch_items(self, records, item_operation="create", consumer_id=None):
        """Run one operation over many items records in a single dispatch."""
        return await self.dispatch("items", "batch", consumer_id=consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})


class AsyncBoundMondayComConsumer:
    """An async Monday.com client bound to one end user (consumer)."""

    def __init__(self, client, consumer_id):
        self._client = client
        self._consumer_id = consumer_id

    async def dispatch(self, resource, operation, **fields):
        return await self._client.dispatch(
            resource, operation, consumer_id=self._consumer_id, **fields)

    async def list_accounts(self, limit=None, cursor=None):
        """List one page of accounts records."""
        return await self.dispatch("accounts", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_accounts(self, limit=None):
        """Fetch every accounts record, following cursors."""
        out = []
        async for item in self.iterate_accounts(limit=limit):
            out.append(item)
        return out

    async def iterate_accounts(self, limit=None):
        """Yield every accounts record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_accounts(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_accounts(self, record_id):
        """Get one accounts record by ID."""
        return await self.dispatch("accounts", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_accounts(self, record):
        """Create a accounts record."""
        return await self.dispatch("accounts", "create", consumer_id=self._consumer_id, record=record)

    async def update_accounts(self, record_id, record):
        """Update a accounts record by ID."""
        return await self.dispatch("accounts", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_accounts(self, record_id):
        """Void a accounts record by ID."""
        return await self.dispatch("accounts", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_accounts(self, record_id):
        """Delete a accounts record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("accounts", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_accounts(self, records, item_operation="create"):
        """Run one operation over many accounts records in a single dispatch."""
        return await self.dispatch("accounts", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_activities(self, limit=None, cursor=None):
        """List one page of activities records."""
        return await self.dispatch("activities", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_activities(self, limit=None):
        """Fetch every activities record, following cursors."""
        out = []
        async for item in self.iterate_activities(limit=limit):
            out.append(item)
        return out

    async def iterate_activities(self, limit=None):
        """Yield every activities record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_activities(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_activities(self, record_id):
        """Get one activities record by ID."""
        return await self.dispatch("activities", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_activities(self, record):
        """Create a activities record."""
        return await self.dispatch("activities", "create", consumer_id=self._consumer_id, record=record)

    async def update_activities(self, record_id, record):
        """Update a activities record by ID."""
        return await self.dispatch("activities", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_activities(self, record_id):
        """Void a activities record by ID."""
        return await self.dispatch("activities", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_activities(self, record_id):
        """Delete a activities record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("activities", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_activities(self, records, item_operation="create"):
        """Run one operation over many activities records in a single dispatch."""
        return await self.dispatch("activities", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_companies(self, limit=None, cursor=None):
        """List one page of companies records."""
        return await self.dispatch("companies", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_companies(self, limit=None):
        """Fetch every companies record, following cursors."""
        out = []
        async for item in self.iterate_companies(limit=limit):
            out.append(item)
        return out

    async def iterate_companies(self, limit=None):
        """Yield every companies record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_companies(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_companies(self, record_id):
        """Get one companies record by ID."""
        return await self.dispatch("companies", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_companies(self, record):
        """Create a companies record."""
        return await self.dispatch("companies", "create", consumer_id=self._consumer_id, record=record)

    async def update_companies(self, record_id, record):
        """Update a companies record by ID."""
        return await self.dispatch("companies", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_companies(self, record_id):
        """Void a companies record by ID."""
        return await self.dispatch("companies", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_companies(self, record_id):
        """Delete a companies record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("companies", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_companies(self, records, item_operation="create"):
        """Run one operation over many companies records in a single dispatch."""
        return await self.dispatch("companies", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_contacts(self, limit=None, cursor=None):
        """List one page of contacts records."""
        return await self.dispatch("contacts", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_contacts(self, limit=None):
        """Fetch every contacts record, following cursors."""
        out = []
        async for item in self.iterate_contacts(limit=limit):
            out.append(item)
        return out

    async def iterate_contacts(self, limit=None):
        """Yield every contacts record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_contacts(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_contacts(self, record_id):
        """Get one contacts record by ID."""
        return await self.dispatch("contacts", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_contacts(self, record):
        """Create a contacts record."""
        return await self.dispatch("contacts", "create", consumer_id=self._consumer_id, record=record)

    async def update_contacts(self, record_id, record):
        """Update a contacts record by ID."""
        return await self.dispatch("contacts", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_contacts(self, record_id):
        """Void a contacts record by ID."""
        return await self.dispatch("contacts", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_contacts(self, record_id):
        """Delete a contacts record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("contacts", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_contacts(self, records, item_operation="create"):
        """Run one operation over many contacts records in a single dispatch."""
        return await self.dispatch("contacts", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_custom_object_schemas(self, limit=None, cursor=None):
        """List one page of custom-object-schemas records."""
        return await self.dispatch("custom-object-schemas", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_custom_object_schemas(self, limit=None):
        """Fetch every custom-object-schemas record, following cursors."""
        out = []
        async for item in self.iterate_custom_object_schemas(limit=limit):
            out.append(item)
        return out

    async def iterate_custom_object_schemas(self, limit=None):
        """Yield every custom-object-schemas record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_custom_object_schemas(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_custom_object_schemas(self, record_id):
        """Get one custom-object-schemas record by ID."""
        return await self.dispatch("custom-object-schemas", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_custom_object_schemas(self, record):
        """Create a custom-object-schemas record."""
        return await self.dispatch("custom-object-schemas", "create", consumer_id=self._consumer_id, record=record)

    async def update_custom_object_schemas(self, record_id, record):
        """Update a custom-object-schemas record by ID."""
        return await self.dispatch("custom-object-schemas", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_custom_object_schemas(self, record_id):
        """Void a custom-object-schemas record by ID."""
        return await self.dispatch("custom-object-schemas", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_custom_object_schemas(self, record_id):
        """Delete a custom-object-schemas record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("custom-object-schemas", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_custom_object_schemas(self, records, item_operation="create"):
        """Run one operation over many custom-object-schemas records in a single dispatch."""
        return await self.dispatch("custom-object-schemas", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_custom_objects(self, limit=None, cursor=None):
        """List one page of custom-objects records."""
        return await self.dispatch("custom-objects", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_custom_objects(self, limit=None):
        """Fetch every custom-objects record, following cursors."""
        out = []
        async for item in self.iterate_custom_objects(limit=limit):
            out.append(item)
        return out

    async def iterate_custom_objects(self, limit=None):
        """Yield every custom-objects record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_custom_objects(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_custom_objects(self, record_id):
        """Get one custom-objects record by ID."""
        return await self.dispatch("custom-objects", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_custom_objects(self, record):
        """Create a custom-objects record."""
        return await self.dispatch("custom-objects", "create", consumer_id=self._consumer_id, record=record)

    async def update_custom_objects(self, record_id, record):
        """Update a custom-objects record by ID."""
        return await self.dispatch("custom-objects", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_custom_objects(self, record_id):
        """Void a custom-objects record by ID."""
        return await self.dispatch("custom-objects", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_custom_objects(self, record_id):
        """Delete a custom-objects record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("custom-objects", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_custom_objects(self, records, item_operation="create"):
        """Run one operation over many custom-objects records in a single dispatch."""
        return await self.dispatch("custom-objects", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_deals(self, limit=None, cursor=None):
        """List one page of deals records."""
        return await self.dispatch("deals", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_deals(self, limit=None):
        """Fetch every deals record, following cursors."""
        out = []
        async for item in self.iterate_deals(limit=limit):
            out.append(item)
        return out

    async def iterate_deals(self, limit=None):
        """Yield every deals record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_deals(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_deals(self, record_id):
        """Get one deals record by ID."""
        return await self.dispatch("deals", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_deals(self, record):
        """Create a deals record."""
        return await self.dispatch("deals", "create", consumer_id=self._consumer_id, record=record)

    async def update_deals(self, record_id, record):
        """Update a deals record by ID."""
        return await self.dispatch("deals", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_deals(self, record_id):
        """Void a deals record by ID."""
        return await self.dispatch("deals", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_deals(self, record_id):
        """Delete a deals record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("deals", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_deals(self, records, item_operation="create"):
        """Run one operation over many deals records in a single dispatch."""
        return await self.dispatch("deals", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_leads(self, limit=None, cursor=None):
        """List one page of leads records."""
        return await self.dispatch("leads", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_leads(self, limit=None):
        """Fetch every leads record, following cursors."""
        out = []
        async for item in self.iterate_leads(limit=limit):
            out.append(item)
        return out

    async def iterate_leads(self, limit=None):
        """Yield every leads record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_leads(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_leads(self, record_id):
        """Get one leads record by ID."""
        return await self.dispatch("leads", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_leads(self, record):
        """Create a leads record."""
        return await self.dispatch("leads", "create", consumer_id=self._consumer_id, record=record)

    async def update_leads(self, record_id, record):
        """Update a leads record by ID."""
        return await self.dispatch("leads", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_leads(self, record_id):
        """Void a leads record by ID."""
        return await self.dispatch("leads", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_leads(self, record_id):
        """Delete a leads record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("leads", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_leads(self, records, item_operation="create"):
        """Run one operation over many leads records in a single dispatch."""
        return await self.dispatch("leads", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_lists(self, limit=None, cursor=None):
        """List one page of lists records."""
        return await self.dispatch("lists", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_lists(self, limit=None):
        """Fetch every lists record, following cursors."""
        out = []
        async for item in self.iterate_lists(limit=limit):
            out.append(item)
        return out

    async def iterate_lists(self, limit=None):
        """Yield every lists record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_lists(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_lists(self, record_id):
        """Get one lists record by ID."""
        return await self.dispatch("lists", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_lists(self, record):
        """Create a lists record."""
        return await self.dispatch("lists", "create", consumer_id=self._consumer_id, record=record)

    async def update_lists(self, record_id, record):
        """Update a lists record by ID."""
        return await self.dispatch("lists", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_lists(self, record_id):
        """Void a lists record by ID."""
        return await self.dispatch("lists", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_lists(self, record_id):
        """Delete a lists record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("lists", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_lists(self, records, item_operation="create"):
        """Run one operation over many lists records in a single dispatch."""
        return await self.dispatch("lists", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_notes(self, limit=None, cursor=None):
        """List one page of notes records."""
        return await self.dispatch("notes", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_notes(self, limit=None):
        """Fetch every notes record, following cursors."""
        out = []
        async for item in self.iterate_notes(limit=limit):
            out.append(item)
        return out

    async def iterate_notes(self, limit=None):
        """Yield every notes record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_notes(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_notes(self, record_id):
        """Get one notes record by ID."""
        return await self.dispatch("notes", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_notes(self, record):
        """Create a notes record."""
        return await self.dispatch("notes", "create", consumer_id=self._consumer_id, record=record)

    async def update_notes(self, record_id, record):
        """Update a notes record by ID."""
        return await self.dispatch("notes", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_notes(self, record_id):
        """Void a notes record by ID."""
        return await self.dispatch("notes", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_notes(self, record_id):
        """Delete a notes record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("notes", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_notes(self, records, item_operation="create"):
        """Run one operation over many notes records in a single dispatch."""
        return await self.dispatch("notes", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_opportunities(self, limit=None, cursor=None):
        """List one page of opportunities records."""
        return await self.dispatch("opportunities", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_opportunities(self, limit=None):
        """Fetch every opportunities record, following cursors."""
        out = []
        async for item in self.iterate_opportunities(limit=limit):
            out.append(item)
        return out

    async def iterate_opportunities(self, limit=None):
        """Yield every opportunities record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_opportunities(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_opportunities(self, record_id):
        """Get one opportunities record by ID."""
        return await self.dispatch("opportunities", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_opportunities(self, record):
        """Create a opportunities record."""
        return await self.dispatch("opportunities", "create", consumer_id=self._consumer_id, record=record)

    async def update_opportunities(self, record_id, record):
        """Update a opportunities record by ID."""
        return await self.dispatch("opportunities", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_opportunities(self, record_id):
        """Void a opportunities record by ID."""
        return await self.dispatch("opportunities", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_opportunities(self, record_id):
        """Delete a opportunities record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("opportunities", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_opportunities(self, records, item_operation="create"):
        """Run one operation over many opportunities records in a single dispatch."""
        return await self.dispatch("opportunities", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_pipelines(self, limit=None, cursor=None):
        """List one page of pipelines records."""
        return await self.dispatch("pipelines", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_pipelines(self, limit=None):
        """Fetch every pipelines record, following cursors."""
        out = []
        async for item in self.iterate_pipelines(limit=limit):
            out.append(item)
        return out

    async def iterate_pipelines(self, limit=None):
        """Yield every pipelines record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_pipelines(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_pipelines(self, record_id):
        """Get one pipelines record by ID."""
        return await self.dispatch("pipelines", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_pipelines(self, record):
        """Create a pipelines record."""
        return await self.dispatch("pipelines", "create", consumer_id=self._consumer_id, record=record)

    async def update_pipelines(self, record_id, record):
        """Update a pipelines record by ID."""
        return await self.dispatch("pipelines", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_pipelines(self, record_id):
        """Void a pipelines record by ID."""
        return await self.dispatch("pipelines", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_pipelines(self, record_id):
        """Delete a pipelines record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("pipelines", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_pipelines(self, records, item_operation="create"):
        """Run one operation over many pipelines records in a single dispatch."""
        return await self.dispatch("pipelines", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_users(self, limit=None, cursor=None):
        """List one page of users records."""
        return await self.dispatch("users", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_users(self, limit=None):
        """Fetch every users record, following cursors."""
        out = []
        async for item in self.iterate_users(limit=limit):
            out.append(item)
        return out

    async def iterate_users(self, limit=None):
        """Yield every users record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_users(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_users(self, record_id):
        """Get one users record by ID."""
        return await self.dispatch("users", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_users(self, record):
        """Create a users record."""
        return await self.dispatch("users", "create", consumer_id=self._consumer_id, record=record)

    async def update_users(self, record_id, record):
        """Update a users record by ID."""
        return await self.dispatch("users", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_users(self, record_id):
        """Void a users record by ID."""
        return await self.dispatch("users", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_users(self, record_id):
        """Delete a users record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("users", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_users(self, records, item_operation="create"):
        """Run one operation over many users records in a single dispatch."""
        return await self.dispatch("users", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

    async def list_items(self, limit=None, cursor=None):
        """List one page of items records."""
        return await self.dispatch("items", "list", consumer_id=self._consumer_id,
                                   limit=limit, cursor=cursor)

    async def list_all_items(self, limit=None):
        """Fetch every items record, following cursors."""
        out = []
        async for item in self.iterate_items(limit=limit):
            out.append(item)
        return out

    async def iterate_items(self, limit=None):
        """Yield every items record across pages."""
        cursor = None
        seen = set()
        while True:
            page = await self.list_items(limit=limit, cursor=cursor)
            data = page.get("data") or []
            for item in data:
                yield item
            pagination = page.get("pagination") or {}
            cursor = pagination.get("nextCursor") or page.get("nextCursor")
            if not data or not cursor or cursor in seen:
                return
            seen.add(cursor)

    async def get_items(self, record_id):
        """Get one items record by ID."""
        return await self.dispatch("items", "get", consumer_id=self._consumer_id, record_id=record_id)

    async def create_items(self, record):
        """Create a items record."""
        return await self.dispatch("items", "create", consumer_id=self._consumer_id, record=record)

    async def update_items(self, record_id, record):
        """Update a items record by ID."""
        return await self.dispatch("items", "update", consumer_id=self._consumer_id, record_id=record_id, record=record)

    async def void_items(self, record_id):
        """Void a items record by ID."""
        return await self.dispatch("items", "void", consumer_id=self._consumer_id, record_id=record_id)

    async def delete_items(self, record_id):
        """Delete a items record by ID. Needs a delete-scoped API key."""
        return await self.dispatch("items", "delete", consumer_id=self._consumer_id, record_id=record_id)

    async def batch_items(self, records, item_operation="create"):
        """Run one operation over many items records in a single dispatch."""
        return await self.dispatch("items", "batch", consumer_id=self._consumer_id,
                                   extra={"records": records, "itemOperation": item_operation})

