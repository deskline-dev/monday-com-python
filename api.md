# Monday.com API reference

All Monday.com calls go through Deskline unified dispatch:

```
POST /v1/platform/dispatch
{ "serviceId": "monday-com", "category": "crm",
  "resource": "<resource>", "operation": "<operation>",
  "consumerId": "<end user id>", "record": { }, "id": "<record id>",
  "limit": 25, "cursor": "<cursor>", "scopes": ["<resource>:read"] }
```

List responses carry `data` plus a `pagination` block with
`nextCursor` and `hasMore`. Errors use the shared Deskline
envelope: `code`, `message`, `fix`, `guideUrl`, and `details`
with a `requestId`.

## Resources

### accounts

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_accounts(limit=, cursor=), list_all_accounts(), iterate_accounts()` |
| get | `get_accounts(record_id)` |
| create | `create_accounts(record)` |
| update | `update_accounts(record_id, record)` |
| void | `void_accounts(record_id)` |
| delete | `delete_accounts(record_id)` |
| batch | `batch_accounts(records, item_operation=)` |

### activities

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_activities(limit=, cursor=), list_all_activities(), iterate_activities()` |
| get | `get_activities(record_id)` |
| create | `create_activities(record)` |
| update | `update_activities(record_id, record)` |
| void | `void_activities(record_id)` |
| delete | `delete_activities(record_id)` |
| batch | `batch_activities(records, item_operation=)` |

### companies

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_companies(limit=, cursor=), list_all_companies(), iterate_companies()` |
| get | `get_companies(record_id)` |
| create | `create_companies(record)` |
| update | `update_companies(record_id, record)` |
| void | `void_companies(record_id)` |
| delete | `delete_companies(record_id)` |
| batch | `batch_companies(records, item_operation=)` |

### contacts

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_contacts(limit=, cursor=), list_all_contacts(), iterate_contacts()` |
| get | `get_contacts(record_id)` |
| create | `create_contacts(record)` |
| update | `update_contacts(record_id, record)` |
| void | `void_contacts(record_id)` |
| delete | `delete_contacts(record_id)` |
| batch | `batch_contacts(records, item_operation=)` |

### custom-object-schemas

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_custom_object_schemas(limit=, cursor=), list_all_custom_object_schemas(), iterate_custom_object_schemas()` |
| get | `get_custom_object_schemas(record_id)` |
| create | `create_custom_object_schemas(record)` |
| update | `update_custom_object_schemas(record_id, record)` |
| void | `void_custom_object_schemas(record_id)` |
| delete | `delete_custom_object_schemas(record_id)` |
| batch | `batch_custom_object_schemas(records, item_operation=)` |

### custom-objects

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_custom_objects(limit=, cursor=), list_all_custom_objects(), iterate_custom_objects()` |
| get | `get_custom_objects(record_id)` |
| create | `create_custom_objects(record)` |
| update | `update_custom_objects(record_id, record)` |
| void | `void_custom_objects(record_id)` |
| delete | `delete_custom_objects(record_id)` |
| batch | `batch_custom_objects(records, item_operation=)` |

### deals

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_deals(limit=, cursor=), list_all_deals(), iterate_deals()` |
| get | `get_deals(record_id)` |
| create | `create_deals(record)` |
| update | `update_deals(record_id, record)` |
| void | `void_deals(record_id)` |
| delete | `delete_deals(record_id)` |
| batch | `batch_deals(records, item_operation=)` |

### leads

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_leads(limit=, cursor=), list_all_leads(), iterate_leads()` |
| get | `get_leads(record_id)` |
| create | `create_leads(record)` |
| update | `update_leads(record_id, record)` |
| void | `void_leads(record_id)` |
| delete | `delete_leads(record_id)` |
| batch | `batch_leads(records, item_operation=)` |

### lists

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_lists(limit=, cursor=), list_all_lists(), iterate_lists()` |
| get | `get_lists(record_id)` |
| create | `create_lists(record)` |
| update | `update_lists(record_id, record)` |
| void | `void_lists(record_id)` |
| delete | `delete_lists(record_id)` |
| batch | `batch_lists(records, item_operation=)` |

### notes

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_notes(limit=, cursor=), list_all_notes(), iterate_notes()` |
| get | `get_notes(record_id)` |
| create | `create_notes(record)` |
| update | `update_notes(record_id, record)` |
| void | `void_notes(record_id)` |
| delete | `delete_notes(record_id)` |
| batch | `batch_notes(records, item_operation=)` |

### opportunities

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_opportunities(limit=, cursor=), list_all_opportunities(), iterate_opportunities()` |
| get | `get_opportunities(record_id)` |
| create | `create_opportunities(record)` |
| update | `update_opportunities(record_id, record)` |
| void | `void_opportunities(record_id)` |
| delete | `delete_opportunities(record_id)` |
| batch | `batch_opportunities(records, item_operation=)` |

### pipelines

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_pipelines(limit=, cursor=), list_all_pipelines(), iterate_pipelines()` |
| get | `get_pipelines(record_id)` |
| create | `create_pipelines(record)` |
| update | `update_pipelines(record_id, record)` |
| void | `void_pipelines(record_id)` |
| delete | `delete_pipelines(record_id)` |
| batch | `batch_pipelines(records, item_operation=)` |

### users

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_users(limit=, cursor=), list_all_users(), iterate_users()` |
| get | `get_users(record_id)` |
| create | `create_users(record)` |
| update | `update_users(record_id, record)` |
| void | `void_users(record_id)` |
| delete | `delete_users(record_id)` |
| batch | `batch_users(records, item_operation=)` |

### items

Operations: list, get, create, update, void, delete and batch.
Custom fields: lossless.

| Operation | Client method |
| --- | --- |
| list | `list_items(limit=, cursor=), list_all_items(), iterate_items()` |
| get | `get_items(record_id)` |
| create | `create_items(record)` |
| update | `update_items(record_id, record)` |
| void | `void_items(record_id)` |
| delete | `delete_items(record_id)` |
| batch | `batch_items(records, item_operation=)` |

## Platform endpoints this client also uses

| Endpoint | Purpose |
| --- | --- |
| POST /v1/platform/dispatch | Every resource operation above |
| GET /v1/platform/coverage | Live coverage list for all connectors |
| GET /v1/end-users, POST /v1/end-users | End users for hosted connect |
| POST /v1/auth-sessions | Hosted connect sessions |
| GET /v1/webhook-endpoints, POST /v1/webhook-endpoints | Webhook endpoints |
| GET /health | Service health |
