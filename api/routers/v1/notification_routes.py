import json
from fastapi import APIRouter, WebSocket, WebSocketDisconnect, HTTPException, Query, Body
from typing import Dict, List, Optional
from datetime import datetime
from bson import ObjectId
from schemas.v1.notification_schemas import NotificationCreateSchema, MarkAllReadSchema
from infras.db.mongo import get_collection
from icecream import ic

router = APIRouter(prefix="/notifications", tags=["Notifications"])

def is_digital_store_notification(data_dict: dict) -> bool:
    """Helper to detect if a notification is related to Digital Store / Online Orders."""
    meta = data_dict.get("additional_metadata") or {}
    category = str(meta.get("category", "")).lower()
    origin = str(meta.get("origin") or meta.get("order_origin") or "").upper()
    channel = str(meta.get("channel", "")).lower()
    source = str(meta.get("source", "")).lower()
    module_name = str(meta.get("module") or meta.get("service") or "").lower()

    if category in ("digital_store", "digitalstore", "online_orders", "online_order", "online"):
        return True
    if origin in ("ONLINE", "DIGITAL_STORE", "DIGITALSTORE"):
        return True
    if meta.get("is_online") is True or meta.get("digital_store") is True:
        return True
    if channel in ("online", "digital_store", "web"):
        return True
    if source in ("digital_store", "digitalstore", "online_store"):
        return True
    if module_name in ("digital_store", "digitalstore", "online_orders"):
        return True

    ntype = str(data_dict.get("type", "")).lower()
    if any(k in ntype for k in ("digital_store", "digitalstore", "online_order")):
        return True

    title = str(data_dict.get("title", "")).lower()
    message = str(data_dict.get("message", "")).lower()
    text = f"{title} {message}"
    digital_keywords = (
        "digital store", "digitalstore", "online order", "online store",
        "web store", "storefront", "store profile", "store domain",
        "store setting", "store visibility", "store hours", "store vacation",
        "store announcement", "customer review", "store review"
    )
    return any(k in text for k in digital_keywords)


def is_digital_store_customer_notification(data_dict: dict) -> bool:
    """
    Strictly match notifications meant for the Digital Store Customer mobile app.
    Filters out InventQ merchant/ERP notifications (product create/update, purchase orders,
    analytics sync, bulk inventory, POS offline orders, and merchant-only online order alerts).
    """
    meta = data_dict.get("additional_metadata") or {}
    if not isinstance(meta, dict):
        meta = {}

    audience = str(meta.get("audience", "")).lower()
    if audience in ("shop", "merchant", "admin", "retailer", "erp"):
        return False
    if meta.get("target_shop") is True:
        return False

    ntype = str(data_dict.get("type", "")).lower()
    if ntype in ("customer_order_cancelled", "analytics_sync"):
        return False

    # Reject offline / POS / ERP-only metadata
    channel = str(meta.get("channel", "")).lower()
    origin = str(meta.get("origin") or meta.get("order_origin") or "").upper()
    meta_type = str(meta.get("type", "")).lower()
    if channel == "pos" or origin == "OFFLINE" or meta.get("is_online") is False:
        return False
    if meta_type == "analytics_sync" or meta.get("purchase_id") or meta.get("product_id"):
        return False

    title = str(data_dict.get("title", "")).strip().lower()
    merchant_or_erp_prefixes = (
        "product created",
        "product updated",
        "product deleted",
        "purchase created",
        "purchase updated",
        "bulk inventory",
        "analytics sync",
        "new order placed",
        "new online order received",
        "new return request",
    )
    if any(title.startswith(prefix) for prefix in merchant_or_erp_prefixes):
        return False

    if audience == "customer":
        return True

    event_type = str(meta.get("event_type", "")).upper()
    if event_type in (
        "SHOP_ANNOUNCEMENT",
        "SHOP_VACATION_MODE",
        "ORDER_STATUS",
        "RETURN_REQUEST_CREATED",
        "RETURN_REQUEST_UPDATED",
        "RETURN_REQUEST_STATUS",
    ):
        return True

    category = str(meta.get("category", "")).lower()
    if category == "digital_store" or channel == "digital_store":
        return True

    return False


def sanitize_for_json(obj):
    if isinstance(obj, ObjectId):
        return str(obj)
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, dict):
        return {str(k): sanitize_for_json(v) for k, v in obj.items() if k != "_id"}
    if isinstance(obj, list):
        return [sanitize_for_json(v) for v in obj]
    return obj

# Multi-connection Connection Manager for WebSockets
class ConnectionManager:
    def __init__(self):
        # Maps conn_key -> List of active WebSocket connections
        self.active_connections: Dict[str, List[WebSocket]] = {}
        # Maps WebSocket -> client scope (e.g. 'digital_store' for customer mobile app)
        self.socket_scopes: Dict[WebSocket, str] = {}

    async def connect(
        self,
        conn_keys: List[str],
        websocket: WebSocket,
        scope: Optional[str] = None,
    ):
        await websocket.accept()
        if scope:
            self.socket_scopes[websocket] = scope.strip().lower()
        for key in conn_keys:
            if not key:
                continue
            if key not in self.active_connections:
                self.active_connections[key] = []
            if websocket not in self.active_connections[key]:
                self.active_connections[key].append(websocket)
        ic(f"[WS Connect] Registered connection for keys: {conn_keys}, scope={scope}")

    def disconnect(self, websocket: WebSocket):
        self.socket_scopes.pop(websocket, None)
        keys_to_delete = []
        for key, sockets in self.active_connections.items():
            if websocket in sockets:
                sockets.remove(websocket)
            if not sockets:
                keys_to_delete.append(key)
        for key in keys_to_delete:
            del self.active_connections[key]
        ic(f"[WS Disconnect] Socket removed from active connections")

    def _should_deliver_to_socket(self, ws: WebSocket, safe_message: dict) -> bool:
        scope = self.socket_scopes.get(ws, "")
        if scope in ("digital_store", "digitalstore", "customer"):
            return is_digital_store_customer_notification(safe_message)
        return True

    async def send_personal_message(self, message: dict, targets: List[str]) -> bool:
        """Sends message to all active tabs/connections matching any of the targets. Avoids duplicate delivery to same socket."""
        delivered_sockets = set()
        delivered = False
        safe_message = sanitize_for_json(message)
        
        all_keys = []
        for t in targets:
            if t:
                all_keys.extend([t, f"particular:{t}"])

        for key in all_keys:
            websockets = self.active_connections.get(key, [])
            dead_sockets = []
            for ws in list(websockets):
                if ws in delivered_sockets:
                    continue
                if not self._should_deliver_to_socket(ws, safe_message):
                    continue
                try:
                    await ws.send_json(safe_message)
                    delivered_sockets.add(ws)
                    delivered = True
                except Exception as e:
                    ic(f"[WS Send Error] Failed to send to {key}: {e}")
                    dead_sockets.append(ws)
            for dead_ws in dead_sockets:
                self.disconnect(dead_ws)

        return delivered

    async def broadcast(self, message: dict):
        """Broadcasts message to all currently connected clients across all users."""
        delivered_sockets = set()
        safe_message = sanitize_for_json(message)
        for conn_key, websockets in list(self.active_connections.items()):
            dead_sockets = []
            for ws in list(websockets):
                if ws in delivered_sockets:
                    continue
                if not self._should_deliver_to_socket(ws, safe_message):
                    continue
                try:
                    await ws.send_json(safe_message)
                    delivered_sockets.add(ws)
                except Exception:
                    dead_sockets.append(ws)
            for dead_ws in dead_sockets:
                self.disconnect(dead_ws)

manager = ConnectionManager()

@router.websocket("/ws/{user_id}")
async def websocket_endpoint(
    websocket: WebSocket,
    user_id: str,
    shop_id: Optional[str] = Query(None),
    scope: Optional[str] = Query(None),
    audience: Optional[str] = Query(None),
):
    effective_shop_id = shop_id or websocket.query_params.get("shop_id")
    effective_scope = scope or websocket.query_params.get("scope") or audience or websocket.query_params.get("audience")
    keys = [user_id]
    if effective_shop_id and effective_shop_id != user_id:
        keys.append(effective_shop_id)
    await manager.connect(keys, websocket, scope=effective_scope)
    try:
        # Keep connection open, handle heartbeats / client messages
        while True:
            data = await websocket.receive_text()
            if data == "ping" or "ping" in data:
                await websocket.send_text("pong")
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as e:
        ic(f"[WS Endpoint Exception] {e}")
        manager.disconnect(websocket)

@router.websocket("/ws/{target_type}/{user_id}")
async def websocket_endpoint_typed(
    websocket: WebSocket,
    user_id: str,
    target_type: str,
    shop_id: Optional[str] = Query(None),
    scope: Optional[str] = Query(None),
    audience: Optional[str] = Query(None),
):
    effective_shop_id = shop_id or websocket.query_params.get("shop_id")
    effective_scope = scope or websocket.query_params.get("scope") or audience or websocket.query_params.get("audience")
    keys = [user_id, f"{target_type}:{user_id}"]
    if effective_shop_id and effective_shop_id != user_id:
        keys.extend([effective_shop_id, f"{target_type}:{effective_shop_id}"])
    await manager.connect(keys, websocket, scope=effective_scope)
    try:
        while True:
            data = await websocket.receive_text()
            if data == "ping" or "ping" in data:
                await websocket.send_text("pong")
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as e:
        ic(f"[WS Endpoint Exception] {e}")
        manager.disconnect(websocket)


# Push Notification API (Triggered by Retailer / Services / RabbitMQ)
@router.post("/send")
async def send_notification(data: NotificationCreateSchema):
    collection = get_collection()
    now = datetime.utcnow()
    
    base_notif_data = {
        "title": data.title,
        "message": data.message,
        "type": data.type or "info",
        "target_type": data.target_type,
        "is_read": False,
        "read_at": None,
        "created_at": now,
        "additional_metadata": data.additional_metadata or {}
    }

    from core.configs.settings_config import SETTINGS
    if SETTINGS.ENVIRONMENT and SETTINGS.ENVIRONMENT.lower() in ("production", "prod"):
        if not is_digital_store_notification(base_notif_data):
            ic("[PROD FILTER] Suppressed non-digital-store notification in production:", data.title)
            return {"status": "suppressed_in_production", "title": data.title}

    # Case A: Broadcast to ALL connected users
    if data.target_type == "all":
        # Always store the broadcast notification in MongoDB
        broadcast_doc = {**base_notif_data, "user_id": None}
        insert_res = await collection.insert_one(broadcast_doc)
        notif_id = str(insert_res.inserted_id)

        # Broadcast live over WebSocket (ensure strictly clean JSON types)
        ws_payload = {
            "id": notif_id,
            "title": data.title,
            "message": data.message,
            "type": data.type or "info",
            "target_type": "all",
            "user_id": None,
            "is_read": False,
            "read_at": None,
            "created_at": now.isoformat(),
            "additional_metadata": data.additional_metadata or {}
        }
        await manager.broadcast(ws_payload)
        return {"status": "broadcasted", "id": notif_id}

    # Case B: Particular User IDs (or single user_id / shop_id)
    target_users = list(data.user_ids or [])
    if data.user_id and data.user_id not in target_users:
        target_users.append(data.user_id)

    meta_shop_id = None
    if data.additional_metadata and isinstance(data.additional_metadata, dict):
        meta_shop_id = data.additional_metadata.get("shop_id")

    if not target_users and meta_shop_id:
        target_users.append(meta_shop_id)

    if not target_users:
        raise HTTPException(status_code=400, detail="Must specify user_id or user_ids for particular notifications.")

    sent_count = 0
    stored_count = 0
    created_ids = []

    for user_id in target_users:
        user_notif = {**base_notif_data, "user_id": user_id}
        
        # Always store notification in MongoDB
        insert_res = await collection.insert_one(user_notif)
        notif_id = str(insert_res.inserted_id)
        created_ids.append(notif_id)
        stored_count += 1
        
        # Live push ONLY to the recipient's WebSocket connection(s)
        ws_payload = {
            "id": notif_id,
            "title": data.title,
            "message": data.message,
            "type": data.type or "info",
            "target_type": data.target_type or "particular",
            "user_id": user_id,
            "is_read": False,
            "read_at": None,
            "created_at": now.isoformat(),
            "additional_metadata": data.additional_metadata or {}
        }
        
        user_push_targets = [user_id]
        was_sent = await manager.send_personal_message(ws_payload, user_push_targets)
        if was_sent:
            sent_count += 1

    return {
        "status": "processed",
        "ids": created_ids,
        "sent_online": sent_count,
        "stored_db": stored_count
    }

# GET Notifications for a user (Persistent, Non-destructive)
@router.get("/")
async def get_notifications(
    user_id: str = Query(..., description="User ID to fetch notifications for"),
    shop_id: Optional[str] = Query(None, description="Shop ID"),
    unread_only: bool = Query(False, description="Filter only unread notifications"),
    limit: int = Query(100, description="Max notifications to fetch"),
    environment: Optional[str] = Query(None, description="Current environment (production vs development)"),
    scope: Optional[str] = Query(None, description="App scope filter (e.g. digital_store)"),
    audience: Optional[str] = Query(None, description="Audience filter (e.g. customer)")
):
    collection = get_collection()
    is_customer_app = (
        (scope or "").strip().lower() in ("digital_store", "digitalstore", "customer")
        or (audience or "").strip().lower() == "customer"
    )

    or_conditions = [
        {"user_id": user_id},
        {"user_ids": user_id},
        {"target_type": "all"}
    ]
    if shop_id:
        or_conditions.append({"user_id": shop_id})
        or_conditions.append({"user_ids": shop_id})
        or_conditions.append({"additional_metadata.shop_id": shop_id})

    query: dict = {"$or": or_conditions}
    if unread_only:
        query["is_read"] = False

    # Fetch extra candidate documents when filtering client-side so older ERP notifications
    # do not crowd out genuine Digital Store customer notifications.
    fetch_limit = max(limit * 5, 300) if is_customer_app else limit
    cursor = collection.find(query).sort("created_at", -1).limit(fetch_limit)
    notifications = await cursor.to_list(length=fetch_limit)
    
    result = []
    seen_ids = set()
    for notif in notifications:
        notif_id_str = str(notif.pop("_id"))
        if notif_id_str in seen_ids:
            continue
        seen_ids.add(notif_id_str)
        notif["id"] = notif_id_str
        if "created_at" in notif and isinstance(notif["created_at"], datetime):
            notif["created_at"] = notif["created_at"].isoformat()
        if "read_at" in notif and isinstance(notif["read_at"], datetime):
            notif["read_at"] = notif["read_at"].isoformat()
        # Default missing boolean
        if "is_read" not in notif:
            notif["is_read"] = False
        result.append(notif)

    if is_customer_app:
        result = [n for n in result if is_digital_store_customer_notification(n)][:limit]
        return result
        
    from core.configs.settings_config import SETTINGS
    is_prod = False
    if environment and environment.lower() in ("production", "prod"):
        is_prod = True
    elif SETTINGS.ENVIRONMENT and SETTINGS.ENVIRONMENT.lower() in ("production", "prod"):
        is_prod = True
        
    if is_prod:
        result = [n for n in result if is_digital_store_notification(n)]
        
    return result


# PATCH Mark a single notification as read
@router.patch("/{notification_id}/read")
async def mark_as_read(notification_id: str):
    collection = get_collection()
    try:
        res = await collection.update_one(
            {"_id": ObjectId(notification_id)},
            {"$set": {"is_read": True, "read_at": datetime.utcnow()}}
        )
        if res.matched_count == 0:
            raise HTTPException(status_code=404, detail="Notification not found")
        return {"status": "success", "id": notification_id, "is_read": True}
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid notification ID format")

# PATCH Mark all notifications as read for a user / shop
@router.patch("/read-all")
async def mark_all_as_read(
    user_id: Optional[str] = Query(None),
    shop_id: Optional[str] = Query(None),
    payload: Optional[MarkAllReadSchema] = Body(None)
):
    target_user_id = user_id or (payload.user_id if payload else None)
    target_shop_id = shop_id or (payload.shop_id if payload else None)
    
    if not target_user_id and not target_shop_id:
        raise HTTPException(status_code=400, detail="User ID or Shop ID is required")
    
    or_conditions = [
        {"target_type": "all"}
    ]
    if target_user_id:
        or_conditions.append({"user_id": target_user_id})
    if target_shop_id:
        or_conditions.append({"user_id": target_shop_id})
        or_conditions.append({"additional_metadata.shop_id": target_shop_id})
    
    collection = get_collection()
    now = datetime.utcnow()
    res = await collection.update_many(
        {
            "$or": or_conditions,
            "is_read": {"$ne": True}
        },
        {"$set": {"is_read": True, "read_at": now}}
    )
    return {"status": "success", "modified_count": res.modified_count}

# DELETE all notifications for a user / shop
@router.delete("/clear-all")
async def clear_all_notifications(
    user_id: Optional[str] = Query(None, description="User ID"),
    shop_id: Optional[str] = Query(None, description="Shop ID")
):
    if not user_id and not shop_id:
        raise HTTPException(status_code=400, detail="User ID or Shop ID is required")
        
    or_conditions = []
    if user_id:
        or_conditions.append({"user_id": user_id})
    if shop_id:
        or_conditions.append({"user_id": shop_id})
        or_conditions.append({"additional_metadata.shop_id": shop_id})
        
    collection = get_collection()
    res = await collection.delete_many({"$or": or_conditions})
    return {"status": "success", "deleted_count": res.deleted_count}

# DELETE a specific notification
@router.delete("/{notification_id}")
async def delete_notification(notification_id: str):
    collection = get_collection()
    try:
        res = await collection.delete_one({"_id": ObjectId(notification_id)})
        if res.deleted_count == 0:
            raise HTTPException(status_code=404, detail="Notification not found")
        return {"status": "deleted", "id": notification_id}
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid notification ID format")

