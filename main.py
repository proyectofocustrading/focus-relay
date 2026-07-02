from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Request
from typing import Dict
import json
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Focus Trading - Relay Server")

class ConnectionManager:
    def __init__(self):
        # Maps client_id to WebSocket
        self.active_connections: Dict[str, WebSocket] = {}

    async def connect(self, websocket: WebSocket, client_id: str):
        await websocket.accept()
        self.active_connections[client_id] = websocket
        logger.info(f"Client connected: {client_id}")

    def disconnect(self, client_id: str):
        if client_id in self.active_connections:
            del self.active_connections[client_id]
            logger.info(f"Client disconnected: {client_id}")

    async def send_personal_message(self, message: dict, client_id: str):
        if client_id in self.active_connections:
            websocket = self.active_connections[client_id]
            try:
                await websocket.send_json(message)
                return True
            except Exception as e:
                logger.error(f"Error sending message to {client_id}: {e}")
                self.disconnect(client_id)
                return False
        return False

manager = ConnectionManager()

@app.get("/")
def read_root():
    return {"status": "Relay Server is running"}

@app.websocket("/ws/{client_id}")
async def websocket_endpoint(websocket: WebSocket, client_id: str):
    await manager.connect(websocket, client_id)
    try:
        while True:
            # We just keep the connection open. Client might send pings.
            data = await websocket.receive_text()
            logger.info(f"Received from {client_id}: {data}")
    except WebSocketDisconnect:
        manager.disconnect(client_id)
    except Exception as e:
        logger.error(f"Unexpected websocket error for {client_id}: {e}")
        manager.disconnect(client_id)

from typing import Dict, Any

@app.post("/webhook/{client_id}")
async def receive_webhook(client_id: str, payload: Dict[str, Any]):
    logger.info(f"Received webhook for {client_id}: {payload}")
    
    success = await manager.send_personal_message(payload, client_id)
    if success:
        return {"status": "success", "message": "Webhook relayed to client"}
    else:
        logger.warning(f"Client {client_id} not connected. Webhook dropped.")
        return {"status": "queued", "message": "Client not connected. Webhook dropped."}

