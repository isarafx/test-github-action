from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
import sqlite3
import asyncio
from datetime import datetime
import random
from fastapi import BackgroundTasks
import os
import json
from fastapi.middleware.cors import CORSMiddleware


app = FastAPI()
app.mount("/static", StaticFiles(directory="static"), name="static")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:4200"],  # or ["*"] for all origins (not recommended for prod)
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
templates = Jinja2Templates(directory="templates")
active_connections = []

class ConnectionManager:
    def __init__(self):
        self.active_connections: set[WebSocket] = set()

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.add(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.discard(websocket)

    async def broadcast(self, message: str):
        for connection in self.active_connections.copy():
            try:
                await connection.send_text(message)
            except Exception:
                self.disconnect(connection)

manager = ConnectionManager()

@app.get("/", response_class=HTMLResponse)
def get(request: Request):
    conn = sqlite3.connect("workflows.db")
    cur = conn.cursor()
    cur.execute("SELECT Workflow_Id, Workflow_Name FROM Workflow")
    workflows = cur.fetchall()
    workflow_data = []
    for workflow_id, workflow_name in workflows:
        cur.execute("""
            SELECT Notification_Id, Message FROM Notification
            WHERE Workflow_Id=?
            ORDER BY Notification_Id ASC
        """, (workflow_id,))
        notis = cur.fetchall()
        workflow_data.append({
            "id": workflow_id,
            "name": workflow_name,
            "notis": [{"id": nid, "msg": msg} for nid, msg in notis]
        })
    conn.close()
    return templates.TemplateResponse("index.html", {"request": request, "workflows": workflow_data})

@app.get("/get-notis/{workflow_id}")
def get_notis(workflow_id: str):
    conn = sqlite3.connect("workflows.db")
    cur = conn.cursor()
    cur.execute("""
        SELECT Notification_Id, Message FROM Notification
        WHERE Workflow_Id=?
        ORDER BY Notification_Id ASC
    """, (workflow_id,))
    notis = [{"Notification_Id": nid, "Message": msg} for nid, msg in cur.fetchall()]
    conn.close()
    return JSONResponse({"notis": notis})

@app.post("/add-noti/{workflow_id}")
async def add_notification(workflow_id: str, background_tasks: BackgroundTasks):
    now = datetime.now().strftime("%m/%d/%Y %I:%M:%S %p")
    message = generate_message(workflow_id)
    payload = {
        "MesssageType": "RESPONSEAFTERQUEUEMOVEMENT",
        "MessageContent": message
    }
    json_string = json.dumps(payload)
    token_id = str(random.randint(1000000, 9999999))
    queue_name = "Random Queue"
    queue_id = str(random.randint(9000, 13000))
    print("DB Path:", os.path.abspath("workflows.db"))
    try:
        conn = sqlite3.connect("workflows.db")
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO Notification (Message, Token_Id, Created_At, Queue_Name, Queue_Id, Workflow_Id)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (message, token_id, now, queue_name, queue_id, workflow_id))
        conn.commit()
        conn.close()
        print("INSERTED!")
        # Broadcast to WebSocket clients (do in background so API isn't blocked)
        background_tasks.add_task(manager.broadcast, json_string)
        return {"status": "ok"}
    except Exception as e:
        print("DB ERROR:", e)
        return {"status": "fail", "error": str(e)}


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    active_connections.append(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        if websocket in active_connections:
            active_connections.remove(websocket)

@app.websocket("/ws/notifications")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()  # Just keep the connection alive
    except WebSocketDisconnect:
        manager.disconnect(websocket)

@app.post("/api/workflows")
async def get_workflows(request: Request):
    import sqlite3
    data = await request.json()
    page = int(data.get("PageNumber", 1))
    rows = int(data.get("RowsPerPage", 10))
    noti_count = int(data.get("NotificationsPerWorkflow", 3))
    offset = (page - 1) * rows

    conn = sqlite3.connect("workflows.db")
    cur = conn.cursor()

    # Get workflows ordered by latest notification (desc)
    cur.execute("""
        SELECT w.Workflow_Id, w.Workflow_Name
        FROM Workflow w
        LEFT JOIN Notification n ON w.Workflow_Id = n.Workflow_Id
        GROUP BY w.Workflow_Id
        ORDER BY MAX(n.Notification_Id) DESC
        LIMIT ? OFFSET ?
    """, (rows, offset))
    workflows = cur.fetchall()

    result = []
    for workflow_id, workflow_name in workflows:
        # Get notifications for this workflow (newest first)
        cur.execute("""
            SELECT Message, Token_Id, Created_At, Queue_Name, Queue_Id
            FROM Notification
            WHERE Workflow_Id=?
            ORDER BY Notification_Id DESC
            LIMIT ?
        """, (workflow_id, noti_count))
        notifications = [
            {
                "Message": msg,
                "Token_Id": token_id,
                "Created_At": created_at,
                "Queue_Name": queue_name,
                "Queue_Id": queue_id
            }
            for msg, token_id, created_at, queue_name, queue_id in cur.fetchall()
        ]

        # Get all queues for this workflow
        cur.execute("""
            SELECT QM_Id, QM_Code, QM_Name FROM Queue
            WHERE Workflow_Id=?
        """, (workflow_id,))
        queues = [
            {
                "QM_Id": qm_id,
                "QM_Code": qm_code,
                "QM_Name": qm_name
            }
            for qm_id, qm_code, qm_name in cur.fetchall()
        ]

        # Count total notifications
        cur.execute("SELECT COUNT(*) FROM Notification WHERE Workflow_Id=?", (workflow_id,))
        notifications_count = cur.fetchone()[0]

        result.append({
            "Workflow_Id": workflow_id,
            "Workflow_Name": workflow_name,
            "NotificationsCount": str(notifications_count),
            "Notifications": notifications,
            "Queues": queues
        })
    conn.close()
    return JSONResponse(result)

@app.post("/send-msg/{noti_id}")
async def send_message(noti_id: int):
    conn = sqlite3.connect("workflows.db")
    cur = conn.cursor()
    cur.execute("SELECT Message FROM Notification WHERE Notification_Id=?", (noti_id,))
    row = cur.fetchone()
    conn.close()
    if not row:
        return {"status": "not found"}
    text = row[0]
    payload = {
        "MesssageType": "RESPONSEAFTERQUEUEMOVEMENT",
        "MessageContent": text
    }
    import json
    for ws in active_connections[:]:
        try:
            await ws.send_text(json.dumps(payload))
        except Exception:
            try:
                active_connections.remove(ws)
            except ValueError:
                pass
    return {"status": "sent"}

def generate_message(workflow_id):
    queue_id = random.randint(1000, 9999)
    action = random.choice(["Respond RFQ", "Accept RFQ", "Reject RFQ"])
    token_id = random.randint(10000000, 99999999)
    from_status = random.choice([
        "From Executed Order", "From Responded RFQs", "From Pending RFQs",
        "From Ready for Booking", "From Cancelled Trade Ideas", "From Rejected Order"
    ])
    workflow_type = random.choice([
        "COM Order", "TSY Order", "TSY Booking", "COM Trade", "BOND Pipeline", 
        "BOND Booking", "FX Pipeline", "EQ Pipeline", "COM Pipeline", "BOND Order",
        "EQ Trade"
    ])
    order_id = random.randint(1000000, 9999999)
    number1 = random.randint(1000, 9999)
    number2 = random.randint(9000, 13000)
    number3 = 16777215
    number4 = random.randint(1000, 9999)
    number5 = random.randint(1000, 9999)
    message = (f"R{queue_id}RAP:{action}:{token_id}:{from_status}::"
               f"Workflow {workflow_id} - {workflow_type}::{order_id}::{number1}::::"
               f"{number2}::{number3}::{number4}::{number5}")
    return message