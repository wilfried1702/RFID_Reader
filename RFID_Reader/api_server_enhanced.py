from fastapi import FastAPI, Request, Query, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from typing import Optional, Dict, Any
import json
import sqlite3
import asyncio
from datetime import datetime
import threading

from rfid_sap_integrated import (
    configure_sap_integration,
    set_business_context,
    connect_reader_enhanced,
    disconnect_reader_enhanced,
    start_inventory_enhanced,
    stop_inventory_enhanced,
    get_sap_statistics,
    get_failed_transactions,
    generate_reconciliation_report,
    TAG_QUEUE
)
from queue import Empty

app = FastAPI(title="RFID SAP Integration API", version="2.0.0")

# Global state
reader_connected = False
inventory_running = False
current_reader_ip = None

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Pydantic models for request validation
class SAPConfigRequest(BaseModel):
    endpoint: str
    timeout: Optional[int] = 30

class BusinessContextRequest(BaseModel):
    location: str
    operation: str
    user_id: str
    plant: Optional[str] = "1000"
    storage_location: Optional[str] = "0001"

class ReaderConnectionRequest(BaseModel):
    ip: str

# -------- SAP CONFIGURATION ENDPOINTS -------- #
@app.post("/api/sap/configure")
async def configure_sap(request: SAPConfigRequest):
    """Configure SAP PI/PO integration"""
    try:
        configure_sap_integration(request.endpoint, request.timeout)
        return {
            "status": "success",
            "message": f"SAP integration configured for endpoint: {request.endpoint}",
            "endpoint": request.endpoint,
            "timeout": request.timeout
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to configure SAP: {str(e)}")

@app.post("/api/sap/business-context")
async def set_context(request: BusinessContextRequest):
    """Set business context for tag processing"""
    try:
        set_business_context(
            location=request.location,
            operation=request.operation,
            user_id=request.user_id,
            plant=request.plant,
            storage_location=request.storage_location
        )
        return {
            "status": "success",
            "message": "Business context updated",
            "context": request.dict()
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to set context: {str(e)}")

@app.get("/api/sap/statistics")
async def get_statistics():
    """Get SAP integration statistics"""
    try:
        stats = get_sap_statistics()
        return {"status": "success", "statistics": stats}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get statistics: {str(e)}")

@app.get("/api/sap/failed-transactions")
async def get_failed():
    """Get failed SAP transactions"""
    try:
        failed = get_failed_transactions()
        return {"status": "success", "failed_transactions": failed}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get failed transactions: {str(e)}")

@app.get("/api/sap/reconciliation-report")
async def get_reconciliation():
    """Generate reconciliation report"""
    try:
        report = generate_reconciliation_report()
        return {"status": "success", "report": report}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to generate report: {str(e)}")

# -------- READER CONTROL ENDPOINTS -------- #
@app.post("/api/reader/connect")
async def connect_reader(request: ReaderConnectionRequest):
    """Connect to RFID reader with SAP integration"""
    global reader_connected, current_reader_ip
    
    try:
        connect_reader_enhanced(request.ip)
        reader_connected = True
        current_reader_ip = request.ip
        
        return {
            "status": "success",
            "message": f"Connected to enhanced RFID reader at {request.ip}",
            "ip": request.ip,
            "sap_enabled": True
        }
    except Exception as e:
        reader_connected = False
        current_reader_ip = None
        raise HTTPException(status_code=500, detail=f"Connection failed: {str(e)}")

@app.post("/api/reader/disconnect")
async def disconnect_reader():
    """Disconnect RFID reader"""
    global reader_connected, inventory_running, current_reader_ip
    
    try:
        disconnect_reader_enhanced()
        reader_connected = False
        inventory_running = False
        current_reader_ip = None
        
        return {
            "status": "success",
            "message": "Reader disconnected successfully"
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Disconnect failed: {str(e)}")

@app.post("/api/reader/start-inventory")
async def start_inventory():
    """Start inventory with SAP integration"""
    global inventory_running
    
    if not reader_connected:
        raise HTTPException(status_code=400, detail="Reader not connected")
    
    try:
        start_inventory_enhanced()
        inventory_running = True
        
        return {
            "status": "success",
            "message": "Inventory started with SAP integration",
            "sap_enabled": True
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to start inventory: {str(e)}")

@app.post("/api/reader/stop-inventory")
async def stop_inventory():
    """Stop inventory"""
    global inventory_running
    
    try:
        stop_inventory_enhanced()
        inventory_running = False
        
        return {
            "status": "success",
            "message": "Inventory stopped"
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to stop inventory: {str(e)}")

@app.get("/api/reader/status")
async def get_reader_status():
    """Get current reader status"""
    return {
        "connected": reader_connected,
        "inventory_running": inventory_running,
        "reader_ip": current_reader_ip,
        "sap_integration": True
    }

# -------- DATABASE QUERY ENDPOINTS -------- #
@app.get("/api/tags/enhanced")
async def get_enhanced_tags(
    date: Optional[str] = Query(None),
    start_time: Optional[str] = Query(None),
    end_time: Optional[str] = Query(None),
    sap_status: Optional[str] = Query(None),
    operation: Optional[str] = Query(None),
    limit: Optional[int] = Query(100)
):
    """Get enhanced tag data with SAP status"""
    try:
        conn = sqlite3.connect('tags_with_sap.db')
        c = conn.cursor()
        
        query = "SELECT * FROM tag_reads"
        conditions = []
        params = []
        
        if date:
            if start_time and end_time:
                conditions.append("(last_seen BETWEEN ? AND ?)")
                params.extend([f"{date} {start_time}", f"{date} {end_time}"])
            else:
                conditions.append("(DATE(last_seen) = ?)")
                params.append(date)
        
        if sap_status:
            conditions.append("sap_status = ?")
            params.append(sap_status)
        
        if operation:
            conditions.append("business_context LIKE ?")
            params.append(f"%{operation}%")
        
        if conditions:
            query += " WHERE " + " AND ".join(conditions)
        
        query += " ORDER BY created_at DESC LIMIT ?"
        params.append(limit)
        
        c.execute(query, params)
        rows = c.fetchall()
        conn.close()
        
        # Convert to structured format
        columns = [
            "id", "epc_hex", "epc_ascii", "antenna", "channel", "seen_count",
            "last_seen", "sap_sent", "sap_status", "sap_doc_number", 
            "sap_error_code", "business_context", "created_at"
        ]
        
        structured = []
        for row in rows:
            tag_dict = dict(zip(columns, row))
            # Parse business context JSON
            if tag_dict['business_context']:
                try:
                    tag_dict['business_context'] = json.loads(tag_dict['business_context'])
                except:
                    pass
            structured.append(tag_dict)
        
        return {
            "status": "success",
            "count": len(structured),
            "tags": structured
        }
        
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Database query failed: {str(e)}")

@app.get("/api/dashboard/summary")
async def get_dashboard_summary():
    """Get dashboard summary with SAP metrics"""
    try:
        conn = sqlite3.connect('tags_with_sap.db')
        c = conn.cursor()
        
        # Total tags processed
        c.execute("SELECT COUNT(*) FROM tag_reads")
        total_tags = c.fetchone()[0]
        
        # SAP integration stats
        c.execute("""
            SELECT 
                sap_status,
                COUNT(*) as count
            FROM tag_reads 
            WHERE sap_sent = 1
            GROUP BY sap_status
        """)
        sap_stats = dict(c.fetchall())
        
        # Today's activity
        today = datetime.now().strftime('%Y-%m-%d')
        c.execute("SELECT COUNT(*) FROM tag_reads WHERE DATE(created_at) = ?", (today,))
        today_tags = c.fetchone()[0]
        
        # Recent errors
        c.execute("""
            SELECT epc_hex, sap_error_code, last_seen
            FROM tag_reads 
            WHERE sap_status = 'ERROR'
            ORDER BY created_at DESC
            LIMIT 5
        """)
        recent_errors = [
            {"epc": row[0], "error": row[1], "timestamp": row[2]}
            for row in c.fetchall()
        ]
        
        conn.close()
        
        # Calculate success rate
        total_sap = sum(sap_stats.values()) if sap_stats else 0
        success_rate = 0
        if total_sap > 0:
            success_count = sap_stats.get('SUCCESS', 0)
            success_rate = round((success_count / total_sap) * 100, 2)
        
        return {
            "status": "success",
            "summary": {
                "total_tags_processed": total_tags,
                "today_tags": today_tags,
                "sap_success_rate": success_rate,
                "sap_statistics": sap_stats,
                "recent_errors": recent_errors,
                "reader_status": {
                    "connected": reader_connected,
                    "inventory_running": inventory_running,
                    "ip": current_reader_ip
                }
            }
        }
        
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get summary: {str(e)}")

# -------- WEBSOCKET FOR LIVE DATA -------- #
clients = []

@app.websocket("/ws/live-tags-enhanced")
async def websocket_enhanced_tags(websocket: WebSocket):
    """Enhanced WebSocket for live tag data with SAP status"""
    await websocket.accept()
    clients.append(websocket)
    
    try:
        while True:
            await asyncio.sleep(0.5)
            tags = []
            
            # Get tags from queue (non-blocking)
            try:
                while True:
                    tag_data, context = TAG_QUEUE.get_nowait()
                    
                    # Enhance with timestamp and SAP info
                    enhanced_tag = {
                        **tag_data,
                        "business_context": context,
                        "timestamp": datetime.now().isoformat(),
                        "sap_integration": True
                    }
                    tags.append(enhanced_tag)
                    
            except Empty:
                pass
            
            if tags:
                await websocket.send_json({
                    "type": "live_tags",
                    "data": tags,
                    "count": len(tags)
                })
                
    except WebSocketDisconnect:
        if websocket in clients:
            clients.remove(websocket)

# -------- UTILITY ENDPOINTS -------- #
@app.get("/api/health")
async def health_check():
    """Health check endpoint"""
    return {
        "status": "healthy",
        "timestamp": datetime.now().isoformat(),
        "reader_connected": reader_connected,
        "inventory_running": inventory_running,
        "sap_integration": True
    }

@app.get("/api/version")
async def get_version():
    """Get API version info"""
    return {
        "api_version": "2.0.0",
        "features": [
            "RFID tag reading",
            "SAP PI/PO integration",
            "Transaction reconciliation",
            "Real-time monitoring",
            "Business context tracking"
        ],
        "sap_integration": True
    }

# -------- ERROR HANDLERS -------- #
@app.exception_handler(Exception)
async def general_exception_handler(request: Request, exc: Exception):
    return JSONResponse(
        status_code=500,
        content={
            "status": "error",
            "message": f"Internal server error: {str(exc)}",
            "timestamp": datetime.now().isoformat()
        }
    )

# -------- STARTUP EVENT -------- #
@app.on_event("startup")
async def startup_event():
    print("🚀 Enhanced RFID SAP Integration API started")
    print("📊 Available endpoints:")
    print("   - SAP Configuration: /api/sap/*")
    print("   - Reader Control: /api/reader/*")
    print("   - Enhanced Data: /api/tags/enhanced")
    print("   - Dashboard: /api/dashboard/summary")
    print("   - Live WebSocket: /ws/live-tags-enhanced")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
