#!/usr/bin/env python

import time
import logging
import threading
import sqlite3
from queue import Queue, Empty
from typing import Optional, Dict, Any
import json
from datetime import datetime

from sllurp.llrp import (
    LLRP_DEFAULT_PORT,
    LLRPReaderClient,
    LLRPReaderConfig,
)

from sap_integration import SAPIntegrationService

# -------- CONFIGURATION -------- #
PORT = LLRP_DEFAULT_PORT
DB_FILE = "tags_with_sap.db"

# -------- GLOBALS -------- #
READER: Optional[LLRPReaderClient] = None
TAG_QUEUE = Queue()
SAP_QUEUE = Queue()
stop_event = threading.Event()

# SAP Integration
sap_service = None

# Business Context - This should be configurable per operation
CURRENT_BUSINESS_CONTEXT = {
    "location": "WAREHOUSE_A",
    "operation": "INVENTORY",
    "user_id": "SYSTEM",
    "plant": "1000",
    "storage_location": "0001"
}

# -------- LOGGING SETUP -------- #
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# -------- DATABASE SETUP -------- #
def init_enhanced_db():
    """Initialize enhanced database with SAP tracking"""
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    
    # Enhanced tag_reads table
    c.execute('''
        CREATE TABLE IF NOT EXISTS tag_reads (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            epc_hex TEXT NOT NULL,
            epc_ascii TEXT,
            antenna TEXT,
            channel TEXT,
            seen_count TEXT,
            last_seen TEXT,
            sap_sent BOOLEAN DEFAULT FALSE,
            sap_status TEXT DEFAULT 'PENDING',
            sap_doc_number TEXT,
            sap_error_code TEXT,
            business_context TEXT,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    
    # Create indexes for performance
    c.execute('CREATE INDEX IF NOT EXISTS idx_epc_hex ON tag_reads(epc_hex)')
    c.execute('CREATE INDEX IF NOT EXISTS idx_sap_status ON tag_reads(sap_status)')
    c.execute('CREATE INDEX IF NOT EXISTS idx_created_at ON tag_reads(created_at)')
    
    conn.commit()
    conn.close()

def save_enhanced_tag_to_db(tag_data: Dict[str, Any], business_context: Dict[str, Any]) -> int:
    """Save tag with business context and SAP tracking"""
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    
    c.execute('''
        INSERT INTO tag_reads 
        (epc_hex, epc_ascii, antenna, channel, seen_count, last_seen, business_context)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    ''', (
        tag_data["epc_hex"],
        tag_data["epc_ascii"],
        str(tag_data["antenna"]),
        str(tag_data["channel"]),
        str(tag_data["seen_count"]),
        tag_data["last_seen"],
        json.dumps(business_context)
    ))
    
    tag_read_id = c.lastrowid
    conn.commit()
    conn.close()
    
    return tag_read_id

def update_sap_status(tag_read_id: int, sap_response):
    """Update SAP status in tag_reads table"""
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    
    c.execute('''
        UPDATE tag_reads 
        SET sap_sent = TRUE, sap_status = ?, sap_doc_number = ?, sap_error_code = ?
        WHERE id = ?
    ''', (
        sap_response.status,
        sap_response.sap_doc_number,
        sap_response.error_code,
        tag_read_id
    ))
    
    conn.commit()
    conn.close()

# -------- ENHANCED CALLBACKS -------- #
def enhanced_tag_report_cb(_reader, tag_reports):
    """Enhanced callback for tag reads with SAP integration"""
    for tag in tag_reports:
        try:
            epc = tag["EPC"]
            epc_hex = epc.decode("ascii").upper()
            
            # Try to decode ASCII representation
            try:
                epc_real_bytes = bytes.fromhex(epc.decode("ascii"))
                epc_real_ascii = epc_real_bytes.decode("ascii")
            except (UnicodeDecodeError, ValueError):
                epc_real_ascii = None
            
            # Format timestamp
            last_seen_raw = tag.get("LastSeenTimestampUTC")
            last_seen_str = datetime.fromtimestamp(
                last_seen_raw / 1_000_000
            ).strftime("%Y-%m-%d %H:%M:%S")
            
            tag_data = {
                "epc_hex": epc_hex,
                "epc_ascii": epc_real_ascii,
                "antenna": tag.get("AntennaID"),
                "channel": tag.get("ChannelIndex"),
                "seen_count": tag.get("TagSeenCount"),
                "last_seen": last_seen_str
            }
            
            # Add to processing queues
            TAG_QUEUE.put((tag_data, CURRENT_BUSINESS_CONTEXT.copy()))
            
        except Exception as e:
            logger.error(f"Error parsing tag: {e}")

# -------- PROCESSING THREADS -------- #
def process_tags_with_sap():
    """Process tags and send to SAP"""
    global sap_service
    
    while not stop_event.is_set():
        try:
            # Get tag data with business context
            tag_data, business_context = TAG_QUEUE.get(timeout=0.1)
            
            # Save to local database first
            tag_read_id = save_enhanced_tag_to_db(tag_data, business_context)
            
            logger.info(f"📦 New tag: {tag_data['epc_hex']} | "
                       f"Antenna: {tag_data['antenna']} | "
                       f"Context: {business_context['operation']}")
            
            # Send to SAP if service is configured
            if sap_service:
                try:
                    # Transform and send to SAP
                    payload = sap_service.transform_tag_to_sap_payload(tag_data, business_context)
                    sap_response = sap_service.send_to_sap(payload)
                    
                    # Save SAP transaction
                    transaction_id = sap_service.save_transaction(tag_read_id, payload, sap_response)
                    
                    # Update tag record with SAP status
                    update_sap_status(tag_read_id, sap_response)
                    
                    if sap_response.status == "SUCCESS":
                        logger.info(f"✅ SAP Success: {sap_response.sap_doc_number}")
                    else:
                        logger.warning(f"⚠️ SAP Error: {sap_response.error_code} - {sap_response.message}")
                        
                except Exception as sap_error:
                    logger.error(f"SAP Integration Error: {sap_error}")
                    # Tag is still saved locally even if SAP fails
            
        except Empty:
            continue
        except Exception as e:
            logger.error(f"Error in tag processing: {e}")

def sap_retry_worker():
    """Background worker to retry failed SAP transactions"""
    global sap_service
    
    while not stop_event.is_set():
        try:
            if sap_service:
                sap_service.retry_failed_transactions()
            time.sleep(60)  # Retry every minute
        except Exception as e:
            logger.error(f"Error in SAP retry worker: {e}")

# -------- CONFIGURATION FUNCTIONS -------- #
def configure_sap_integration(pi_po_endpoint: str, timeout: int = 30):
    """Configure SAP integration service"""
    global sap_service
    sap_service = SAPIntegrationService(pi_po_endpoint, timeout)
    logger.info(f"SAP Integration configured: {pi_po_endpoint}")

def set_business_context(location: str, operation: str, user_id: str, 
                        plant: str = "1000", storage_location: str = "0001"):
    """Set current business context for tag processing"""
    global CURRENT_BUSINESS_CONTEXT
    CURRENT_BUSINESS_CONTEXT = {
        "location": location,
        "operation": operation,
        "user_id": user_id,
        "plant": plant,
        "storage_location": storage_location
    }
    logger.info(f"Business context updated: {CURRENT_BUSINESS_CONTEXT}")

def get_sap_statistics():
    """Get SAP integration statistics"""
    if sap_service:
        return sap_service.get_transaction_stats()
    return {"message": "SAP service not configured"}

def get_failed_transactions():
    """Get failed SAP transactions for review"""
    if sap_service:
        return sap_service.get_pending_transactions()
    return []

# -------- MAIN RFID FUNCTIONS -------- #
def connect_reader_enhanced(ip_address: str):
    """Connect to RFID reader with enhanced configuration"""
    global READER
    
    init_enhanced_db()
    stop_event.clear()
    
    try:
        config = LLRPReaderConfig()
        config.reset_on_connect = True
        config.start_inventory = False
        config.tx_power = {1: 200, 2: 200, 3: 200, 4: 200}
        config.antennas = [1, 2, 3, 4]
        config.report_every_n_tags = 1
        config.reader_mode = 'MaxThroughput'
        config.search_mode = 'DualTarget'
        
        config.tag_content_selector = {
            'EnableAntennaID': True,
            'EnableChannelIndex': True,
            'EnablePeakRSSI': True,
            'EnableFirstSeenTimestamp': True,
            'EnableLastSeenTimestamp': True,
            'EnableTagSeenCount': True,
            'EnableAccessSpecID': True,
        }
        
        READER = LLRPReaderClient(ip_address, PORT, config)
        READER.add_tag_report_callback(enhanced_tag_report_cb)
        READER.connect()
        
        time.sleep(2)
        
        # Start processing threads
        tag_thread = threading.Thread(target=process_tags_with_sap, daemon=True)
        tag_thread.start()
        
        retry_thread = threading.Thread(target=sap_retry_worker, daemon=True)
        retry_thread.start()
        
        logger.info("✅ Enhanced RFID Reader with SAP integration connected successfully")
        
    except Exception as e:
        logger.error(f"Error connecting reader: {e}")
        raise

def start_inventory_enhanced():
    """Start inventory with enhanced logging"""
    if READER and READER.is_alive():
        READER.llrp.startInventory()
        logger.info("📡 Inventory started")
    else:
        raise Exception("Reader not connected")

def stop_inventory_enhanced():
    """Stop inventory"""
    if READER and READER.is_alive():
        READER.llrp.stopPolitely()
        logger.info("🛑 Inventory stopped")

def disconnect_reader_enhanced():
    """Disconnect reader and cleanup"""
    global READER
    stop_event.set()
    
    if READER and READER.is_alive():
        try:
            READER.disconnect()
            logger.info("👋 Reader disconnected")
        except Exception as e:
            logger.error(f"Error disconnecting: {e}")

# -------- REPORTING FUNCTIONS -------- #
def generate_reconciliation_report():
    """Generate reconciliation report for SAP transactions"""
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    
    # Get summary statistics
    c.execute('''
        SELECT 
            sap_status,
            COUNT(*) as count,
            COUNT(*) * 100.0 / (SELECT COUNT(*) FROM tag_reads WHERE sap_sent = 1) as percentage
        FROM tag_reads 
        WHERE sap_sent = 1 
        GROUP BY sap_status
    ''')
    
    status_summary = c.fetchall()
    
    # Get failed transactions
    c.execute('''
        SELECT epc_hex, sap_error_code, last_seen, business_context
        FROM tag_reads 
        WHERE sap_status = 'ERROR'
        ORDER BY last_seen DESC
        LIMIT 50
    ''')
    
    failed_transactions = c.fetchall()
    
    conn.close()
    
    report = {
        "timestamp": datetime.now().isoformat(),
        "status_summary": [
            {"status": row[0], "count": row[1], "percentage": round(row[2], 2)}
            for row in status_summary
        ],
        "recent_failures": [
            {
                "epc": row[0], 
                "error_code": row[1], 
                "timestamp": row[2],
                "context": json.loads(row[3]) if row[3] else {}
            }
            for row in failed_transactions
        ]
    }
    
    return report

# -------- EXAMPLE USAGE -------- #
if __name__ == "__main__":
    # Configure SAP integration (replace with your actual PI/PO endpoint)
    configure_sap_integration("http://your-sap-server:8000/sap/bc/srt/idoc")
    
    # Set business context for current operation
    set_business_context(
        location="WAREHOUSE_A",
        operation="GOODS_RECEIPT",
        user_id="OPERATOR_001",
        plant="1000",
        storage_location="0001"
    )
    
    # Connect to reader
    reader_ip = input("Enter RFID reader IP: ").strip()
    if reader_ip:
        try:
            connect_reader_enhanced(reader_ip)
            
            # Start inventory
            start_inventory_enhanced()
            
            # Keep running
            print("RFID Reader with SAP integration running...")
            print("Commands: [stop] [stats] [report] [context] [exit]")
            
            while True:
                cmd = input(">> ").strip().lower()
                
                if cmd == "stop":
                    stop_inventory_enhanced()
                elif cmd == "start":
                    start_inventory_enhanced()
                elif cmd == "stats":
                    stats = get_sap_statistics()
                    print(f"SAP Stats: {json.dumps(stats, indent=2)}")
                elif cmd == "report":
                    report = generate_reconciliation_report()
                    print(f"Reconciliation Report: {json.dumps(report, indent=2)}")
                elif cmd == "context":
                    print(f"Current Context: {json.dumps(CURRENT_BUSINESS_CONTEXT, indent=2)}")
                elif cmd == "exit":
                    break
                else:
                    print("Unknown command")
            
            # Cleanup
            disconnect_reader_enhanced()
            
        except Exception as e:
            logger.error(f"Application error: {e}")
    else:
        print("No IP address provided")
