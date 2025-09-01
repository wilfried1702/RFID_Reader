#!/usr/bin/env python

import json
import time
import logging
import requests
import sqlite3
from datetime import datetime
from typing import Optional, Dict, Any
from dataclasses import dataclass
from enum import Enum

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class TransactionStatus(Enum):
    PENDING = "PENDING"
    SUCCESS = "SUCCESS"
    ERROR = "ERROR"
    RETRY = "RETRY"

@dataclass
class SAPResponse:
    status: str
    sap_doc_number: Optional[str] = None
    error_code: Optional[str] = None
    message: Optional[str] = None

class SAPIntegrationService:
    def __init__(self, pi_po_endpoint: str, timeout: int = 30):
        self.pi_po_endpoint = pi_po_endpoint
        self.timeout = timeout
        self.session = requests.Session()
        self.init_transaction_db()
    
    def init_transaction_db(self):
        """Initialize database for tracking SAP transactions"""
        conn = sqlite3.connect('sap_transactions.db')
        c = conn.cursor()
        c.execute('''
            CREATE TABLE IF NOT EXISTS sap_transactions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                tag_read_id INTEGER,
                epc_hex TEXT NOT NULL,
                transaction_type TEXT,
                payload TEXT,
                status TEXT DEFAULT 'PENDING',
                sap_doc_number TEXT,
                error_code TEXT,
                error_message TEXT,
                created_at TEXT,
                updated_at TEXT,
                retry_count INTEGER DEFAULT 0,
                FOREIGN KEY (tag_read_id) REFERENCES tag_reads (id)
            )
        ''')
        conn.commit()
        conn.close()
    
    def transform_tag_to_sap_payload(self, tag_data: Dict[str, Any], 
                                   business_context: Dict[str, Any]) -> Dict[str, Any]:
        """
        Transform RFID tag data to SAP-compatible format
        
        Args:
            tag_data: Raw RFID tag data
            business_context: Additional context (location, operation, user)
        
        Returns:
            SAP-compatible payload
        """
        timestamp = datetime.now().strftime("%m/%d/%Y, %I:%M:%S %p")
        
        payload = {
            "epc_hex": tag_data["epc_hex"],
            "epc_ascii": tag_data.get("epc_ascii", ""),
            "antenna": tag_data["antenna"],
            "channel": tag_data["channel"],
            "seen": tag_data["seen_count"],
            "timestamp": timestamp,
            # Business context
            "location": business_context.get("location", "DEFAULT_LOCATION"),
            "operation": business_context.get("operation", "INVENTORY"),
            "user_id": business_context.get("user_id", "SYSTEM"),
            "plant": business_context.get("plant", "1000"),
            "storage_location": business_context.get("storage_location", "0001")
        }
        
        return payload
    
    def send_to_sap(self, payload: Dict[str, Any]) -> SAPResponse:
        """
        Send data to SAP via PI/PO
        
        Args:
            payload: SAP-compatible data payload
            
        Returns:
            SAPResponse object with status and details
        """
        try:
            headers = {
                'Content-Type': 'application/json',
                'Accept': 'application/json'
            }
            
            logger.info(f"Sending payload to SAP: {json.dumps(payload, indent=2)}")
            
            response = self.session.post(
                self.pi_po_endpoint,
                json=payload,
                headers=headers,
                timeout=self.timeout
            )
            
            response.raise_for_status()
            
            # Parse SAP response
            sap_response_data = response.json()
            
            if sap_response_data.get("status") == "SUCCESS":
                return SAPResponse(
                    status="SUCCESS",
                    sap_doc_number=sap_response_data.get("sap_doc_number"),
                    message="Transaction successful"
                )
            else:
                return SAPResponse(
                    status="ERROR",
                    error_code=sap_response_data.get("code", "UNKNOWN_ERROR"),
                    message=sap_response_data.get("message", "Unknown error")
                )
                
        except requests.exceptions.Timeout:
            logger.error(f"Timeout sending to SAP: {self.pi_po_endpoint}")
            return SAPResponse(
                status="ERROR",
                error_code="TIMEOUT",
                message="Request timeout"
            )
        except requests.exceptions.RequestException as e:
            logger.error(f"Error sending to SAP: {e}")
            return SAPResponse(
                status="ERROR",
                error_code="CONNECTION_ERROR",
                message=str(e)
            )
        except json.JSONDecodeError as e:
            logger.error(f"Invalid JSON response from SAP: {e}")
            return SAPResponse(
                status="ERROR",
                error_code="INVALID_RESPONSE",
                message="Invalid JSON response from SAP"
            )
    
    def save_transaction(self, tag_read_id: int, payload: Dict[str, Any], 
                        sap_response: SAPResponse) -> int:
        """Save transaction to database for tracking and reconciliation"""
        conn = sqlite3.connect('sap_transactions.db')
        c = conn.cursor()
        
        now = datetime.now().isoformat()
        
        c.execute('''
            INSERT INTO sap_transactions 
            (tag_read_id, epc_hex, transaction_type, payload, status, 
             sap_doc_number, error_code, error_message, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            tag_read_id,
            payload["epc_hex"],
            payload.get("operation", "INVENTORY"),
            json.dumps(payload),
            sap_response.status,
            sap_response.sap_doc_number,
            sap_response.error_code,
            sap_response.message,
            now,
            now
        ))
        
        transaction_id = c.lastrowid
        conn.commit()
        conn.close()
        
        return transaction_id
    
    def get_pending_transactions(self) -> list:
        """Get transactions that need retry"""
        conn = sqlite3.connect('sap_transactions.db')
        c = conn.cursor()
        
        c.execute('''
            SELECT * FROM sap_transactions 
            WHERE status IN ('PENDING', 'RETRY') AND retry_count < 3
            ORDER BY created_at ASC
        ''')
        
        rows = c.fetchall()
        conn.close()
        
        # Convert to dict format
        columns = ['id', 'tag_read_id', 'epc_hex', 'transaction_type', 'payload', 
                  'status', 'sap_doc_number', 'error_code', 'error_message', 
                  'created_at', 'updated_at', 'retry_count']
        
        return [dict(zip(columns, row)) for row in rows]
    
    def retry_failed_transactions(self):
        """Retry failed/pending transactions"""
        pending = self.get_pending_transactions()
        
        for transaction in pending:
            try:
                payload = json.loads(transaction['payload'])
                sap_response = self.send_to_sap(payload)
                
                # Update transaction status
                conn = sqlite3.connect('sap_transactions.db')
                c = conn.cursor()
                
                c.execute('''
                    UPDATE sap_transactions 
                    SET status = ?, sap_doc_number = ?, error_code = ?, 
                        error_message = ?, updated_at = ?, retry_count = retry_count + 1
                    WHERE id = ?
                ''', (
                    sap_response.status,
                    sap_response.sap_doc_number,
                    sap_response.error_code,
                    sap_response.message,
                    datetime.now().isoformat(),
                    transaction['id']
                ))
                
                conn.commit()
                conn.close()
                
                logger.info(f"Retried transaction {transaction['id']}: {sap_response.status}")
                
            except Exception as e:
                logger.error(f"Error retrying transaction {transaction['id']}: {e}")
    
    def get_transaction_stats(self) -> Dict[str, int]:
        """Get transaction statistics for monitoring"""
        conn = sqlite3.connect('sap_transactions.db')
        c = conn.cursor()
        
        stats = {}
        
        # Count by status
        c.execute('SELECT status, COUNT(*) FROM sap_transactions GROUP BY status')
        for status, count in c.fetchall():
            stats[status.lower()] = count
        
        # Total transactions
        c.execute('SELECT COUNT(*) FROM sap_transactions')
        stats['total'] = c.fetchone()[0]
        
        # Success rate
        if stats['total'] > 0:
            success_count = stats.get('success', 0)
            stats['success_rate'] = round((success_count / stats['total']) * 100, 2)
        else:
            stats['success_rate'] = 0
        
        conn.close()
        return stats

# Example usage
if __name__ == "__main__":
    # Initialize SAP integration service
    sap_service = SAPIntegrationService(
        pi_po_endpoint="http://your-pi-po-server:8000/sap/bc/srt/idoc"
    )
    
    # Example tag data
    sample_tag = {
        "epc_hex": "3039303948493739473837",
        "epc_ascii": "0909HI79G87",
        "antenna": 1,
        "channel": "5",
        "seen_count": 1,
        "last_seen": "2025-01-07 14:30:00"
    }
    
    # Business context
    business_context = {
        "location": "WAREHOUSE_A",
        "operation": "GOODS_RECEIPT",
        "user_id": "USER123",
        "plant": "1000",
        "storage_location": "0001"
    }
    
    # Transform and send
    payload = sap_service.transform_tag_to_sap_payload(sample_tag, business_context)
    response = sap_service.send_to_sap(payload)
    
    print(f"SAP Response: {response}")
