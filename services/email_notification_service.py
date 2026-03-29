"""
Email Notification Service
Listens to all cluster events to mimic sending email notifications.
Demonstrates setting up a temporary, exclusive queue bound to a Fanout exchange.
"""

import json
import time
from typing import Dict, Any

import pika
from pika.adapters.blocking_connection import BlockingChannel
from pika.spec import BasicProperties, Basic

from config import setup_logging, get_rabbitmq_connection_params

logger = setup_logging('email_notification')

def callback(ch: BlockingChannel, method: Basic.Deliver, properties: BasicProperties, body: bytes) -> None:
    """Processes system-wide events to trigger notifications."""
    try:
        data: Dict[str, Any] = json.loads(body)
    except json.JSONDecodeError as e:
        logger.error(f"Failed to decode system event: {e}")
        return

    event = data.get('event_type', 'unknown_event')
    order_id = data.get('order_id', 'UNKNOWN')
    item = data.get('item', 'an item')
    status = data.get('status', 'Processing')
    
    logger.info(f"System Event Triggered: '{event}' for Order {order_id}")
    logger.debug(f"Sending notification payload to email provider (Simulated)")
    
    # Simulate email dispatch API latency
    time.sleep(1) 
    
    logger.info(f"Notification successfully delivered to customer for {item} (Status: {status})")

def main() -> None:
    """Starts the service to observe all ecosystem events."""
    logger.info("Initializing Email Notification Service...")
    
    try:
        connection_params = get_rabbitmq_connection_params()
        connection = pika.BlockingConnection(connection_params)
        channel = connection.channel()

        # Fanout exchange to receive ALL notifications system-wide
        exchange_name = 'events_exchange'
        channel.exchange_declare(exchange=exchange_name, exchange_type='fanout')

        # Since this is an observer service, define an exclusive queue that is discarded on disconnect.
        # Queue name is dynamically assigned by RabbitMQ
        result = channel.queue_declare(queue='', exclusive=True)
        queue_name = result.method.queue

        channel.queue_bind(exchange=exchange_name, queue=queue_name)

        logger.info("Awaiting system events. Press CTRL+C to exit.")

        channel.basic_consume(
            queue=queue_name, 
            on_message_callback=callback, 
            auto_ack=True
        )

        channel.start_consuming()

    except pika.exceptions.AMQPConnectionError as e:
        logger.critical(f"Failed to connect to RabbitMQ broker: {e}")
    except KeyboardInterrupt:
        logger.info("Email Notification Service shutting down gracefully (KeyboardInterrupt).")
    except Exception as e:
        logger.critical(f"Unexpected error in Notification Service: {e}", exc_info=True)
    finally:
        if 'connection' in locals() and connection.is_open:
            connection.close()
            logger.info("RabbitMQ connection closed.")

if __name__ == '__main__':
    main()
