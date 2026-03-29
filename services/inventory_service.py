"""
Inventory Service
Verifies stock availability for incoming orders.
Listens to 'inventory_requests' queue and publishes results.
"""

import json
import time
import random
from typing import Dict, Any

import pika
from pika.adapters.blocking_connection import BlockingChannel
from pika.spec import BasicProperties, Basic

from config import setup_logging, get_rabbitmq_connection_params

logger = setup_logging('inventory_service')

def callback(ch: BlockingChannel, method: Basic.Deliver, properties: BasicProperties, body: bytes) -> None:
    """Handles incoming inventory check requests."""
    try:
        data: Dict[str, Any] = json.loads(body)
    except json.JSONDecodeError as e:
        logger.error(f"Failed to decode message body: {e}")
        return

    order_id = data.get('order_id', 'UNKNOWN')
    item = data.get('item', 'Unknown Item')
    
    logger.info(f"Verifying stock for Order {order_id} - Item: {item}")
    
    # Simulate database lookup for inventory check
    time.sleep(1) 
    
    # Simulate a 90% in-stock success rate
    if random.random() < 0.90:
        logger.info(f"[Success] {item} is in stock for Order {order_id}.")
        publish_event(ch, 'inventory_success', data)
        publish_to_payment(ch, data)
    else:
        logger.warning(f"[Failed] {item} is out of stock for Order {order_id}.")
        data['status'] = 'Out of Stock'
        publish_event(ch, 'inventory_failed', data)

def publish_event(ch: BlockingChannel, event_type: str, data: Dict[str, Any]) -> None:
    """Publishes an event to the global events exchange."""
    data['event_type'] = event_type
    ch.exchange_declare(exchange='events_exchange', exchange_type='fanout')
    
    try:
        ch.basic_publish(
            exchange='events_exchange',
            routing_key='',
            body=json.dumps(data)
        )
        logger.debug(f"Published {event_type} event for Order {data.get('order_id')}")
    except Exception as e:
        logger.error(f"Failed to publish event {event_type}: {e}")

def publish_to_payment(ch: BlockingChannel, data: Dict[str, Any]) -> None:
    """Routes an in-stock order to the payment queue."""
    # Declare the payment queue explicitly to ensure it exists with correct DLX parameters
    queue_args = {
        'x-dead-letter-exchange': 'dlx_payment',
        'x-dead-letter-routing-key': 'payment_failed_rk'
    }
    ch.queue_declare(queue='payment_queue', durable=True, arguments=queue_args)
    
    try:
        ch.basic_publish(
            exchange='',
            routing_key='payment_queue',
            body=json.dumps(data),
            properties=pika.BasicProperties(
                delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE
            )
        )
        logger.debug(f"Routed Order {data.get('order_id')} to payment_queue")
    except Exception as e:
        logger.error(f"Failed to route Order {data.get('order_id')} to payment: {e}")

def main() -> None:
    """Main entrypoint for the Inventory Service execution."""
    logger.info("Starting Inventory Service...")
    
    try:
        connection_params = get_rabbitmq_connection_params()
        connection = pika.BlockingConnection(connection_params)
        channel = connection.channel()

        # Declare routing exchange and queue
        exchange_name = 'inventory_req_exchange'
        queue_name = 'inventory_requests'
        
        channel.exchange_declare(exchange=exchange_name, exchange_type='direct')
        channel.queue_declare(queue=queue_name, durable=True)
        channel.queue_bind(exchange=exchange_name, queue=queue_name, routing_key='check_stock')

        logger.info("Awaiting inventory requests. Press CTRL+C to exit.")
        channel.basic_consume(
            queue=queue_name, 
            on_message_callback=callback, 
            auto_ack=True
        )
        channel.start_consuming()
        
    except pika.exceptions.AMQPConnectionError as e:
        logger.critical(f"Failed to connect to RabbitMQ broker: {e}")
    except KeyboardInterrupt:
        logger.info("Inventory Service shutting down gracefully (KeyboardInterrupt)")
    except Exception as e:
        logger.critical(f"Unexpected error in Inventory Service: {e}", exc_info=True)
    finally:
        if 'connection' in locals() and connection.is_open:
            connection.close()
            logger.info("RabbitMQ connection closed.")

if __name__ == '__main__':
    main()
