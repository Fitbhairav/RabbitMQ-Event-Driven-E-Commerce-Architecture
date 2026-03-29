"""
Shipping Service
Responsible for processing orders ready for shipment.
Uses topic-based routing to ignore digital orders and handle physical priority.
"""

import json
import time
from typing import Dict, Any

import pika
from pika.adapters.blocking_connection import BlockingChannel
from pika.spec import BasicProperties, Basic

from config import setup_logging, get_rabbitmq_connection_params

logger = setup_logging('shipping_service')

def callback(ch: BlockingChannel, method: Basic.Deliver, properties: BasicProperties, body: bytes) -> None:
    """Handles parsing and processing of shipping requests."""
    try:
        data: Dict[str, Any] = json.loads(body)
    except json.JSONDecodeError as e:
        logger.error(f"Malformed message body received: {e}")
        return

    order_id = data.get('order_id', 'UNKNOWN')
    routing_key = method.routing_key
    
    # We only receive physical orders because of how we bound to the topic exchange
    logger.info(f"Shipping Dept received Order {order_id} with Routing Key: '{routing_key}'")
    
    if "express" in routing_key:
        logger.info("[1-DAY EXPEDITED SHIPPING] Packaging item immediately!")
        time.sleep(1)
    elif "standard" in routing_key:
        logger.info("[STANDARD 5-DAY SHIPPING] Adding to warehouse standard queue.")
        time.sleep(3)
    else:
        logger.warning(f"[UNKNOWN SHIPPING PRIORITY] Falling back to standard processing...")
        time.sleep(3)
        
    logger.info(f"Shipment for Order {order_id} ready for dispatch.")
    
    # Publish success event
    data['status'] = 'Shipped'
    data['event_type'] = 'order_shipped'
    
    try:
        ch.exchange_declare(exchange='events_exchange', exchange_type='fanout')
        ch.basic_publish(
            exchange='events_exchange',
            routing_key='',
            body=json.dumps(data)
        )
        logger.debug(f"Published order_shipped event for {order_id}")
    except Exception as e:
        logger.error(f"Failed to publish shipment event: {e}")

def main() -> None:
    """Initializes RabbitMQ connection and begins consuming shipping signals."""
    logger.info("Initializing Shipping Service...")
    
    try:
        connection_params = get_rabbitmq_connection_params()
        connection = pika.BlockingConnection(connection_params)
        channel = connection.channel()

        # Topic Exchange Setup
        exchange_name = 'shipping_topic'
        queue_name = 'physical_shipping_queue'
        
        channel.exchange_declare(exchange=exchange_name, exchange_type='topic')
        channel.queue_declare(queue=queue_name, durable=True)

        # Topic Binding: We only care about "physical" orders.
        # Format: "order.<type>.<speed>". The '*' requires exactly one word block.
        # Example Matching: "order.physical.express", "order.physical.standard"
        # Example Ignored: "order.digital.download", "order"
        binding_key = 'order.physical.*'
        
        channel.queue_bind(exchange=exchange_name, queue=queue_name, routing_key=binding_key)

        logger.info(f"Awaiting shipping requests (Topic: {binding_key}). Press CTRL+C to exit.")

        channel.basic_consume(
            queue=queue_name, 
            on_message_callback=callback, 
            auto_ack=True
        )

        channel.start_consuming()

    except pika.exceptions.AMQPConnectionError as e:
        logger.critical(f"Failed to connect to RabbitMQ broker: {e}")
    except KeyboardInterrupt:
        logger.info("Shipping Service shutting down gracefully (KeyboardInterrupt).")
    except Exception as e:
        logger.critical(f"Unexpected error in Shipping Service: {e}", exc_info=True)
    finally:
        if 'connection' in locals() and connection.is_open:
            connection.close()
            logger.info("RabbitMQ connection closed.")

if __name__ == '__main__':
    main()
