"""
Payment Service
Processes incoming payments with manual ACKs.
Demonstrates the use of Dead Letter Exchanges for rejected messages.
"""

import json
import time
import random
from typing import Dict, Any

import pika
from pika.adapters.blocking_connection import BlockingChannel
from pika.spec import BasicProperties, Basic

from config import setup_logging, get_rabbitmq_connection_params

logger = setup_logging('payment_service')

def callback(ch: BlockingChannel, method: Basic.Deliver, properties: BasicProperties, body: bytes) -> None:
    """Handles payment processing for incoming orders."""
    try:
        data: Dict[str, Any] = json.loads(body)
    except json.JSONDecodeError as e:
        logger.error(f"Malformed message body received: {e}")
        # Reject and discard invalid messages entirely
        ch.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
        return

    order_id = data.get('order_id', 'UNKNOWN')
    price = data.get('price', 0)
    
    logger.info(f"Processing payment of ${price} for Order {order_id}")
    
    # Simulate payment processing transaction time
    time.sleep(2) 
    
    # Simulate a 20% payment failure rate for testing
    if random.random() < 0.20:
        logger.warning(f"[DECLINED] Payment Failed for {order_id}. Rejecting message!")
        
        # We explicitly REJECT the AMQP message and DO NOT requeue it.
        # Since the queue was bound to a DLX at creation, RabbitMQ will route it to the dead letter queue.
        ch.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
        publish_event(ch, 'payment_failed', data)
    else:
        logger.info(f"[APPROVED] Payment Success for {order_id}.")
        data['status'] = 'Paid'
        
        # Manually ACK the message to confirm success back to RabbitMQ
        ch.basic_ack(delivery_tag=method.delivery_tag)
        
        publish_event(ch, 'payment_success', data)
        publish_shipping(ch, data)

def publish_event(ch: BlockingChannel, event_type: str, data: Dict[str, Any]) -> None:
    """Emits payment-level events to the architecture's fanout exchange."""
    data['event_type'] = event_type
    try:
        ch.basic_publish(
            exchange='events_exchange',
            routing_key='',
            body=json.dumps(data)
        )
        logger.debug(f"Published {event_type} event for {data.get('order_id')}")
    except Exception as e:
        logger.error(f"Failed to publish {event_type} event: {e}")

def publish_shipping(ch: BlockingChannel, data: Dict[str, Any]) -> None:
    """Routes paid orders to the correct fulfillment channel via a topic exchange."""
    # Shipping relies on "dynamic" routing keys. Example: "order.physical.express"
    routing_key = f"order.{data.get('type')}.{data.get('speed')}"
    logger.debug(f"Routing to Shipping with Topic Key: {routing_key}")
    
    ch.exchange_declare(exchange='shipping_topic', exchange_type='topic')
    try:
        ch.basic_publish(
            exchange='shipping_topic',
            routing_key=routing_key,
            body=json.dumps(data)
        )
        logger.info(f"Order {data.get('order_id')} successfully handed off to Shipping.")
    except Exception as e:
        logger.error(f"Failed to route {data.get('order_id')} to Shipping: {e}")

def main() -> None:
    """Initializes RabbitMQ configuration and starts consuming payment messages."""
    logger.info("Initializing Payment Service...")
    
    try:
        connection_params = get_rabbitmq_connection_params()
        connection = pika.BlockingConnection(connection_params)
        channel = connection.channel()

        # Step 1: Configure Dead Letter infrastructure for failures
        dlx_name = 'dlx_payment'
        dlq_name = 'dead_letter_payment_queue'
        
        channel.exchange_declare(exchange=dlx_name, exchange_type='direct')
        channel.queue_declare(queue=dlq_name, durable=True)
        channel.queue_bind(exchange=dlx_name, queue=dlq_name, routing_key='payment_failed_rk')

        # Step 2: Configure main queue to pipe failures to our DLX
        queue_args = {
            'x-dead-letter-exchange': dlx_name,
            'x-dead-letter-routing-key': 'payment_failed_rk'
        }
        channel.queue_declare(queue='payment_queue', durable=True, arguments=queue_args)

        logger.info("Awaiting incoming payments. Press CTRL+C to exit.")
        
        # QoS prefetch=1 ensures this worker only processes 1 task at a time natively
        channel.basic_qos(prefetch_count=1)

        channel.basic_consume(
            queue='payment_queue', 
            on_message_callback=callback, 
            auto_ack=False # Required for explicit Ack/Reject
        )
        
        channel.start_consuming()
        
    except pika.exceptions.AMQPConnectionError as e:
        logger.critical(f"Failed to connect to RabbitMQ broker: {e}")
    except KeyboardInterrupt:
        logger.info("Payment Service shutting down gracefully (KeyboardInterrupt).")
    except Exception as e:
        logger.critical(f"Unexpected error in Payment Service: {e}", exc_info=True)
    finally:
        if 'connection' in locals() and connection.is_open:
            connection.close()
            logger.info("RabbitMQ connection gracefully closed.")

if __name__ == '__main__':
    main()
