import json
import uuid
import logging
import pika

from django.shortcuts import render, redirect
from django.http import JsonResponse, HttpRequest, HttpResponse
from django.views.decorators.csrf import csrf_exempt

logger = logging.getLogger(__name__)

def order_page(request: HttpRequest) -> HttpResponse:
    """Renders the frontend form for creating simulated orders."""
    return render(request, 'orders/order_form.html')

@csrf_exempt
def submit_order(request: HttpRequest) -> JsonResponse:
    """API Endpoint to submit a new order to the event bus."""
    if request.method != 'POST':
        return JsonResponse({'status': 'error', 'message': 'Method not allowed'}, status=405)

    item: str = request.POST.get('item', 'Generic Item')
    
    try:
        price: float = float(request.POST.get('price', 0.0))
    except ValueError:
        logger.warning(f"Invalid price submitted for '{item}': {request.POST.get('price')}")
        return JsonResponse({'status': 'error', 'message': 'Invalid price format'}, status=400)
        
    order_type: str = request.POST.get('type', 'physical')
    speed: str = request.POST.get('speed', 'standard')
    
    order_data = {
        'order_id': str(uuid.uuid4())[:8],
        'item': item,
        'price': price,
        'type': order_type,
        'speed': speed,
    }

    logger.info(f"Received new order submission for {item} (Order ID: {order_data['order_id']})")

    try:
        # Utilize a context manager to ensure safe connection cleanup 
        # Configure this to pull from settings.py or environment variables in a real production app.
        connection_params = pika.ConnectionParameters(host='localhost')
        with pika.BlockingConnection(connection_params) as connection:
            channel = connection.channel()

            # 1. Broadly Emit "order_placed" via Fanout
            channel.exchange_declare(exchange='events_exchange', exchange_type='fanout')
            event_data = order_data.copy()
            event_data['event_type'] = 'order_placed'
            
            # Fire-and-forget publish
            channel.basic_publish(
                exchange='events_exchange',
                routing_key='',
                body=json.dumps(event_data)
            )

            # 2. Command the Inventory system to evaluate stock via Direct routing
            channel.exchange_declare(exchange='inventory_req_exchange', exchange_type='direct')
            channel.basic_publish(
                exchange='inventory_req_exchange',
                routing_key='check_stock',
                body=json.dumps(order_data),
                properties=pika.BasicProperties(
                    # Inform RabbitMQ to persist this message to disk in case the broker restarts
                    delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE 
                )
            )
            
            logger.info(f"Order emitted to MQ pipeline successfully: {order_data['order_id']}")

        return JsonResponse({
            'status': 'success', 
            'order_id': order_data['order_id']
        })
    
    except pika.exceptions.AMQPConnectionError as e:
        logger.critical(f"Failed to connect to primary RabbitMQ Broker: {e}")
        return JsonResponse({'status': 'error', 'message': 'Broker connection failed. Is RabbitMQ running?'}, status=503)
    except Exception as e:
        logger.critical(f"Server critically faulted during order submittal: {e}", exc_info=True)
        return JsonResponse({'status': 'error', 'message': 'Internal order routing failure'}, status=500)
