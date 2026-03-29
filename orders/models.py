from django.db import models

class Order(models.Model):
    """
    Stub Order Model.
    
    This application heavily leverages an event-driven architecture using RabbitMQ. 
    State mutations and data persistence regarding Orders are technically deferred
    to the autonomous microservices (e.g. `services/`).
    
    In a real production system, this model would encapsulate core order details
    (status, user_id, timestamps, price, items) and the `views.py` controllers
    would persist to the PostgreSQL database *before* emitting the `order_placed`
    event to the messaging pipeline. 
    """
    class Meta:
        # We define managed=False since we haven't actually created this schema.
        # This keeps Django's ORM happy during migrations and introspection.
        managed = False
