import os
import logging
import pika

def setup_logging(service_name: str) -> logging.Logger:
    """Configures a standardized stdout logger for microservices."""
    logger = logging.getLogger(service_name)
    logger.setLevel(logging.INFO)
    
    # Avoid duplicate logs if calling multiple times
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            '%(asctime)s - [%(levelname)s] - %(name)s: %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        
    return logger

def get_rabbitmq_connection_params() -> pika.ConnectionParameters:
    """Constructs ConnectionParameters based on environment variables."""
    host = os.environ.get('RABBITMQ_HOST', 'localhost')
    port = int(os.environ.get('RABBITMQ_PORT', 5672))
    user = os.environ.get('RABBITMQ_USER', 'guest')
    password = os.environ.get('RABBITMQ_PASSWORD', 'guest')
    
    credentials = pika.PlainCredentials(user, password)
    return pika.ConnectionParameters(
        host=host, 
        port=port, 
        credentials=credentials
    )
