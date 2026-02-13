import json
import time
from kafka import KafkaProducer
from websocket import create_connection
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class CoinbaseProducer:
    def __init__(self, kafka_bootstrap_servers='localhost:9092'):
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',
            retries=3
        )
        self.ws_url = "wss://ws-feed.exchange.coinbase.com"
        
    def stream_prices(self, products=['BTC-USD', 'ETH-USD', 'SOL-USD']):
        """Stream real-time price data from Coinbase"""
        ws = create_connection(self.ws_url)
        
        subscribe_message = {
            "type": "subscribe",
            "channels": [{"name": "ticker", "product_ids": products}]
        }
        
        ws.send(json.dumps(subscribe_message))
        logger.info(f"Subscribed to {products}")
        
        try:
            while True:
                message = ws.recv()
                data = json.loads(message)
                
                if data.get('type') == 'ticker':
                    event = {
                        'product_id': data['product_id'],
                        'price': float(data['price']),
                        'volume_24h': float(data.get('volume_24h', 0)),
                        'timestamp': data['time'],
                        'best_bid': float(data.get('best_bid', 0)),
                        'best_ask': float(data.get('best_ask', 0))
                    }
                    
                    self.producer.send('crypto-prices-raw', value=event)
                    logger.info(f"Sent: {event['product_id']} @ ${event['price']}")
                    
        except KeyboardInterrupt:
            logger.info("Shutting down producer...")
        finally:
            ws.close()
            self.producer.close()

if __name__ == "__main__":
    producer = CoinbaseProducer()
    producer.stream_prices()