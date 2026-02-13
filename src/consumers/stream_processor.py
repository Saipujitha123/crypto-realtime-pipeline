import json
from kafka import KafkaConsumer
from datetime import datetime, timedelta, timezone
import psycopg2
from collections import defaultdict
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class StreamProcessor:
    def __init__(self):
        self.consumer = KafkaConsumer(
            'crypto-prices-raw',
            bootstrap_servers='localhost:9092',
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            group_id='crypto-processor',
            auto_offset_reset='latest'
        )
        
        self.db_conn = psycopg2.connect(
            dbname='crypto_analytics',
            user='pujitha',
            host='localhost'
        )
        
        self.window_size = timedelta(minutes=1)
        self.windows = defaultdict(list)
        
    def process_stream(self):
        """Process incoming events and store in DB"""
        logger.info("Starting stream processor...")
        
        for message in self.consumer:
            event = message.value
            
            # Store raw event
            self.store_raw_event(event)
            
            # Add to windowing buffer
            product_id = event['product_id']
            self.windows[product_id].append(event)
            
            # Check if window should close
            self.process_windows()
            
    def store_raw_event(self, event):
        """Store raw price event"""
        try:
            with self.db_conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO raw_prices 
                    (product_id, price, volume_24h, best_bid, best_ask, timestamp)
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, (
                    event['product_id'],
                    event['price'],
                    event['volume_24h'],
                    event['best_bid'],
                    event['best_ask'],
                    event['timestamp']
                ))
                self.db_conn.commit()
                logger.info(f"Stored: {event['product_id']} @ ${event['price']}")
        except Exception as e:
            logger.error(f"Error storing event: {e}")
            self.db_conn.rollback()
            
    def process_windows(self):
        """Process 1-minute windows and create aggregates"""
        now = datetime.now(timezone.utc)
        
        for product_id, events in list(self.windows.items()):
            if not events:
                continue
                
            # Parse timestamp and make it timezone-aware
            timestamp_str = events[0]['timestamp'].replace('Z', '+00:00')
            oldest_time = datetime.fromisoformat(timestamp_str)
            
            # Ensure oldest_time is timezone-aware
            if oldest_time.tzinfo is None:
                oldest_time = oldest_time.replace(tzinfo=timezone.utc)
            
            if now - oldest_time >= self.window_size:
                prices = [e['price'] for e in events]
                
                aggregate = {
                    'product_id': product_id,
                    'window_start': oldest_time,
                    'window_end': now,
                    'avg_price': sum(prices) / len(prices),
                    'min_price': min(prices),
                    'max_price': max(prices),
                    'volume': sum(e['volume_24h'] for e in events),
                    'num_trades': len(events),
                    'price_change_pct': ((prices[-1] - prices[0]) / prices[0]) * 100 if prices[0] != 0 else 0
                }
                
                self.store_aggregate(aggregate)
                self.windows[product_id] = []
                
    def store_aggregate(self, agg):
        """Store aggregated metrics"""
        try:
            with self.db_conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO price_aggregates_1min 
                    (product_id, window_start, window_end, avg_price, min_price, 
                     max_price, volume, price_change_pct, num_trades)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    agg['product_id'],
                    agg['window_start'],
                    agg['window_end'],
                    agg['avg_price'],
                    agg['min_price'],
                    agg['max_price'],
                    agg['volume'],
                    agg['price_change_pct'],
                    agg['num_trades']
                ))
                self.db_conn.commit()
                logger.info(f"Stored aggregate for {agg['product_id']}")
        except Exception as e:
            logger.error(f"Error storing aggregate: {e}")
            self.db_conn.rollback()

if __name__ == "__main__":
    processor = StreamProcessor()
    processor.process_stream()