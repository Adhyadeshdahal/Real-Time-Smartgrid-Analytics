from collections import deque
from datetime import datetime, timedelta
import logging
import socket
import time
from turtle import pd
from typing import Dict, List, Optional
from matplotlib.pylab import default_rng
import numpy as np
from kafka import KafkaConsumer, KafkaProducer
import json

from pandas._config import config
# from cassandra.cluster import Cluster

class Config:
    """System configuration - easily adjustable for your deployment"""
    WHOLESALE_BASE = 0.08  
    WHOLESALE_PEAK_MULTIPLIER = 1.5  
    PRICE_ELASTICITY = 0.3 
    PEAK_HOURS = [7, 8, 9, 17, 18, 19, 20]  
    MAX_PRICE_CHANGE = 0.10  
    MIN_PRICE_MARGIN = 0.02  
    SUBSCRIBED_TOPIC = "smartgrid_prices_cassandra_copy"
    BOOTSTRAP_SERVER = "192.168.1.64:9092"
    CONSUMER_GROUP_ID = "smartgrid_group"

    #DISCOVERER
    BROADCAST_PORT = 9752
    BROADCAST_INTERVAL = 3  # seconds
    KAFKA_PORT = 9092
    DISCOVERY_TIMEOUT = 20  # seconds

# ==================== PRODUCER DISCOVERER ====================
class KafkaBrokerDiscoverer:
    """
    Runs on the Kafka producer machine.
    Discovers available Kafka brokers on the network.
    """
    
    def __init__(self):
        self.udp_socket = None
        self.discovered_brokers: Dict[str, Dict] = {}
        self.discovery_thread = None
        self.is_discovering = False
    
    def discover_broker(self, timeout: int = Config.DISCOVERY_TIMEOUT) -> Optional[str]:
        """
        Discover Kafka broker on the network.
        Returns: broker address in format 'ip:port' or None if not found
        """
        try:
            # Create UDP socket for receiving broadcasts
            self.udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.udp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.udp_socket.bind(('', Config.BROADCAST_PORT))
            self.udp_socket.settimeout(1)  # 1 second timeout for recv
            
            print(f"Listening for Kafka broker broadcasts on port {Config.BROADCAST_PORT}...")
            print(f"Discovery timeout: {timeout} seconds")
            
            start_time = time.time()
            
            while time.time() - start_time < timeout:
                try:
                    data, addr = self.udp_socket.recvfrom(1024)
                    broker_info = self._process_broadcast(data, addr)
                    
                    if broker_info:
                        broker_address = f"{broker_info['ip']}:{broker_info['kafka_port']}"
                        print(f"\n✓ Found Kafka broker!")
                        print(f"  Hostname: {broker_info['hostname']}")
                        print(f"  Address: {broker_address}")
                        print(f"  OS: {broker_info['os']}")
                        
                        self.udp_socket.close()
                        return broker_address
                        
                except socket.timeout:
                    # No data received, continue waiting
                    elapsed = int(time.time() - start_time)
                    remaining = timeout - elapsed
                    print(f"Searching... ({remaining}s remaining)", end='\r')
                    continue
                except Exception as e:
                    print(f"Error receiving broadcast: {e}")
            
            print("\n✗ No Kafka broker found within timeout period")
            self.udp_socket.close()
            return None
            
        except Exception as e:
            print(f"Error during discovery: {e}")
            if self.udp_socket:
                self.udp_socket.close()
            return None
    
    def _process_broadcast(self, data: bytes, addr: tuple) -> Optional[Dict]:
        """Process received broadcast message"""
        try:
            message = json.loads(data.decode('utf-8'))
            
            if message.get('type') == 'kafka_broker':
                broker_id = message['ip']
                self.discovered_brokers[broker_id] = message
                return message
                
        except Exception as e:
            print(f"Error processing broadcast from {addr}: {e}")
        
        return None
    
    def get_all_discovered_brokers(self) -> List[Dict]:
        """Get list of all discovered brokers"""
        return list(self.discovered_brokers.values())
    


#------------------------------------------------------------------------
# ==================== SMART GRID ENVIRONMENT ====================
#------------------------------------------------------------------------
class SmartGridEnv():
    """
    Smart Grid Environment with continuous action space
    Action: retail price (continuous value between PRICE_MIN and PRICE_MAX)
    """
    def __init__(self, num_customers=20, average_hourly_consumption=None,bootstrap_serv="192.168.1.64:9092"):
        super(SmartGridEnv, self).__init__()

        self.config = Config()
        self.num_customers = num_customers
        self.rng = default_rng()
        self.bootstrap_server=bootstrap_serv

        if average_hourly_consumption is None:
            self.avg_consumption_profile = np.array([
                1.5, 1.4, 1.3, 1.3, 1.35, 1.4, 1.6, 1.8,  # 0-7
                1.9, 1.92, 1.95, 1.98, 2.0, 2.05, 2.1, 2.2,  # 8-15
                2.4, 2.6, 2.75, 2.8, 2.78, 2.6, 2.3, 1.9  # 16-23
            ])
        else:
            if len(average_hourly_consumption) != 24:
                raise ValueError("Consumption profile must have 24 hours")
            self.avg_consumption_profile = average_hourly_consumption

        # State tracking
        self.current_step = 0   
        self.hour_of_day = 0
        self.day_of_week = 0
        self.month_of_year = 0

    def reset(self):
        """Reset environment to random starting point"""
        self.current_step = 0
        self.hour_of_day = self.rng.integers(0, 24)
        self.day_of_week = self.rng.integers(0, 7)
        self.month_of_year = self.rng.integers(0, 12)
    

    def _generate_synthetic_data(self, num_customers=20, days=365):
        """Generate realistic synthetic smart meter data & stream via Kafka"""

        print("  Streaming synthetic smart meter data to Kafka...")

        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_server,
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )

        start_date = datetime(2025, 1, 2)
        initial_hour=19
        for day in range(days):
            for hour in range(initial_hour,24):
                
                baseline = self.avg_consumption_profile[hour]
                price_effect = 1.0
                # price_effect = 1.0 - config.PRICE_ELASTICITY * (retail_price - 0.20)
                baseline = baseline * price_effect
                timestamp = start_date + timedelta(days=day, hours=hour)

                consumptions = np.random.poisson(baseline, size=num_customers).astype(float)

                hour_factor = 0.5 + 0.5 * np.sin((hour - 6) * np.pi / 12)
                day_of_week = timestamp.weekday()
                week_factor = 1.2 if day_of_week < 5 else 0.8

                consumptions = [c * hour_factor * week_factor for c in consumptions]

                # STREAM EACH CUSTOMER’S HOURLY RECORD
                for customer_id, consumption in enumerate(consumptions):

                    msg = {
                        "timestamp": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "year": timestamp.year,
                        "month": timestamp.month,
                        "day": timestamp.day,
                        "hour": hour,
                        "day_of_week": day_of_week,
                        "customer_id": customer_id,
                        "consumption_kwh": round(consumption, 3),
                        "wholesale_price_per_kwh": round(
                            self.config.WHOLESALE_BASE *
                            (self.config.WHOLESALE_PEAK_MULTIPLIER if hour in self.config.PEAK_HOURS else 1.0), 4
                        )
                    }

                    key = f"{timestamp.strftime('%Y-%m-%d-%H')}-{customer_id}".encode('utf-8')
                    producer.send("smartgrid_prices_cassandra_copy", key=key, value=msg)

                # flush each hour (optional)
                producer.flush()

                print(f"Sent hour {hour} for day {timestamp.day}")
                #fill_daily_aggregate()
                # Stream in realtime → wait 1 minute per hour
                time.sleep(60)
            initial_hour=0  # reset for next day


    
if __name__ == "__main__":
    discoverer=KafkaBrokerDiscoverer()
    broker_address=discoverer.discover_broker()
    if broker_address:
        env = SmartGridEnv(num_customers=20, bootstrap_serv=broker_address)
    else:
        env = SmartGridEnv(num_customers=20)
    env._generate_synthetic_data(num_customers=20, days=7)  # Generate data for 7 days