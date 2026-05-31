import json
import asyncio
import websockets
from kafka import KafkaProducer
import os
from datetime import datetime, timezone

# Pobranie brokera ze zmiennych środowiskowych
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:29092')

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

async def stream_binance():
    # Używamy streamu bookTicker - najszybsze źródło Bid/Ask na Binance
    url = "wss://stream.binance.com:9443/ws/btcusdt@bookTicker"
    
    print(f"Connecting to Binance: {url}")
    
    async with websockets.connect(url) as ws:
        print("Connected to Binance, streaming BTC-USDT Bid/Ask...")
        
        while True:
            try:
                response = await ws.recv()
                data = json.loads(response)
                
                # Binance bookTicker format: 'b' = best bid price, 'a' = best ask price
                bid_price = data.get('b')
                ask_price = data.get('a')
                
                if bid_price and ask_price:
                    payload = {
                        "exchange": "binance",
                        "symbol": "BTC/USDT",
                        "best_bid": float(bid_price),
                        "best_ask": float(ask_price),
                        "timestamp": datetime.now(timezone.utc).isoformat()
                    }
                    
                    # Wysyłamy na nowy temat: raw_market_data
                    producer.send('raw_market_data', value=payload)
                    producer.flush()
                    
                    print(f"Binance -> Bid: {payload['best_bid']} | Ask: {payload['best_ask']}")
                    
            except Exception as e:
                print(f"Binance Error: {e}")
                await asyncio.sleep(5) # Czekamy przed próbą ponownego połączenia
                break 

if __name__ == "__main__":
    while True:
        try:
            asyncio.run(stream_binance())
        except Exception as e:
            print(f"Reconnecting... {e}")
