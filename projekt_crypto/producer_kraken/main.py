import json
import asyncio
import websockets
from kafka import KafkaProducer
import os
from datetime import datetime, timezone

KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:29092')

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

async def stream_kraken():
    url = "wss://ws.kraken.com"
    async with websockets.connect(url) as ws:
        subscribe_msg = {
            "event": "subscribe",
            "pair": ["XBT/USD"],
            "subscription": {"name": "ticker"}
        }
        await ws.send(json.dumps(subscribe_msg))
        
        print("Connected to Kraken, streaming BTC-USD Bid/Ask...")
        while True:
            try:
                response = await ws.recv()
                data = json.loads(response)
                
                # Kraken zwraca dane w specyficznym formacie listy
                if isinstance(data, list):
                    # 'a' to tablica ask, 'b' to tablica bid. Indeks [0] to cena.
                    ask_price = data[1].get('a', [0])[0]
                    bid_price = data[1].get('b', [0])[0]
                    
                    if float(ask_price) > 0 and float(bid_price) > 0:
                        payload = {
                            "exchange": "kraken",
                            "symbol": "BTC/USD",
                            "best_bid": float(bid_price),
                            "best_ask": float(ask_price),
                            "timestamp": datetime.now(timezone.utc).isoformat()
                        }
                        
                        # Wysyłamy na nowy temat: raw_market_data
                        producer.send('raw_market_data', value=payload)
                        producer.flush()
                        
                        print(f"Kraken  -> Bid: {payload['best_bid']} | Ask: {payload['best_ask']}", flush=True)
            except Exception as e:
                print(f"Kraken Error: {e}")
                await asyncio.sleep(5)
                break

if __name__ == "__main__":
    while True:
        try:
            asyncio.run(stream_kraken())
        except Exception as e:
            print(f"Reconnecting... {e}")
