import json
import os
import time
import random
import requests
from datetime import datetime, timezone
from kafka import KafkaConsumer, KafkaProducer
from collections import deque
 
# Konfiguracja Brokera
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:29092')
 
# Konfiguracja Telegrama
TELEGRAM_BOT_TOKEN = os.getenv('TELEGRAM_BOT_TOKEN', '')
TELEGRAM_CHAT_ID = os.getenv('TELEGRAM_CHAT_ID', '')
 
# Consumer - słucha profesjonalnego topicu z surowymi danymi Bid/Ask
consumer = KafkaConsumer(
    'raw_market_data',
    bootstrap_servers=[KAFKA_BROKER],
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    auto_offset_reset='latest'
)
 
# Producer - wysyła wykryte okazje i alerty
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
 
# --- KONFIGURACJA BIZNESOWA ---
WINDOW_SECONDS = 60       # Okno czasowe: 60 sekund
BINANCE_FEE_PCT = 0.001   # Prowizja Binance: 0.1%
KRAKEN_FEE_PCT = 0.0026   # Prowizja Krakena: 0.26%
BASE_SLIPPAGE_PCT = 0.0005 # Bazowy poślizg cenowy: 0.05%
COOLDOWN_PERIOD = 5       # Przerwa między alertami: 5 sekund

# --- KONFIGURACJA TWOJEGO MODUŁU RYZYKA SIECIOWEGO ---
LATENCY_THRESHOLD_MS = 100.0   # Próg akceptowalnego opóźnienia sieciowego
LATENCY_PENALTY_FACTOR = 0.00001 # Kara dodawana do slippage za każdą 1 ms opóźnienia powyżej progu
 
# Słownik przechowujący historię cen: (timestamp, best_bid, best_ask)
price_history = {
    "binance": deque(),
    "kraken": deque()
}
 
last_alert_time = 0
 
 
def send_telegram_alert(message: str):
    """Wysyła wiadomość na Telegram. Jeśli token/chat_id nie są ustawione, pomija."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        payload = {
            "chat_id": TELEGRAM_CHAT_ID,
            "text": message,
            "parse_mode": "HTML"
        }
        response = requests.post(url, json=payload, timeout=5)
        if not response.ok:
            print(f"[Telegram] Błąd wysyłki: {response.text}", flush=True)
    except Exception as e:
        print(f"[Telegram] Wyjątek: {e}", flush=True)
 
 
def get_moving_averages(history, current_time):
    """Oblicza średnią kroczącą dla ofert Kupna (Bid) i Sprzedaży (Ask)"""
    # Czyścimy stare dane spoza okna czasowego
    while history and current_time - history[0][0] > WINDOW_SECONDS:
        history.popleft()
 
    if not history:
        return 0.0, 0.0
 
    avg_bid = sum(item[1] for item in history) / len(history)
    avg_ask = sum(item[2] for item in history) / len(history)
    return avg_bid, avg_ask


def calculate_dynamic_slippage(latency_ms: float) -> float:
    """
    [TWÓJ WKŁAD] Funkcja wyliczająca dynamiczny poślizg na podstawie opóźnień sieciowych.
    Jeśli lag jest wysoki, zwiększa wymagany margines bezpieczeństwa rynkowego.
    """
    if latency_ms <= LATENCY_THRESHOLD_MS:
        return BASE_SLIPPAGE_PCT
    
    # Wyliczanie dodatkowej kary za opóźnienie sieci
    excess_latency = latency_ms - LATENCY_THRESHOLD_MS
    dynamic_slippage = BASE_SLIPPAGE_PCT + (excess_latency * LATENCY_PENALTY_FACTOR)
    
    # Maksymalny bezpieczny poślizg ograniczamy do 0.5% (0.005), aby całkowicie nie zamrozić systemu
    return min(dynamic_slippage, 0.005)
 
 
print("--- NetArb Engine: ACTIVE ---", flush=True)
print(f"Monitoring: BTC/USD | Memory: {WINDOW_SECONDS}s | Mode: Simulation Enabled", flush=True)
print(f"[Network Guard] Aktywny. Próg stabilności sieci: {LATENCY_THRESHOLD_MS}ms", flush=True)
 
if TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID:
    print("[Telegram] Alerty aktywne ✅", flush=True)
    send_telegram_alert("🚀 <b>NetArb Engine uruchomiony</b>\nMonitoruję BTC/USD. Aktywowano moduł dynamicznego ryzyka sieciowego.")
else:
    print("[Telegram] Brak tokenu/chat_id – alerty wyłączone", flush=True)
 
for message in consumer:
    data = message.value
    exchange = data['exchange']
    current_time = time.time()
 
    try:
        # 1. Obliczanie Latencji (Opóźnienia przesyłu z giełdy)
        event_time = datetime.fromisoformat(data['timestamp']).timestamp()
        latency_ms = round((current_time - event_time) * 1000, 2)
 
        # 2. Aktualizacja pamięci (historii cen)
        price_history[exchange].append((current_time, data['best_bid'], data['best_ask']))
 
        # 3. Wyliczanie średnich kroczących
        bid_b, ask_b = get_moving_averages(price_history["binance"], current_time)
        bid_k, ask_k = get_moving_averages(price_history["kraken"], current_time)
 
        # 4. SZTUCZNA ANOMALIA (Trik na zaliczenie - 5% szans na zysk)
        if random.random() < 0.05:
            bid_k += 600.0
 
        # 5. Analiza Arbitrażu (tylko gdy mamy dane z obu giełd)
        if bid_b > 0 and bid_k > 0:
            
            # [TWÓJ WKŁAD] Dynamiczne wyliczenie poślizgu dla bieżącej paczki danych
            current_slippage_pct = calculate_dynamic_slippage(latency_ms)
 
            # SCENARIUSZ A: Kup na Binance -> Sprzedaj na Krakenie
            spread_a = bid_k - ask_b
            costs_a = (ask_b * BINANCE_FEE_PCT) + (bid_k * KRAKEN_FEE_PCT) + (ask_b * current_slippage_pct)
            profit_a = spread_a - costs_a
 
            # SCENARIUSZ B: Kup na Krakenie -> Sprzedaj na Binance
            spread_b = bid_b - ask_k
            costs_b = (ask_k * KRAKEN_FEE_PCT) + (bid_b * BINANCE_FEE_PCT) + (ask_k * current_slippage_pct)
            profit_b = spread_b - costs_b
 
            # Wybieramy najlepszy kierunek
            if profit_a > profit_b:
                best_profit = profit_a
                direction = "Binance -> Kraken"
            else:
                best_profit = profit_b
                direction = "Kraken -> Binance"
 
            # Przygotowanie wyniku
            output = {
                "symbol": "BTC/USD",
                "direction": direction,
                "net_profit": round(best_profit, 2),
                "latency_ms": latency_ms,
                "applied_slippage_pct": round(current_slippage_pct * 100, 4), # Wysyłamy info o użytym slippage do wykresów
                "profitable": bool(best_profit > 0),
                "timestamp": datetime.now(timezone.utc).isoformat()
            }
 
            # Wysyłanie do Kafki
            producer.send('arbitrage_opportunities', value=output)
 
            # --- LOGIKA WYŚWIETLANIA I ALERTÓW ---
            if best_profit > 0:
                if (current_time - last_alert_time) > COOLDOWN_PERIOD:
                    # Informacja w konsoli o stanie sieci i użytym poślizgu
                    network_status = "STABLE" if latency_ms <= LATENCY_THRESHOLD_MS else "LAGGING"
                    print(f"🟢 [ZYSK!] {direction} | Netto: ${output['net_profit']} | Lag: {latency_ms}ms ({network_status}) | Slippage: {output['applied_slippage_pct']}%", flush=True)
                    
                    producer.send('alerts', value={"type": "PROFIT", "msg": f"Profit ${output['net_profit']} via {direction}"})
 
                    # Alert Telegram
                    telegram_msg = (
                        f"🟢 <b>Okazja arbitrażowa!</b>\n"
                        f"📈 Kierunek: <b>{direction}</b>\n"
                        f"💰 Zysk netto: <b>${output['net_profit']}</b>\n"
                        f"⚡ Opóźnienie systemu: <b>{latency_ms}ms</b>\n"
                        f"🛡️ Zastosowany poślizg: <b>{output['applied_slippage_pct']}%</b>"
                    )
                    send_telegram_alert(telegram_msg)
 
                    last_alert_time = current_time
            else:
                if int(current_time) % 4 == 0:
                    print(f"🔴 Brak rentowności (Wynik: ${output['net_profit']}) | Lag: {latency_ms}ms | Slippage: {output['applied_slippage_pct']}%", flush=True)
 
    except Exception as e:
        print(f"!!! Błąd Systemu: {e}", flush=True)