import streamlit as st
import pandas as pd
import json
import os
import time
from kafka import KafkaConsumer

# Konfiguracja strony
st.set_page_config(page_title="Crypto Arbitrage", layout="wide")
st.title("📊 Dashboard przedstawiający giełdy kryptowalut RTA")

KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:29092')

# Inicjalizacja historii danych i liczników w pamięci sesji
if 'data' not in st.session_state:
    st.session_state.data = []
if 'saved_money' not in st.session_state:
    st.session_state.saved_money = 0.0

@st.cache_resource
def create_consumer():
    return KafkaConsumer(
        'arbitrage_opportunities',
        bootstrap_servers=[KAFKA_BROKER],
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        auto_offset_reset='latest'
    )

consumer = create_consumer()

# BEZPIECZNE POBIERANIE DANYCH (nie blokuje Streamlita)
messages = consumer.poll(timeout_ms=1000)
for topic_partition, partition_messages in messages.items():
    for message in partition_messages:
        payload = message.value
        st.session_state.data.append(payload)
        
        # [TWÓJ WKŁAD] Precyzyjny licznik kosztów opóźnień sieciowych (Network Latency Loss):
        current_slip = payload.get('applied_slippage_pct', 0.05)
        is_profitable = payload.get('profitable', False)
        net_profit = payload.get('net_profit', 0.0)
        
        # KROK 1: Analizujemy sytuację tylko, gdy wystąpił lag (poślizg został podbity powyżej 0.05%)
        if current_slip > 0.05:
            # KROK 2: Wyliczamy, o ile dokładnie wzrosły koszty z tytułu samego laga sieciowego.
            # Wyznaczamy różnicę poślizgu w formie ułamka (np. 0.15% - 0.05% = 0.10% -> 0.001)
            slip_diff_pct = (current_slip - 0.05) / 100
            
            # Jako bazę obliczeniową ceny BTC przyjmujemy bezpieczny standard rynkowy (około $65,000)
            approx_btc_price = 65000.0
            pure_network_loss = approx_btc_price * slip_diff_pct
            
            # KROK 3: Sprawdzamy czy transakcja jest ostatecznie stratna, 
            # ale bez Twojej nałożonej kary za lag byłaby na plusie (net_profit + pure_network_loss > 0)
            if not is_profitable and (net_profit + pure_network_loss) > 0:
                # Dodajemy do licznika tylko tę kwotę, którą trader straciłby bezpośrednio przez lag sieci
                st.session_state.saved_money += pure_network_loss

# Skracanie historii do 100 ostatnich elementów
if len(st.session_state.data) > 100:
    st.session_state.data = st.session_state.data[-100:]

# Rysowanie interfejsu
if st.session_state.data:
    df = pd.DataFrame(st.session_state.data)
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    latest = df.iloc[-1]
    
    # [TWÓJ WKŁAD] Kontrolka Health-Check Opóźnień sieciowych
    latency = latest['latency_ms']
    if latency <= 100.0:
        health_status = "🟢 Sieć stabilna (High-Frequency Ready)"
    elif 100.0 < latency <= 250.0:
        health_status = "🟡 Lekkie opóźnienie (Zwiększony poślizg bezpieczeństwa)"
    else:
        health_status = "🔴 Krytyczne opóźnienie (Wysokie ryzyko transakcyjne!)"
        
    # Wyświetlenie statusu sieci na samej górze sekcji danych
    st.info(f"**Status Infrastruktury:** {health_status}")
    
    # Cztery główne kafelki
    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Ostatni zysk (netto)", f"${latest['net_profit']}", "Zysk" if latest['profitable'] else "Strata")
    col2.metric("Najlepszy kierunek", latest['direction'])
    col3.metric("Opóźnienie (lag)", f"{latency} ms")
    
    current_slip = latest.get('applied_slippage_pct', 0.05)
    col4.metric("Dynamiczny Poślizg", f"{current_slip}%", "Zwiększony" if current_slip > 0.05 else "Stabilny")
    
    # [TWÓJ WKŁAD] Wyświetlenie urealnionego licznika opartego wyłącznie na stratach z lagów w żółtej ramce ostrzegawczej
    st.warning(
        f"🛡️ **Dynamiczny Filtr Ryzyka Sieciowego:** Ze względu na opóźnienia sieciowe i ryzyko niekorzystnej zmiany ceny, "
f"algorytm wstrzymał realizację zleceń. Uchroniło to Twój kapitał przed stratą rzędu: **${st.session_state.saved_money:.2f}**."
    )
    
    st.subheader("Historia zysków netto")
    st.line_chart(df.set_index('timestamp')['net_profit'])
    
    st.subheader("Ostatnie wyliczenia")
    
    # Formatowanie nazw kolumn w tabeli na widoku użytkownika
    display_df = df.tail(10).copy()
    if 'applied_slippage_pct' in display_df.columns:
        display_df = display_df.rename(columns={'applied_slippage_pct': 'Użyty poślizg (%)'})
    display_df = display_df.rename(columns={
        'direction': 'Kierunek',
        'net_profit': 'Zysk netto ($)',
        'latency_ms': 'Opóźnienie (ms)',
        'profitable': 'Rentowny'
    })
    st.dataframe(display_df, use_container_width=True)
else:
    st.info("Oczekiwanie na dane z Kafki... (Upewnij się, że producenci i agregator działają i zbierają ceny z obu giełd)")

# Odświeżenie aplikacji co 2 sekundy
time.sleep(2)
st.rerun()