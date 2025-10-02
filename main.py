import requests
import pandas as pd
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import os
import time
import telebot
from threading import Thread

# ============ CONFIGURATION ============
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")  # Get token from environment variable
MIN_CHANGE = 0.5  # Minimum 0.5%
MAX_CHANGE = 1.0  # Maximum 1.0%
MAX_WORKERS = 50
SCAN_INTERVAL = 300  # Scan every 5 minutes (300 seconds)

# File paths
PAIRS_FILE = 'binance_usdt_pairs.json'
TOKENS_FILE = 'binance_usdt_tokens_data.json'
CHAT_IDS_FILE = 'telegram_chat_ids.json'
LAST_ALERTS_FILE = 'last_alerts.json'

# Initialize bot
bot = telebot.TeleBot(BOT_TOKEN)

# ============ CHAT ID MANAGEMENT ============
def load_chat_ids():
    """Load subscribed chat IDs"""
    if os.path.exists(CHAT_IDS_FILE):
        try:
            with open(CHAT_IDS_FILE, 'r') as f:
                data = json.load(f)
                return data.get('chat_ids', [])
        except:
            return []
    return []

def save_chat_ids(chat_ids):
    """Save subscribed chat IDs"""
    data = {
        'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        'total_subscribers': len(chat_ids),
        'chat_ids': chat_ids
    }
    with open(CHAT_IDS_FILE, 'w') as f:
        json.dump(data, f, indent=2)

def add_chat_id(chat_id):
    """Add a chat ID to subscription list"""
    chat_ids = load_chat_ids()
    if chat_id not in chat_ids:
        chat_ids.append(chat_id)
        save_chat_ids(chat_ids)
        return True
    return False

def remove_chat_id(chat_id):
    """Remove a chat ID from subscription list"""
    chat_ids = load_chat_ids()
    if chat_id in chat_ids:
        chat_ids.remove(chat_id)
        save_chat_ids(chat_ids)
        return True
    return False

# ============ LAST ALERTS MANAGEMENT ============
def load_last_alerts():
    """Load last alert tokens to avoid duplicates"""
    if os.path.exists(LAST_ALERTS_FILE):
        try:
            with open(LAST_ALERTS_FILE, 'r') as f:
                data = json.load(f)
                return set(data.get('tokens', []))
        except:
            return set()
    return set()

def save_last_alerts(tokens):
    """Save current alert tokens"""
    data = {
        'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        'tokens': list(tokens)
    }
    with open(LAST_ALERTS_FILE, 'w') as f:
        json.dump(data, f, indent=2)

# ============ PAIRS CACHING ============
def should_refresh_pairs():
    """Check if we need to refresh the pairs list (older than 24 hours)"""
    if not os.path.exists(PAIRS_FILE):
        return True
    
    try:
        with open(PAIRS_FILE, 'r') as f:
            data = json.load(f)
            timestamp_str = data.get('timestamp')
            if not timestamp_str:
                return True
            
            last_fetch = datetime.strptime(timestamp_str, '%Y-%m-%d %H:%M:%S')
            time_diff = datetime.now() - last_fetch
            
            if time_diff > timedelta(hours=24):
                print(f"⏰ Pairs list is {time_diff.total_seconds()/3600:.1f} hours old - refreshing...")
                return True
            else:
                print(f"✅ Using cached pairs list ({time_diff.total_seconds()/3600:.1f} hours old)")
                return False
    except Exception as e:
        print(f"⚠️  Error reading cached pairs: {e}")
        return True

def get_usdt_pairs():
    """Get USDT pairs either from cache or fresh from API"""
    
    if not should_refresh_pairs():
        try:
            with open(PAIRS_FILE, 'r') as f:
                data = json.load(f)
                pairs = data.get('pairs', [])
                if pairs:
                    print(f"📦 Loaded {len(pairs)} pairs from cache")
                    return pairs
        except Exception as e:
            print(f"⚠️  Failed to load cache: {e}")
    
    print(f"🔍 Fetching fresh USDT-paired tokens from Binance API...")
    exchange_info_url = "https://api.binance.com/api/v3/exchangeInfo"
    
    try:
        response = requests.get(exchange_info_url, timeout=10)
        response.raise_for_status()
        exchange_data = response.json()
        
        # Get only symbol names
        usdt_pairs = [
            s['symbol'] for s in exchange_data['symbols']
            if s['status'] == 'TRADING' and s['symbol'].endswith('USDT')
        ]
        
        print(f"📊 Found {len(usdt_pairs)} USDT-paired tokens")
        
        # Save only symbol names to JSON
        pairs_data = {
            'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'total_usdt_pairs': len(usdt_pairs),
            'pairs': usdt_pairs
        }
        with open(PAIRS_FILE, 'w') as f:
            json.dump(pairs_data, f, indent=2)
        print(f"💾 Pairs list cached (valid for 24 hours)")
        
        return usdt_pairs
        
    except requests.exceptions.RequestException as e:
        print(f"❌ Error fetching pairs from API: {e}")
        return None

# ============ TOKEN DATA FETCHING ============
def fetch_token_data(symbol):
    """Fetch 5m kline data for a single symbol"""
    klines_url = "https://api.binance.com/api/v3/klines"
    
    try:
        params = {
            'symbol': symbol,
            'interval': '5m',
            'limit': 2
        }
        
        response = requests.get(klines_url, params=params, timeout=5)
        
        if response.status_code == 200:
            klines = response.json()
            
            if len(klines) >= 2:
                price_5m_ago = float(klines[0][4])
                current_price = float(klines[1][4])
                
                if price_5m_ago > 0:
                    price_change_pct = ((current_price - price_5m_ago) / price_5m_ago) * 100
                    
                    volume = float(klines[1][5])
                    quote_volume = float(klines[1][7])
                    high = float(klines[1][2])
                    low = float(klines[1][3])
                    open_price = float(klines[1][1])
                    trades = int(klines[1][8])
                    
                    base_token = symbol[:-4]
                    
                    return {
                        'Token': base_token,
                        'Pair': symbol,
                        'Current_Price': current_price,
                        'Price_5m_Ago': price_5m_ago,
                        'Change_5m_%': round(price_change_pct, 3),
                        'Price_Change': round(current_price - price_5m_ago, 8),
                        'Open_5m': open_price,
                        'High_5m': high,
                        'Low_5m': low,
                        'Volume_5m': volume,
                        'Quote_Volume_5m': quote_volume,
                        'Trades_5m': trades
                    }
    except Exception:
        pass
    
    return None

def scan_tokens():
    """Scan all tokens and return DataFrame"""
    try:
        usdt_pairs = get_usdt_pairs()
        
        if not usdt_pairs:
            print("❌ Failed to get USDT pairs")
            return None
        
        print(f"⚡ Scanning {len(usdt_pairs)} tokens...")
        start_time = datetime.now()
        
        all_tokens = []
        completed = 0
        total = len(usdt_pairs)
        
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            future_to_symbol = {executor.submit(fetch_token_data, symbol): symbol for symbol in usdt_pairs}
            
            for future in as_completed(future_to_symbol):
                completed += 1
                result = future.result()
                
                if result:
                    result['In_Range'] = MIN_CHANGE <= result['Change_5m_%'] <= MAX_CHANGE
                    all_tokens.append(result)
                
                if completed % 50 == 0 or completed == total:
                    print(f"   Progress: {completed}/{total} ({(completed/total*100):.0f}%)", end='\r')
        
        elapsed = (datetime.now() - start_time).total_seconds()
        print(f"\n✅ Scan completed in {elapsed:.1f} seconds!")
        print(f"📊 Successfully fetched data for {len(all_tokens)}/{total} tokens")
        
        if all_tokens:
            df = pd.DataFrame(all_tokens)
            df = df.sort_values('Change_5m_%', ascending=False)
            df = df.reset_index(drop=True)
            
            # Count tokens in range
            tokens_in_range = len(df[df['In_Range'] == True])
            
            # Save ALL token data to JSON file
            tokens_data = {
                'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                'interval': '5m',
                'total_tokens': len(df),
                'tokens_in_range': tokens_in_range,
                'fetch_time_seconds': round(elapsed, 2),
                'tokens': df.to_dict('records')
            }
            with open(TOKENS_FILE, 'w') as f:
                json.dump(tokens_data, f, indent=2)
            print(f"💾 Saved ALL {len(df)} tokens to {TOKENS_FILE} ({tokens_in_range} in range)")
            
            return df
        else:
            print(f"⚠️  Warning: No token data was fetched successfully!")
            tokens_data = {
                'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                'interval': '5m',
                'total_tokens': 0,
                'tokens_in_range': 0,
                'fetch_time_seconds': round(elapsed, 2),
                'tokens': []
            }
            with open(TOKENS_FILE, 'w') as f:
                json.dump(tokens_data, f, indent=2)
            return pd.DataFrame()
    
    except Exception as e:
        print(f"❌ Unexpected error: {e}")
        return None

# ============ ALERT SYSTEM ============
def send_alerts(df):
    """Send alerts for tokens in range, avoiding duplicates"""
    if df is None or df.empty:
        return
    
    # Filter tokens in range
    in_range_df = df[df['In_Range'] == True].copy()
    
    if in_range_df.empty:
        print("📊 No tokens in range this scan")
        return
    
    # Get current tokens in range
    current_tokens = set(in_range_df['Pair'].tolist())
    
    # Load last alerts
    last_alerts = load_last_alerts()
    
    # Find new tokens (not in last alerts)
    new_tokens = current_tokens - last_alerts
    
    if not new_tokens:
        print(f"📊 {len(current_tokens)} tokens in range, but all were already alerted")
        save_last_alerts(current_tokens)
        return
    
    print(f"🚨 Found {len(new_tokens)} NEW tokens to alert!")
    
    # Get chat IDs
    chat_ids = load_chat_ids()
    
    if not chat_ids:
        print("⚠️  No subscribers yet. Use /add to subscribe")
        save_last_alerts(current_tokens)
        return
    
    # Prepare alerts for new tokens only
    for _, row in in_range_df.iterrows():
        if row['Pair'] not in new_tokens:
            continue
        
        # Format detailed message
        message = f"🚨 *ALERT: {row['Token']}*\n\n"
        message += f"📊 *Pair:* `{row['Pair']}`\n"
        message += f"💰 *Current Price:* `${row['Current_Price']:.8f}`\n"
        message += f"📈 *Change (5m):* `{row['Change_5m_%']:+.3f}%`\n"
        message += f"💵 *Price Change:* `${row['Price_Change']:.8f}`\n\n"
        
        message += f"📊 *5m Candle Data:*\n"
        message += f"   • Open: `${row['Open_5m']:.8f}`\n"
        message += f"   • High: `${row['High_5m']:.8f}`\n"
        message += f"   • Low: `${row['Low_5m']:.8f}`\n"
        message += f"   • Close: `${row['Current_Price']:.8f}`\n\n"
        
        message += f"📊 *Volume:*\n"
        message += f"   • Volume: `{row['Volume_5m']:,.2f} {row['Token']}`\n"
        message += f"   • Quote Volume: `${row['Quote_Volume_5m']:,.0f}`\n"
        message += f"   • Trades: `{row['Trades_5m']:,}`\n\n"
        
        message += f"⏰ *Time:* `{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}`"
        
        # Send to all subscribers
        for chat_id in chat_ids:
            try:
                bot.send_message(chat_id, message, parse_mode='Markdown')
                time.sleep(0.05)  # Avoid rate limiting
            except Exception as e:
                print(f"⚠️  Failed to send to {chat_id}: {e}")
    
    # Save current alerts
    save_last_alerts(current_tokens)
    print(f"✅ Alerts sent to {len(chat_ids)} subscribers")

# ============ BOT COMMANDS ============
@bot.message_handler(commands=['start'])
def start_command(message):
    """Welcome message"""
    welcome_text = (
        "🤖 *Welcome to Binance Token Scanner Bot!*\n\n"
        "I monitor Binance USDT pairs and alert you when tokens move 0.5-1% in 5 minutes.\n\n"
        "*Commands:*\n"
        "/add - Subscribe to alerts\n"
        "/remove - Unsubscribe from alerts\n"
        "/status - Check your subscription status\n"
        "/stats - View current market stats\n"
        "/help - Show this message\n\n"
        "💡 I scan every 5 minutes and only send NEW alerts!"
    )
    bot.reply_to(message, welcome_text, parse_mode='Markdown')

@bot.message_handler(commands=['help'])
def help_command(message):
    """Help message"""
    start_command(message)

@bot.message_handler(commands=['add'])
def add_command(message):
    """Subscribe to alerts"""
    chat_id = message.chat.id
    if add_chat_id(chat_id):
        bot.reply_to(message, "✅ You've been subscribed! You'll receive alerts for tokens moving 0.5-1% per 5 minutes.")
    else:
        bot.reply_to(message, "ℹ️ You're already subscribed!")

@bot.message_handler(commands=['remove'])
def remove_command(message):
    """Unsubscribe from alerts"""
    chat_id = message.chat.id
    if remove_chat_id(chat_id):
        bot.reply_to(message, "✅ You've been unsubscribed from alerts.")
    else:
        bot.reply_to(message, "ℹ️ You weren't subscribed.")

@bot.message_handler(commands=['status'])
def status_command(message):
    """Check subscription status"""
    chat_id = message.chat.id
    chat_ids = load_chat_ids()
    
    if chat_id in chat_ids:
        status_text = (
            "✅ *Subscription Status: ACTIVE*\n\n"
            f"📊 Target Range: {MIN_CHANGE}% to {MAX_CHANGE}%\n"
            f"⏱️ Interval: 5 minutes\n"
            f"🔄 Scan Interval: {SCAN_INTERVAL} seconds\n"
            f"👥 Total Subscribers: {len(chat_ids)}"
        )
    else:
        status_text = (
            "❌ *Subscription Status: INACTIVE*\n\n"
            "Use /add to subscribe to alerts"
        )
    
    bot.reply_to(message, status_text, parse_mode='Markdown')

@bot.message_handler(commands=['stats'])
def stats_command(message):
    """Show market statistics"""
    if os.path.exists(TOKENS_FILE):
        try:
            with open(TOKENS_FILE, 'r') as f:
                data = json.load(f)
                
            stats_text = (
                f"📊 *Market Statistics*\n\n"
                f"⏰ Last Scan: `{data.get('timestamp', 'N/A')}`\n"
                f"🔍 Tokens Scanned: `{data.get('total_tokens', 0)}`\n"
                f"🎯 Tokens in Range: `{data.get('tokens_in_range', 0)}`\n"
                f"⚡ Scan Time: `{data.get('fetch_time_seconds', 0):.1f}s`\n"
                f"📈 Interval: `{data.get('interval', '5m')}`\n\n"
                f"Use /add to subscribe to alerts!"
            )
            bot.reply_to(message, stats_text, parse_mode='Markdown')
        except:
            bot.reply_to(message, "❌ No scan data available yet")
    else:
        bot.reply_to(message, "❌ No scan data available yet")

# ============ SCANNER LOOP ============
def scanner_loop():
    """Continuous scanner loop"""
    print("🚀 Scanner loop started!")
    while True:
        try:
            print(f"\n{'='*60}")
            print(f"🔍 Starting scan at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print(f"{'='*60}")
            
            df = scan_tokens()
            send_alerts(df)
            
            print(f"\n⏳ Waiting {SCAN_INTERVAL} seconds until next scan...")
            time.sleep(SCAN_INTERVAL)
            
        except Exception as e:
            print(f"❌ Error in scanner loop: {e}")
            time.sleep(60)

# ============ MAIN ============
if __name__ == "__main__":
    print("🚀 Starting Binance Token Scanner Telegram Bot...")
    print(f"🎯 Target Range: {MIN_CHANGE}% to {MAX_CHANGE}%")
    print(f"⏱️  Interval: 5 minutes")
    print(f"🔄 Scan Interval: {SCAN_INTERVAL} seconds")
    print(f"💾 Using 24-hour pair caching")
    print(f"🤖 Bot Token: {BOT_TOKEN[:10]}...\n")
    
    # Start scanner in separate thread
    scanner_thread = Thread(target=scanner_loop, daemon=True)
    scanner_thread.start()
    
    # Start bot polling
    print("🤖 Bot is now running! Press Ctrl+C to stop.\n")
    bot.infinity_polling()