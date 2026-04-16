import asyncio
import json
import time
import websockets
import os
import sys
import csv
import logging
import httpx
import ccxt.async_support as ccxt
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

# ======================================================
# 📱 TELEGRAM NOTIFICATION SYSTEM
# ======================================================
async def send_telegram_msg(message):
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    
    # ถ้าลืมใส่ Key ใน .env ให้ข้ามไปเลย บอทจะได้ไม่พัง
    if not token or not chat_id: 
        return 
        
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {"chat_id": chat_id, "text": message, "parse_mode": "HTML"}
    try:
        # ใช้ timeout สั้นๆ (5 วิ) เพื่อไม่ให้ task ค้างในหน่วยความจำนานเกินไป
        async with httpx.AsyncClient(timeout=5.0) as client:
            await client.post(url, json=payload)
    except Exception as e:
        logging.error(f"Telegram Network Error: {e}")

# ======================================================
# 🛡️ HARVEST v14.23.2.8 - ENTERPRISE CONFIGURATION
# ======================================================
VERSION = "v14.23.2.8-Showcase"
# บังคับให้เป็น True เสมอหากไม่มีไฟล์ .env เพื่อป้องกันคนเอาไปรันมั่วๆ
DRY_RUN = os.getenv("DRY_RUN", "True") == "True"               
MAX_CONCURRENT_POSITIONS = int(os.getenv("MAX_CONCURRENT_POSITIONS", 2))

# 💰 Trade Sizing (Injected via Environment to protect proprietary logic)
MAJOR_TRADE_SIZE = float(os.getenv("MAJOR_TRADE_SIZE", 0.0))       
MEME_TRADE_SIZE = float(os.getenv("MEME_TRADE_SIZE", 0.0))        
MAX_SAFETY_USDT = float(os.getenv("MAX_SAFETY_USDT", 0.0))       

# 🛡️ Risk Settings (Dynamic Slippage & Buffer)
MAX_DRAWDOWN_PCT = float(os.getenv("MAX_DRAWDOWN_PCT", 0.01))      
# ตั้งค่า Default หลอกๆ ให้สูงเข้าไว้ ถ้ารันโดยไม่แก้ Config จะไม่มีทางได้ออเดอร์
BN_SLIPPAGE = float(os.getenv("BN_SLIPPAGE", 0.0100))          
HL_SLIPPAGE = float(os.getenv("HL_SLIPPAGE", 0.0150))

# 🛡️ Proprietary Alpha Thresholds
TOTAL_FEE = 0.21             
LOG_THRESHOLD = float(os.getenv("LOG_THRESHOLD", 1.50))        
STD_THRESHOLD = float(os.getenv("STD_THRESHOLD", 2.00))        
DUST_THRESHOLD = float(os.getenv("DUST_THRESHOLD", 15.0))

# 📂 LOGGING FOLDER SYSTEM
LOG_DIR = "logs"
os.makedirs(LOG_DIR, exist_ok=True)  
LOG_FILENAME = os.path.join(LOG_DIR, f"audit_{VERSION}.csv")
ERROR_LOG_FILE = os.path.join(LOG_DIR, f"errors_{VERSION}.log")

# ======================================================
# 🛡️ UNIVERSE SELECTION (Partial List for Demonstration)
# ======================================================
# [REDACTED] The full 40-asset universe and correlation matrix are hidden.
COIN_LIST = [
    "BTC", "ETH", "SOL", "BNB" # ... [REDACTED: Remaining 34 altcoins removed to protect edge]
]

BN_MILLE_COINS = ["PEPE", "SHIB"] # ... [REDACTED]

HL_MAPPING = {
    "PEPE": "kPEPE", "SHIB": "kSHIB" # ... [REDACTED]
}

MEME_COINS_SET = {
    "PEPE", "SHIB", "DOGE" # ... [REDACTED]
}

logging.basicConfig(level=logging.ERROR, format='%(asctime)s - %(levelname)s - %(message)s', handlers=[logging.FileHandler(ERROR_LOG_FILE), logging.StreamHandler(sys.stdout)])

# Shared State
system_running = True
initial_total_equity = 0.0
market_data = {c: {'bn': {'bid': 0, 'bid_qty': 0, 'ask': 0, 'ask_qty': 0, 'upd': 0}, 'hl': {'bids': [], 'asks': [], 'upd': 0}} for c in COIN_LIST}
active_trades = set()
cooldown_dict = {} 
position_entry_times = {}  
portfolio_state = {'bn_balance': 0.0, 'hl_balance': 0.0, 'total_equity': 0.0, 'positions': {}, 'drawdown': 0.0, 'last_update': 0}
ACTIVE_COINS = set(COIN_LIST) 

# 🛡️ [NEW] ตัวแปรสำหรับ Debouncer เก็บเวลาตรวจสอบโอกาสล่าสุด
last_opportunity_check = {c: 0 for c in COIN_LIST}

# ======================================================
# 📝 AUDIT LOGGER
# ======================================================
def log_audit(coin, path, side, expected_px, actual_px, size_usdt, qty, filled_qty, order_id="", note=""):
    try:
        slip_pct = 0.0
        if expected_px > 0 and actual_px > 0:
            slip_pct = (actual_px - expected_px) / expected_px * 100 if 'buy' in side.lower() else (expected_px - actual_px) / expected_px * 100
        is_new = not os.path.isfile(LOG_FILENAME)
        with open(LOG_FILENAME, 'a', newline='') as f:
            writer = csv.writer(f)
            if is_new: writer.writerow(["Timestamp", "Coin", "Path", "Side", "Size($)", "Qty_Order", "Qty_Fill", "Px_Exp", "Px_Act", "Slip%", "ID", "Note"])
            writer.writerow([datetime.now().strftime("%Y-%m-%d %H:%M:%S"), coin, path, side, size_usdt, f"{qty:.4f}", f"{filled_qty:.4f}", f"{expected_px:.6f}", f"{actual_px:.6f}", f"{slip_pct:+.4f}", order_id, note])
    except: pass

# ======================================================
# 🖐️ EXECUTION ENGINE
# ======================================================
class ExecutionEngine:
    def __init__(self):
        self.bn, self.hl = None, None

    async def initialize(self):
        global initial_total_equity
        print(f"🔧 Initializing Engine {VERSION} (Atomic Fail-Safe)...")
        try:
            self.bn = ccxt.binance({
                'apiKey': os.getenv("BINANCE_API_KEY"), 
                'secret': os.getenv("BINANCE_SECRET"), 
                'options': {'defaultType': 'future', 'adjustForTimeDifference': True, 'recvWindow': 15000}
            })
            self.hl = ccxt.hyperliquid({'walletAddress': os.getenv("HL_WALLET_ADDRESS"), 'privateKey': os.getenv("HL_WALLET_PRIVATE_KEY"), 'options': {'defaultType': 'future'}})
            
            await self.bn.load_time_difference()
            await asyncio.gather(self.bn.load_markets(), self.hl.load_markets())
            
            main_addr = os.getenv("HL_MAIN_ADDRESS")
            if not main_addr: sys.exit("❌ MISSING HL_MAIN_ADDRESS")
            
            bal_bn = await self.bn.fetch_balance({'type': 'papi'})
            req_hl = {"type": "clearinghouseState", "user": main_addr}
            res_hl = await self.hl.publicPostInfo(req_hl)
            initial_total_equity = float(bal_bn['total'].get('USDT', 0.0)) + float(res_hl.get('marginSummary', {}).get('accountValue', 0.0))
            print(f"✅ Engine Ready. Base Equity: ${initial_total_equity:.2f}")
        except Exception as e: logging.error(f"Init Failed: {e}"); sys.exit(1)

    async def close(self):
        if self.bn: await self.bn.close()
        if self.hl: await self.hl.close()

    def sync_precision(self, coin, target_qty):
        try:
            symbol_bn = f"{coin}/USDT"
            symbol_hl = next((k for k in self.hl.markets if k.startswith(coin)), coin)
            qty_bn = float(self.bn.amount_to_precision(symbol_bn, target_qty))
            qty_hl = float(self.hl.amount_to_precision(symbol_hl, target_qty))
            return min(qty_bn, qty_hl) 
        except:
            return target_qty

    async def smart_close(self, exchange_name, symbol, side, qty, current_px, reason="REBALANCE"):
        try:
            notional = qty * current_px
            if notional < 2.0: return 

            if exchange_name == 'BN':
                clean_qty = self.bn.amount_to_precision(f"{symbol}/USDT", qty) 
                params = {
                    'symbol': f"{symbol}USDT", 
                    'side': side.upper(), 
                    'type': 'MARKET', 
                    'quantity': clean_qty,
                    'newOrderRespType': 'RESULT' 
                }
                res = await self.bn.request('um/order', api='papi', method='POST', params=params)
                filled = float(res.get('executedQty', clean_qty))
                order_id = res.get('orderId', 'N/A')
                log_audit(symbol, "EXIT", f"BN-{side.upper()}", current_px, current_px, notional, qty, filled, order_id, reason)
            else:
                symbol_hl = next((k for k in self.hl.markets if k.startswith(symbol)), symbol)
                price_cap = self.hl.price_to_precision(symbol_hl, current_px * (1.01 if side.lower() == 'buy' else 0.99))
                res = await self.hl.create_order(symbol_hl, 'limit', side, qty, price_cap, {'timeInForce': 'Ioc'})
                
                filled = float(res.get('filled', 0.0))
                actual_px = float(res.get('average', current_px))
                order_id = res.get('id', 'N/A')
                log_audit(symbol, "EXIT", f"HL-{side.lower()}", current_px, actual_px, notional, qty, filled, order_id, reason)
            
            logging.warning(f"🛡️ {reason} Complete: {exchange_name} {symbol} {side} {qty}")
        except Exception as e: 
            logging.error(f"❌ {reason} Failed: {e}")

    async def flush_stale_positions(self):
        global position_entry_times
        while system_running:
            try:
                now = time.time()
                for coin, pos_data in portfolio_state['positions'].items():
                    bn_size = pos_data['bn']
                    hl_size = pos_data['hl']
                    
                    if abs(bn_size) > 0 or abs(hl_size) > 0:
                        if coin not in position_entry_times:
                            position_entry_times[coin] = now
                            
                        held_time = now - position_entry_times[coin]
                        
                        if held_time > 14400: # 4 Hours
                            logging.warning(f"⏳ TIME-EXIT TRIGGERED: {coin} held for {held_time/3600:.2f} hrs.")
                            d = market_data.get(coin, {})
                            bn_px = d.get('bn', {}).get('bid', 0)
                            hl_px = d.get('hl', {}).get('bid', 0)
                            
                            # 🛡️ [NEW] Robust Price Fetching: ดึงราคาผ่าน REST API หาก WS บอด
                            if bn_px == 0 or hl_px == 0:
                                logging.warning(f"⚠️ WS Price blind for {coin}. Fetching via REST API for Force Close...")
                                try:
                                    if bn_px == 0:
                                        ticker_bn = await self.bn.fetch_ticker(f"{coin}/USDT")
                                        bn_px = float(ticker_bn['last'])
                                    if hl_px == 0:
                                        symbol_hl = next((k for k in self.hl.markets if k.startswith(coin)), coin)
                                        ticker_hl = await self.hl.fetch_ticker(symbol_hl)
                                        hl_px = float(ticker_hl['last'])
                                except Exception as e:
                                    logging.error(f"❌ REST API Fetch Failed for {coin}: {e}")
                                    continue # ข้ามถ้าดึงราคาไม่ได้จริงๆ
                            
                            if bn_px > 0 and hl_px > 0:
                                if abs(bn_size) > 0:
                                    rev_bn = 'SELL' if bn_size > 0 else 'BUY'
                                    await self.smart_close('BN', coin, rev_bn, abs(bn_size), bn_px, "TIME_EXIT_FLUSH")
                                    
                                if abs(hl_size) > 0:
                                    rev_hl = 'sell' if hl_size > 0 else 'buy'
                                    await self.smart_close('HL', coin, rev_hl, abs(hl_size), hl_px, "TIME_EXIT_FLUSH")
                                
                                del position_entry_times[coin]
                    else:
                        if coin in position_entry_times:
                            del position_entry_times[coin]
                            
            except Exception as e:
                # 🛡️ [NEW] ป้องกัน Task ตาย (Self-Healing)
                logging.error(f"🚨 Flush Task Internal Error: {e}")
                
            await asyncio.sleep(600) 

    async def fire_atomic(self, coin, path, size_usdt, bn_px, hl_px, strategy="STD_ARB"):
        """🛡️ เครื่องยนต์ยิงออเดอร์พร้อมระบบ Double Check วินาทีสุดท้าย (V14.23.2.7.1 - Real PnL Patch)"""
        if not system_running: return False
        
        if DRY_RUN: 
            print(f"🧪 DRY RUN: {coin} Path:{path} BN:{bn_px} HL:{hl_px} Size:${size_usdt} | Strategy:{strategy}")
            return False

        try:
            # 🛡️ [GHOST CHECK] ด่านตรวจราคาวินาทีสุดท้าย
            latest_d = market_data[coin]
            now = time.time()
            
            # 1. เช็คความสดข้อมูล (Data Freshness)
            if (now - latest_d['bn']['upd'] > 2) or (now - latest_d['hl']['upd'] > 2):
                logging.warning(f"⏳ [ABORT] {coin} Stale data detected (BN: {now-latest_d['bn']['upd']:.2f}s, HL: {now-latest_d['hl']['upd']:.2f}s)")
                return False

            # 2. ดึงค่า Dynamic Threshold
            current_threshold = await get_dynamic_threshold(coin)

            # 3. คำนวณ VWAP และเช็คสภาพคล่องหน้างานจริง
            curr_bn_bid = latest_d['bn']['bid']
            curr_bn_ask = latest_d['bn']['ask']
            curr_hl_ask = get_vwap(latest_d['hl']['asks'], size_usdt)
            curr_hl_bid = get_vwap(latest_d['hl']['bids'], size_usdt)

            # 🛑 [LIQUIDITY GUARD] ดักจับ Silent Abort หากสมุดคำสั่งว่างเปล่า
            if path == "F": # Long HL / Short BN
                if curr_hl_ask <= 0:
                    logging.warning(f"🛑 [ABORT] {coin} HL Ask Book EMPTY or Insufficient Depth! (VWAP=0)")
                    return False
                real_spr = ((curr_bn_bid - curr_hl_ask) / curr_hl_ask * 100) - TOTAL_FEE
            else: # Short HL / Long BN
                if curr_hl_bid <= 0:
                    logging.warning(f"🛑 [ABORT] {coin} HL Bid Book EMPTY or Insufficient Depth! (VWAP=0)")
                    return False
                real_spr = ((curr_hl_bid - curr_bn_ask) / curr_bn_ask * 100) - TOTAL_FEE

            # --- 📊 ระบบบันทึกวิเคราะห์ (The Analyzer Diary) ---
            if strategy == "LIQ_SNIPE":
                paper_spr = ((bn_px - hl_px) / hl_px * 100) - TOTAL_FEE if path == "F" else ((hl_px - bn_px) / bn_px * 100) - TOTAL_FEE
                logging.warning(f"📊 [PRE-FIRE] {coin} | Paper: {paper_spr:+.4f}% | Real_VWAP: {real_spr:+.4f}%")
            # -----------------------------------------------------------

            # 🛑 [ENTRY GUARD] ตรวจสอบสเปรดจริงเทียบกับเป้าหมาย (ใช้เกณฑ์ใหม่เต็ม 100%)
            if real_spr < current_threshold: 
                abort_msg = f"🛑 [ABORT] {coin} Spread too low! Real: {real_spr:.4f}% < Target: {current_threshold}%"
                print(f"       ↳ {abort_msg}")
                logging.warning(abort_msg)
                
                # บันทึกลง Analyzer Diary เพื่อการวิเคราะห์ย้อนหลัง
                if strategy == "STD_ARB":
                    best_ask = float(latest_d['hl']['asks'][0]['px']) if isinstance(latest_d['hl']['asks'][0], dict) else float(latest_d['hl']['asks'][0][0])
                    best_bid = float(latest_d['hl']['bids'][0]['px']) if isinstance(latest_d['hl']['bids'][0], dict) else float(latest_d['hl']['bids'][0][0])
                    paper_spr = ((curr_bn_bid - best_ask) / best_ask * 100) - TOTAL_FEE if path == "F" else ((best_bid - curr_bn_ask) / curr_bn_ask * 100) - TOTAL_FEE
                    asyncio.create_task(asyncio.to_thread(log_arb_opportunity, coin, path, paper_spr, real_spr, "ABORT_LOW_SPREAD"))
                return False

            # --- ผ่านด่านตรวจสอบ จึงเริ่มกระบวนการส่งคำสั่งจริง ---
            avg_px = (curr_bn_bid + curr_hl_ask) / 2 if path == "F" else (curr_bn_ask + curr_hl_bid) / 2
            target_qty = size_usdt / avg_px
            if target_qty * avg_px > MAX_SAFETY_USDT: return False

            final_sync_qty = self.sync_precision(coin, target_qty)
            if final_sync_qty * avg_px < 6.0: return False

            # STEP 1: EXECUTE HYPERLIQUID (DEX FIRST)
            symbol_hl = next((k for k in self.hl.markets if k.startswith(coin)), coin)
            side_hl = 'buy' if path == "F" else 'sell'
            qty_hl = self.hl.amount_to_precision(symbol_hl, final_sync_qty)
            
            target_hl_px = curr_hl_ask if path == "F" else curr_hl_bid
            price_cap = self.hl.price_to_precision(symbol_hl, target_hl_px * (1 + HL_SLIPPAGE if side_hl == 'buy' else 1 - HL_SLIPPAGE))
            
            hl_fill = 0.0
            actual_px_hl = target_hl_px
            try:
                res_hl = await self.hl.create_order(symbol_hl, 'limit', side_hl, qty_hl, price_cap, {'timeInForce': 'Ioc'})
                hl_fill = float(res_hl.get('filled', 0.0))
                actual_px_hl = float(res_hl.get('average', target_hl_px)) # 💎 เก็บราคาที่ Fill จริง
                
                log_audit(coin, path, f"HL-{side_hl}", target_hl_px, actual_px_hl, size_usdt, float(qty_hl), hl_fill, res_hl.get('id'), f"{strategy}_IOC")
                
            except Exception as e:
                logging.error(f"❌ HL Exec Error: {e}")

            # 🛑 [FILL CHECK]
            if hl_fill == 0 or actual_px_hl == 0:
                logging.warning(f"🛑 [IOC_0] {coin} No fill on Hyperliquid at Price Cap {price_cap}")
                cooldown_dict[coin] = time.time() + 300  
                return False
                
            filled_usdt = hl_fill * actual_px_hl
            if 0 < filled_usdt < DUST_THRESHOLD:
                logging.warning(f"🧹 DUST FILL: {coin} HL filled only ${filled_usdt:.2f}. Reverting HL...")
                rev_side = 'sell' if path == "F" else 'buy'
                await self.smart_close('HL', coin, rev_side, hl_fill, actual_px_hl, "REVERT_DUST_FILL")
                cooldown_dict[coin] = time.time() + 300
                return False

            # STEP 2: EXECUTE BINANCE (CEX SECOND)
            side_bn = 'SELL' if path == "F" else 'BUY'
            current_bn_px = market_data[coin]['bn']['bid'] if side_bn == 'SELL' else market_data[coin]['bn']['ask']
            
            # 🛑 [PRICE GUARD]
            is_price_bad = False
            if side_bn == 'SELL' and current_bn_px < curr_bn_bid * (1 - BN_SLIPPAGE): is_price_bad = True
            if side_bn == 'BUY' and current_bn_px > curr_bn_ask * (1 + BN_SLIPPAGE): is_price_bad = True
            
            if is_price_bad:
                logging.warning(f"🚨 BN PRICE GUARD: {coin} moved too much. Reverting HL...")
                rev_side = 'sell' if path == "F" else 'buy'
                await self.smart_close('HL', coin, rev_side, hl_fill, actual_px_hl, "REVERT_PRICE_GUARD")
                cooldown_dict[coin] = time.time() + 300
                return False

            qty_bn = self.bn.amount_to_precision(f"{coin}/USDT", hl_fill)
            try:
                params = {'symbol': f"{coin}USDT", 'side': side_bn, 'type': 'MARKET', 'quantity': qty_bn, 'newOrderRespType': 'RESULT'}
                res_bn = await self.bn.request('um/order', api='papi', method='POST', params=params)
                bn_fill = float(res_bn.get('executedQty', 0.0))
                
                # 💎 หาค่าราคาเฉลี่ยที่ได้จริงจาก Binance
                actual_px_bn = current_bn_px
                if 'avgPrice' in res_bn and float(res_bn['avgPrice']) > 0:
                    actual_px_bn = float(res_bn['avgPrice'])
                
                log_audit(coin, path, f"BN-{side_bn}", current_bn_px, actual_px_bn, filled_usdt, float(qty_bn), bn_fill, res_bn.get('id' if 'id' in res_bn else 'orderId'), f"{strategy}_MATCH")
                
                if bn_fill == 0:
                    logging.error(f"☢️ CRITICAL: BN FAILED! HL Filled ${filled_usdt:.2f}. Reverting...")
                    rev_side = 'sell' if path == "F" else 'buy'
                    await self.smart_close('HL', coin, rev_side, hl_fill, actual_px_hl, "REVERT_BN_FAIL")
                    return False
                else:
                    # --- 📊 [REALIZED PNL CALCULATION] คำนวณกำไรจริงจากราคาที่ Fill ---
                    if path == "F": # Buy HL / Sell BN
                        realized_spr = ((actual_px_bn - actual_px_hl) / actual_px_hl * 100) - TOTAL_FEE
                    else: # Buy BN / Sell HL
                        realized_spr = ((actual_px_hl - actual_px_bn) / actual_px_bn * 100) - TOTAL_FEE
                    
                    profit_est = filled_usdt * (realized_spr / 100)
                    
                    # 📱 แจ้งเตือน Telegram ด้วยความจริง
                    status_emoji = "💰" if realized_spr > 0 else "🆘"
                    msg = (
                        f"{status_emoji} <b>SNIPER EXECUTED!</b>\n"
                        f"🪙 <b>Coin:</b> {coin} ({strategy})\n"
                        f"🎯 <b>Exp. Spread:</b> {real_spr:.3f}%\n"
                        f"💎 <b>Realized:</b> {realized_spr:.3f}%\n"
                        f"⚖️ <b>Size:</b> ${filled_usdt:.2f}\n"
                        f"💵 <b>Net Profit:</b> ~${profit_est:.4f}\n"
                        f"⏰ <i>{datetime.now().strftime('%H:%M:%S')}</i>"
                    )
                    asyncio.create_task(send_telegram_msg(msg))
                    return True 
                    
            except Exception as e:
                logging.error(f"❌ BN Exec Error: {e}")
                return False

        except Exception as e: 
            logging.error(f"🔥 ATOMIC FIRE ERROR: {e}")
            return False

engine = ExecutionEngine()

# ======================================================
# 💼 MONITOR PORTFOLIO
# ======================================================
async def monitor_portfolio():
    global system_running
    main_addr = os.getenv("HL_MAIN_ADDRESS")
    while system_running:
        try:
            if not engine.bn or not engine.hl:
                await asyncio.sleep(5); continue

            fetch_success = True
            temp_bn_bal = 0.0
            temp_bn_unrealized = 0.0
            temp_hl_bal = 0.0
            temp_bn_pos = {}
            temp_hl_pos = {}

            try:
                res_bn = await engine.bn.fetch_balance({'type': 'papi'})
                temp_bn_bal = float(res_bn['total'].get('USDT', 0.0))
                pos_res = await engine.bn.request('um/positionRisk', api='papi', method='GET')
                for p in pos_res:
                    amt = float(p.get('positionAmt', 0))
                    if amt != 0:
                        temp_bn_pos[p['symbol'].replace('USDT', '')] = amt
                        temp_bn_unrealized += float(p.get('unRealizedProfit', 0))
            except Exception as e:
                logging.error(f"BN Sync Error: {e}")
                fetch_success = False 

            try:
                req = {"type": "clearinghouseState", "user": main_addr}
                res_hl = await engine.hl.publicPostInfo(req)
                temp_hl_bal = float(res_hl.get('marginSummary', {}).get('accountValue', 0.0))
                for p_data in res_hl.get('assetPositions', []):
                    pos = p_data.get('position', {})
                    size = float(pos.get('szi', 0.0))
                    if size != 0:
                        temp_hl_pos[pos.get('coin')] = size
            except Exception as e:
                logging.error(f"HL Sync Error: {e}")
                fetch_success = False 

            if not fetch_success:
                logging.warning("⚠️ ข้อมูลพอร์ตมาไม่ครบเนื่องจากปัญหา Network... กำลังรอรอบถัดไป")
                await asyncio.sleep(10)
                continue 

            total_eq = temp_bn_bal + temp_bn_unrealized + temp_hl_bal 
            portfolio_state['bn_balance'] = temp_bn_bal + temp_bn_unrealized
            portfolio_state['hl_balance'] = temp_hl_bal
            portfolio_state['total_equity'] = total_eq
            
            if initial_total_equity > 0:
                dd = (initial_total_equity - total_eq) / initial_total_equity
                portfolio_state['drawdown'] = dd
                if dd >= MAX_DRAWDOWN_PCT:
                    system_running = False
                    halt_msg = f"\n🛑 CIRCUIT BREAKER TRIGGERED! DD: {dd*100:.2f}%\n"
                    print(halt_msg)
                    
                    # 📱 แจ้งเตือนเข้ามือถือทันทีเมื่อพอร์ตแตกเกินลิมิต
                    alert_msg = f"🛑 <b>EMERGENCY HALT!</b>\n📉 Drawdown: {dd*100:.2f}%\n💰 Equity Left: ${total_eq:.2f}\nBot stopped automatically."
                    asyncio.create_task(send_telegram_msg(alert_msg))
                    
                    with open(ERROR_LOG_FILE, 'a', encoding='utf-8') as f: f.write(halt_msg)
            
            all_coins = set(temp_bn_pos.keys()) | set(temp_hl_pos.keys())
            portfolio_state['positions'] = {c: {'bn': temp_bn_pos.get(c, 0.0), 'hl': temp_hl_pos.get(c, 0.0)} for c in all_coins}

        except Exception as e:
            logging.error(f"Critical Monitor Failure: {e}")
        await asyncio.sleep(10)

# ======================================================
# 🧠 LOGIC & WORKERS
# ======================================================
def get_vwap(levels, target_usdt):
    spent, vol = 0.0, 0.0
    for item in levels:
        try:
            if isinstance(item, dict): p, sz = float(item['px']), float(item['sz'])
            else: p, sz = float(item[0]), float(item[1])
            val = p * sz
            if spent + val >= target_usdt:
                vol += (target_usdt - spent) / p; spent = target_usdt; break
            spent += val; vol += sz
        except: continue
    return spent / vol if vol > 0 and spent >= target_usdt * 0.99 else 0

async def volume_scanner():
    global ACTIVE_COINS
    while system_running:
        try:
            tickers = await engine.bn.fetch_tickers()
            vol_dict = {}
            for sym, data in tickers.items():
                if sym.endswith(':USDT') and data.get('quoteVolume') is not None:
                    coin_name = sym.split('/')[0]
                    vol_dict[coin_name] = float(data['quoteVolume'])
            
            sorted_coins = sorted(vol_dict.items(), key=lambda x: x[1], reverse=True)
            top_market_coins = {c[0] for c in sorted_coins[:30]}
            new_active = {c for c in COIN_LIST if c in top_market_coins}
            
            if len(new_active) >= 5: ACTIVE_COINS = new_active
            else: ACTIVE_COINS = set(COIN_LIST)
        except Exception as e: logging.error(f"❌ Volume Scanner Error: {e}")
        await asyncio.sleep(300) 

async def get_dynamic_threshold(coin):
    """🛡️ ปรับเกณฑ์สำหรับการสแกนปกติ (STD_ARB) ให้สูงขึ้นเพื่อหนี Slippage"""
    base = STD_THRESHOLD # ใช้ค่า 0.23% เพื่อครอบคลุม Slippage 0.28% ที่เราเคยเจอ
    
    if coin in MEME_COINS_SET:
        return base + 0.02 # สำหรับเหรียญซิ่ง ให้รอสเปรดกว้างถึง 0.40% ค่อยยิง
    return base

async def check_opportunity(coin):
    global last_opportunity_check
    if not system_running: return
    
    # ⏱️ [DEBOUNCER] 100ms Throttling (ประหยัด CPU)
    now_ms = time.time()
    if now_ms - last_opportunity_check.get(coin, 0) < 0.100:
        return
    last_opportunity_check[coin] = now_ms
    
    # --- 🛡️ 1. เช็คสถานะพอร์ตและสิทธิ์การเทรด ---
    held_coins = set()
    for c, s in portfolio_state['positions'].items():
        c_bn_px = market_data.get(c, {}).get('bn', {}).get('bid', 0)
        if c_bn_px == 0: continue
        if abs(s['bn']) * c_bn_px > 1.0 or abs(s['hl']) * c_bn_px > 1.0:
            held_coins.add(c)
            
    if coin not in ACTIVE_COINS and coin not in held_coins: return
    if time.time() < cooldown_dict.get(coin, 0): return
    if len(held_coins.union(active_trades)) >= MAX_CONCURRENT_POSITIONS and coin not in held_coins and coin not in active_trades: return

    # --- 🛡️ 2. เช็คความสดของข้อมูล (Stale Guard แบบผ่อนปรน) ---
    d = market_data[coin]
    now = time.time()
    bn_delay = now - d['bn']['upd']
    hl_delay = now - d['hl']['upd']

    # 🟢 ยอมให้ผ่านไปจดบันทึกได้แม้ดีเลย์ 30 วินาที เพื่อให้ไฟล์ arb_analysis เกิดขึ้นได้
    if bn_delay > 5.0 or hl_delay > 5.0: return 
    
    # --- 🛡️ 3. คำนวณเกณฑ์และราคาเฉลี่ย ---
    current_threshold = await get_dynamic_threshold(coin)
    current_size = MEME_TRADE_SIZE if coin in MEME_COINS_SET else MAJOR_TRADE_SIZE
    
    try:
        # 📊 ดึงราคาหน้าจอ (Best Bid/Ask) - 🛡️ [FIXED] รองรับโครงสร้าง Dict ของ Hyperliquid
        best_hl_ask, best_hl_bid = 0.0, 0.0
        if d['hl']['asks']:
            first_ask = d['hl']['asks'][0]
            best_hl_ask = float(first_ask['px']) if isinstance(first_ask, dict) else float(first_ask[0])
            
        if d['hl']['bids']:
            first_bid = d['hl']['bids'][0]
            best_hl_bid = float(first_bid['px']) if isinstance(first_bid, dict) else float(first_bid[0])
        
        # 📊 คำนวณราคาเฉลี่ยจริงตามขนาดไม้ (VWAP)
        hl_ask_vwap = get_vwap(d['hl']['asks'], current_size)
        hl_bid_vwap = get_vwap(d['hl']['bids'], current_size)
        
        bn_bid, bn_ask = d['bn']['bid'], d['bn']['ask']
        bn_bid_qty, bn_ask_qty = d['bn'].get('bid_qty', 0), d['bn'].get('ask_qty', 0)

        # --- 🚀 4. วิเคราะห์เส้นทาง F (Long HL / Short BN) ---
        if best_hl_ask > 0 and bn_bid > 0:
            paper_f = ((bn_bid - best_hl_ask) / best_hl_ask * 100) - TOTAL_FEE
            vwap_f = ((bn_bid - hl_ask_vwap) / hl_ask_vwap * 100) - TOTAL_FEE if hl_ask_vwap > 0 else -99

            if paper_f >= 0.05:
                note = ""
                if hl_ask_vwap == 0: note = "THIN_LIQUIDITY (VWAP_FAIL)"
                elif (bn_bid_qty * bn_bid) < current_size: note = "BN_DEPTH_INSUFFICIENT"
                elif vwap_f < current_threshold: note = "BELOW_THRESHOLD"
                else: note = "QUALIFIED_FOR_FIRE"
                
                asyncio.create_task(asyncio.to_thread(log_arb_opportunity, coin, "F", paper_f, vwap_f, note))

                # 🔥 [HOT PATH] ด่านการยิงจริง
                if note == "QUALIFIED_FOR_FIRE" and coin not in active_trades:
                    if bn_delay < 1.5 and hl_delay < 1.5:
                        active_trades.add(coin)
                        await engine.fire_atomic(coin, "F", current_size, bn_bid, hl_ask_vwap, strategy="STD_ARB")
                        await asyncio.sleep(10); active_trades.discard(coin)
                    else:
                        logging.warning(f"⏳ [SKIP FIRE] {coin} Path F: Stale data ({bn_delay:.1f}s)")

        # --- 🚀 5. วิเคราะห์เส้นทาง E (Short HL / Long BN) ---
        if best_hl_bid > 0 and bn_ask > 0:
            paper_e = ((best_hl_bid - bn_ask) / bn_ask * 100) - TOTAL_FEE
            vwap_e = ((hl_bid_vwap - bn_ask) / bn_ask * 100) - TOTAL_FEE if hl_bid_vwap > 0 else -99

            if paper_e >= 0.05:
                note = ""
                if hl_bid_vwap == 0: note = "THIN_LIQUIDITY (VWAP_FAIL)"
                elif (bn_ask_qty * bn_ask) < current_size: note = "BN_DEPTH_INSUFFICIENT"
                elif vwap_e < current_threshold: note = "BELOW_THRESHOLD"
                else: note = "QUALIFIED_FOR_FIRE"
                
                asyncio.create_task(asyncio.to_thread(log_arb_opportunity, coin, "E", paper_e, vwap_e, note))

                if note == "QUALIFIED_FOR_FIRE" and coin not in active_trades:
                    if bn_delay < 1.5 and hl_delay < 1.5:
                        active_trades.add(coin)
                        await engine.fire_atomic(coin, "E", current_size, bn_ask, hl_bid_vwap, strategy="STD_ARB")
                        await asyncio.sleep(10); active_trades.discard(coin)
                    else:
                        logging.warning(f"⏳ [SKIP FIRE] {coin} Path E: Stale data ({bn_delay:.1f}s)")

    except Exception as e:
        # 🔥 เปิดปากบอท! ไม่ให้ Error โดนซ่อนอีกต่อไป
        logging.error(f"❌ Logic Error on {coin}: {e}")
        active_trades.discard(coin)

async def binance_worker():
    streams = [f"{('1000' + c.lower() if c in BN_MILLE_COINS else c.lower())}usdt@bookTicker" for c in COIN_LIST]
    map_s = {s.lower(): c for s, c in zip(streams, COIN_LIST)}
    url = "wss://fstream.binance.com/stream?streams=" + "/".join(streams)
    while system_running:
        try:
            async with websockets.connect(url) as ws:
                while system_running:
                    msg = await ws.recv(); data = json.loads(msg)
                    coin = map_s.get(data['stream'].lower()) 
                    if coin:
                        market_data[coin]['bn'] = {
                            'bid': float(data['data']['b']),
                            'bid_qty': float(data['data']['B']), 
                            'ask': float(data['data']['a']),
                            'ask_qty': float(data['data']['A']), 
                            'upd': time.time()
                        }
                        asyncio.create_task(check_opportunity(coin))
        except: await asyncio.sleep(2)

# 📂 ส่วนประกาศตัวแปรไฟล์ (วางไว้ใกล้ๆ กัน)
LIQ_LOG_FILE = os.path.join(LOG_DIR, f"liq_analysis_{VERSION}.csv")
ARB_LOG_FILE = os.path.join(LOG_DIR, f"arb_analysis_{VERSION}.csv")

def log_liquidation_event(coin, side, sz, px_hl, px_bn, spread):
    """📝 บันทึกสถิติเพื่อพิสูจน์โอกาสก่อนยิงจริง (ฝั่ง Liq)"""
    try:
        is_new = not os.path.isfile(LIQ_LOG_FILE)
        with open(LIQ_LOG_FILE, 'a', newline='') as f:
            writer = csv.writer(f)
            if is_new:
                writer.writerow(["Timestamp", "Coin", "Side", "Size_Liq", "Price_HL", "Price_BN", "Spread%"])
            writer.writerow([datetime.now().strftime("%H:%M:%S"), coin, side, sz, px_hl, px_bn, f"{spread:.4f}"])
    except: pass # ป้องกันบอทพังถ้าไฟล์โดนเปิดค้างไว้

def log_arb_opportunity(coin, path, paper_spr, vwap_spr, note=""):
    """📝 บันทึกวิเคราะห์สเปรดละเอียด: เวอร์ชันเจาะหาจุดเสีย (Debug Edition)"""
    try:
        # 🛡️ 1. เช็คและสร้าง Folder อีกครั้งเพื่อความชัวร์ (Defensive Coding)
        if not os.path.exists(LOG_DIR):
            os.makedirs(LOG_DIR, exist_ok=True)

        # 🛡️ 2. ตรวจสอบสถานะไฟล์
        is_new = not os.path.isfile(ARB_LOG_FILE)
        
        # 🛡️ 3. พยายามเขียนไฟล์
        with open(ARB_LOG_FILE, 'a', newline='') as f:
            writer = csv.writer(f)
            if is_new:
                writer.writerow(["Timestamp", "Coin", "Path", "Paper%", "VWAP%", "Note"])
            
            writer.writerow([
                datetime.now().strftime("%H:%M:%S"), 
                coin, 
                path, 
                f"{paper_spr:.4f}", 
                f"{vwap_spr:.4f}", 
                note
            ])
            
    except Exception as e:
        # 🔥 จุดสำคัญที่สุด: บังคับให้บอทตะโกนบอกถ้าเขียนไฟล์ไม่ได้!
        print(f"🚨 [CSV_ERROR] {ARB_LOG_FILE}: {e}")

# ======================================================
# 🔫 มือปืนสไนเปอร์สำหรับ Liquidation โดยเฉพาะ (Background Task)
# ======================================================
async def execute_liq_sniper(coin, path, size, px_bn, px_hl):
    """ฟังก์ชันยิงและปลดล็อคสถานะ เพื่อไม่ให้บล็อก WebSocket"""
    success = False
    try:
        # 📝 สั่งยิงโดยแปะป้ายชื่อ "LIQ_SNIPE" และรับค่าความสำเร็จ (True/False)
        success = await engine.fire_atomic(coin, path, size, px_bn, px_hl, strategy="LIQ_SNIPE")
    except Exception as e:
        logging.error(f"❌ Liq Sniper Error: {e}")
    finally:
        # 🔥 ปลดล็อคไว! ถ้ายิงติดพัก 10 วิ, ถ้ายิงไม่ติด (โดน Abort) พักแค่ 1 วิ แล้วรอยิงนัดต่อไปทันที
        cooldown_time = 10 if success else 1
        await asyncio.sleep(cooldown_time)
        active_trades.discard(coin)

# ======================================================
# 📡 HL WORKER (ARMED MODE)
# ======================================================
async def hl_worker(coin_chunk):
    while system_running:
        try:
            async with websockets.connect("wss://api.hyperliquid.xyz/ws", max_size=None) as ws:
                for coin in coin_chunk:
                    hl_name = HL_MAPPING.get(coin, coin)
                    await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "l2Book", "coin": hl_name}}))
                    await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "trades", "coin": hl_name}}))
                    await asyncio.sleep(0.1) 
                
                while system_running:
                    msg = await ws.recv(); d = json.loads(msg)
                    
                    # 1. จัดการข้อมูล L2Book (ลอจิกเดิม)
                    if d.get('channel') == 'l2Book':
                        hl_name_received = d['data']['coin']
                        coin = next((c for c in coin_chunk if HL_MAPPING.get(c, c).upper() == hl_name_received.upper()), None)
                        if coin:
                            market_data[coin]['hl'] = {'bids': d['data']['levels'][0], 'asks': d['data']['levels'][1], 'upd': time.time()}
                            asyncio.create_task(check_opportunity(coin))

                    # 2. ⚡ [ARMED MODE] ดักจับและยิง Liquidation Events
                    elif d.get('channel') == 'trades':
                        for trade in d.get('data', []):
                            coin_liq = next((c for c in coin_chunk if HL_MAPPING.get(c, c).upper() == trade['coin'].upper()), None)
                            if not coin_liq: continue

                            is_liq = trade.get('liquidation', False) or trade.get('cross', False)
                            sz_liq = float(trade.get('sz', 0))
                            px_hl = float(trade.get('px', 0))
                            notional = sz_liq * px_hl
                            
                            is_major = coin_liq in ["BTC", "ETH", "SOL", "BNB"]
                            min_notional = 30000 if is_major else 5000

                            if is_liq or notional > min_notional: 
                                side = trade.get('side', '')
                                current_size = MEME_TRADE_SIZE if coin_liq in MEME_COINS_SET else MAJOR_TRADE_SIZE
                                
                                if side == 'S': # Long Liquidation -> ราคา HL รูดลง -> ซื้อ HL / ขาย BN (Path F)
                                    px_bn = market_data[coin_liq]['bn']['bid']
                                    if px_bn > 0 and px_hl > 0:
                                        liq_spread = ((px_bn - px_hl) / px_hl * 100) - TOTAL_FEE
                                        if liq_spread > -0.10:
                                            # 📝 [ZERO-LATENCY] สั่งจดบันทึกใน Background จะได้ไม่บล็อกท่อ WebSocket
                                            asyncio.create_task(asyncio.to_thread(log_liquidation_event, coin_liq, "LONG_LIQ(Drop)", sz_liq, px_hl, px_bn, liq_spread))
                                            
                                            # 🔥 [HOT PATH] เช็คเงื่อนไขยิงจริง ลั่นไกทันที!
                                            if liq_spread >= LOG_THRESHOLD and coin_liq not in active_trades:
                                                logging.warning(f"⚡ [SNIPER FIRED] {coin_liq} Path F | Spread: {liq_spread:.2f}%")
                                                active_trades.add(coin_liq)
                                                asyncio.create_task(execute_liq_sniper(coin_liq, "F", current_size, px_bn, px_hl))

                                elif side == 'B': # Short Liquidation -> ราคา HL พุ่งขึ้น -> ขาย HL / ซื้อ BN (Path E)
                                    px_bn = market_data[coin_liq]['bn']['ask']
                                    if px_bn > 0 and px_hl > 0:
                                        liq_spread = ((px_hl - px_bn) / px_bn * 100) - TOTAL_FEE
                                        if liq_spread > -0.10:
                                            # 📝 [ZERO-LATENCY] สั่งจดบันทึกใน Background
                                            asyncio.create_task(asyncio.to_thread(log_liquidation_event, coin_liq, "SHORT_LIQ(Spike)", sz_liq, px_hl, px_bn, liq_spread))
                                            
                                            # 🔥 [HOT PATH] เช็คเงื่อนไขยิงจริง ลั่นไกทันที!
                                            if liq_spread >= LOG_THRESHOLD and coin_liq not in active_trades:
                                                logging.warning(f"⚡ [SNIPER FIRED] {coin_liq} Path E | Spread: {liq_spread:.2f}%")
                                                active_trades.add(coin_liq)
                                                asyncio.create_task(execute_liq_sniper(coin_liq, "E", current_size, px_bn, px_hl))
        except: await asyncio.sleep(3)

async def dashboard():
    await asyncio.sleep(5)
    hb_chars = ["|", "/", "-", "\\"]
    hb_idx = 0
    while True:
        os.system('cls' if os.name == 'nt' else 'clear')
        if not system_running:
            print(f"\n🛑 SYSTEM HALTED DUE TO CIRCUIT BREAKER 🛑"); await asyncio.sleep(5); continue

        hb = hb_chars[hb_idx % 4]; hb_idx += 1
        print(f"--- 🛡️ HARVEST {VERSION} (PRO EDITION) {hb} --- {datetime.now().strftime('%H:%M:%S')}")
        print(f"Status: {'🧪 DRY RUN' if DRY_RUN else '🔥 LIVE'} | BN Slip: {BN_SLIPPAGE*100:.2f}% | HL Slip: {HL_SLIPPAGE*100:.2f}% | Max Pos: {MAX_CONCURRENT_POSITIONS}")
        print(f"Threshold: > {LOG_THRESHOLD}% | Fee: {TOTAL_FEE}% | Dust Filter: ${DUST_THRESHOLD}")

        total = portfolio_state['total_equity']
        dd = portfolio_state['drawdown'] * 100
        print("-" * 65)
        print(f"💰 EQUITY: ${total:.2f} | 📉 DD: {dd:+.2f}% | 🛡️ BN/HL: ${portfolio_state['bn_balance']:.0f}/${portfolio_state['hl_balance']:.0f}")
        print("-" * 65)

        positions = portfolio_state['positions']
        if positions:
            active_p = [c for c, s in positions.items() if s['bn'] != 0 or s['hl'] != 0]
            if active_p:
                print(f"{'COIN':<8} | {'BN SIZE':<12} | {'HL SIZE':<12} | {'STATUS'}")
                print("-" * 65)
                for c in active_p:
                    sizes = positions[c]
                    diff = abs(abs(sizes['bn']) - abs(sizes['hl']))
                    status = "✅ OK" if diff < 0.001 else f"⚠️ DIFF {diff:.3f}"
                    print(f"{c:<8} | {sizes['bn']:<12.4f} | {sizes['hl']:<12.4f} | {status}")
                print("-" * 65)

        print(f"{'COIN':<8} | {'PATH F (L-HL/S-BN)':<22} | {'PATH E (L-BN/S-HL)':<22}")
        for c in COIN_LIST:
            d = market_data[c]
            now = time.time()
            if (now - d['bn']['upd'] < 5) and (now - d['hl']['upd'] < 5):
                try:
                    disp_size = MEME_TRADE_SIZE if c in MEME_COINS_SET else MAJOR_TRADE_SIZE
                    hl_ask = get_vwap(d['hl']['asks'], disp_size)
                    hl_bid = get_vwap(d['hl']['bids'], disp_size)
                    f_net = ((d['bn']['bid'] - hl_ask) / hl_ask * 100) - TOTAL_FEE if hl_ask > 0 else -999
                    e_net = ((hl_bid - d['bn']['ask']) / d['bn']['ask'] * 100) - TOTAL_FEE if hl_bid > 0 else -999
                    
                    f_txt = f"{f_net:>6.2f}% {'🟢' if f_net > LOG_THRESHOLD else '❌'}"
                    e_txt = f"{e_net:>6.2f}% {'🟢' if e_net > LOG_THRESHOLD else '❌'}"
                    print(f"{c:<8} | {f_txt:<22} | {e_txt:<22}")
                except: print(f"{c:<8} | ⚠️ Calc Error")
            else:
                print(f"{c:<8} | ⏳ Syncing (BN: {int(now - d['bn']['upd'])}s, HL: {int(now - d['hl']['upd'])}s)")
        
        await asyncio.sleep(1)

async def main():
    await engine.initialize()

    startup_msg = f"🟢 <b>Harvest {VERSION} Online!</b>\n🛡️ Armed and ready with LAN connection."
    asyncio.create_task(send_telegram_msg(startup_msg))

    tasks = [
        asyncio.create_task(binance_worker()), 
        asyncio.create_task(dashboard()), 
        asyncio.create_task(monitor_portfolio()),
        asyncio.create_task(volume_scanner()), 
        asyncio.create_task(engine.flush_stale_positions())
    ]
    
    chunk_size = 8 
    for i in range(0, len(COIN_LIST), chunk_size):
        chunk = COIN_LIST[i : i + chunk_size]
        tasks.append(asyncio.create_task(hl_worker(chunk)))
        await asyncio.sleep(1.0) 
    
    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError: pass

if __name__ == "__main__":
    if sys.platform == 'win32':
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    
    # 🔥 [FORCE_TOUCH] ระบบตรวจสอบก่อนเริ่มงาน (Pre-Flight Check)
    print(f"🔍 Starting Pre-Flight Check for {VERSION}...")
    try:
        # 1. บังคับสร้างโฟลเดอร์ logs
        os.makedirs(LOG_DIR, exist_ok=True)
        
        # 2. ทดสอบเขียนไฟล์ Arb Log ทันทีเพื่อเช็ค Permission
        with open(ARB_LOG_FILE, 'a', newline='') as f:
            pass # แค่เปิดแล้วปิดเพื่อพิสูจน์ว่าสร้างได้
        
        print(f"✅ File System Ready: {ARB_LOG_FILE}")
    except Exception as e:
        print(f"❌ CRITICAL ERROR: Cannot access log folder/file: {e}")
        sys.exit(1) # ถ้าสร้างไฟล์ไม่ได้ ให้หยุดทำงานทันทีเพื่อแก้ไขสิทธิ์

    # --- เริ่มรันบอทปกติ ---
    try: 
        asyncio.run(main())
    except KeyboardInterrupt: 
        print("\n🛑 SYSTEM HALTED BY USER. Cleaning up...")
        # ยกเลิก Tasks ทั้งหมด
        for task in asyncio.all_tasks():
            task.cancel()
        
        # ปิดการเชื่อมต่อ Exchange
        try:
            # ใช้ loop เดิมที่ยังเหลืออยู่เพื่อปิด engine
            loop = asyncio.get_event_loop()
            if loop.is_running():
                asyncio.ensure_future(engine.close())
            else:
                loop.run_until_complete(engine.close())
        except:
            pass
            
        print("✅ Cleanup complete. Have a good rest!")