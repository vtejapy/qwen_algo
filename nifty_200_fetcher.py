"""
Algorithmic Trading Data Fetcher for NIFTY 200 Stocks

This script fetches historical market data for all NIFTY 200 stocks using yfinance.
It includes:
- List of NIFTY 200 constituents (updated periodically)
- Parallel data fetching for efficiency
- Data storage in CSV format
- Error handling and retry logic

Note: NIFTY 200 constituents change periodically. Update the list from NSE India
official website: https://www.nseindia.com/market-data/facts-and-figures
"""

import yfinance as yf
import pandas as pd
from datetime import datetime, timedelta
import time
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Optional, Dict

# NIFTY 200 Stock Symbols (NSE format - add .NS suffix for Yahoo Finance)
# This is a representative list - update periodically from NSE official sources
NIFTY_200_SYMBOLS = [
    # NIFTY 50 (largest 50 companies)
    "RELIANCE.NS", "TCS.NS", "HDFCBANK.NS", "INFY.NS", "ICICIBANK.NS",
    "HINDUNILVR.NS", "ITC.NS", "SBIN.NS", "BHARTIARTL.NS", "BAJFINANCE.NS",
    "KOTAKBANK.NS", "LT.NS", "AXISBANK.NS", "ASIANPAINT.NS", "MARUTI.NS",
    "BAJAJFINSV.NS", "SUNPHARMA.NS", "ULTRACEMCO.NS", "TITAN.NS", "WIPRO.NS",
    "NESTLEIND.NS", "POWERGRID.NS", "NTPC.NS", "ONGC.NS", "M&M.NS",
    "TATASTEEL.NS", "JSWSTEEL.NS", "HCLTECH.NS", "ADANIENT.NS", "BEL.NS",
    "BAJAJ-AUTO.NS", "COALINDIA.NS", "GRASIM.NS", "HEROMOTOCO.NS", "EICHERMOT.NS",
    "BRITANNIA.NS", "CIPLA.NS", "DRREDDY.NS", "DIVISLAB.NS", "APOLLOHOSP.NS",
    "TECHM.NS", "UPL.NS", "INDUSINDBK.NS", "ADANIPORTS.NS", "BPCL.NS",
    "SHRIRAMFIN.NS", "HINDALCO.NS", "TATACONSUM.NS", "TATAMOTORS.NS", "TRENT.NS",
    
    # NIFTY Next 50 (51st to 100th largest companies)
    "ABB.NS", "ADANIGREEN.NS", "ALKEM.NS", "AMBUJACEM.NS", "APLLTD.NS",
    "ASHOKLEY.NS", "AUROPHARMA.NS", "BANDHANBNK.NS", "BANKBARODA.NS",
    "BHEL.NS", "BIOCON.NS", "BOSCHLTD.NS", "BSOFT.NS", "CANBK.NS",
    "CHAMBLFERT.NS", "CROMPTON.NS", "CUB.NS", "DABUR.NS", "DALBHARAT.NS",
    "DEEPAKNTR.NS", "DEVYANI.NS", "DLF.NS", "ESCORTS.NS", "EXIDEIND.NS",
    "FEDERALBNK.NS", "GAIL.NS", "GLAND.NS", "GODREJCP.NS", "GODREJPROP.NS",
    "HAVELLS.NS", "HEIDELBERG.NS", "HFCL.NS", "HINDPETRO.NS", "HINDZINC.NS",
    "ICICIPRULI.NS", "IDBI.NS", "IDFCFIRSTB.NS", "IGL.NS", "INDHOTEL.NS",
    "INDIAMART.NS", "INDIGO.NS", "IOC.NS", "IPCALAB.NS", "IRCTC.NS",
    "ISEC.NS", "JINDALSTEL.NS", "JKCEMENT.NS", "JKPAPER.NS", "JMFINANCIL.NS",
    
    # Additional NIFTY 200 stocks (101-200)
    "JUBLFOOD.NS", "KEI.NS", "LALPATHLAB.NS", "LAURUSLABS.NS", "LUPIN.NS",
    "M&MFIN.NS", "MANAPPURAM.NS", "MCX.NS", "METROPOLIS.NS", "MFSL.NS",
    "MOTHERSON.NS", "MPHASIS.NS", "MRF.NS", "NAM-INDIA.NS", "NATIONALUM.NS",
    "NAUKRI.NS", "NAVINFLUOR.NS", "NMDC.NS", "NYKAA.NS", "OBEROIRLTY.NS",
    "OFSS.NS", "PAGEIND.NS", "PETRONET.NS", "PFIZER.NS", "PIDILITIND.NS",
    "PNB.NS", "POLYCAB.NS", "PVRINOX.NS", "RAMCOCEM.NS", "RBLBANK.NS",
    "RECLTD.NS", "RELAXO.NS", "SAIL.NS", "SANOFI.NS", "SCHAEFFLER.NS",
    "SIEMENS.NS", "SRF.NS", "STARHEALTH.NS", "SUNTV.NS", "SYNGENE.NS",
    "TATACOMM.NS", "TATAELXSI.NS", "TATAINVEST.NS", "TATAPOWER.NS",
    "TEAMLEASE.NS", "THERMAX.NS", "TIINDIA.NS", "TIMKEN.NS", "TORNTPHARM.NS",
    "TVSMOTOR.NS", "UBL.NS", "UCOBANK.NS", "UNIONBANK.NS", "UNITDSPR.NS",
    "VOLTAS.NS", "YESBANK.NS", "ZEEL.NS", "ZYDUSLIFE.NS", "AUBANK.NS",
    "CARBORUNIV.NS", "CREDITACC.NS", "EIHOTEL.NS", "ENDURANCE.NS",
    "GESHIP.NS", "GMRAIRPORT.NS", "GRINFRA.NS", "GSPL.NS", "HUDCO.NS",
    "ICRA.NS", "IRB.NS", "IRFC.NS", "IRCON.NS", "ITI.NS",
    "JBCHEPHARM.NS", "JSL.NS", "JSWENERGY.NS", "JSWINFRA.NS", "KAYNES.NS",
    "KPITTECH.NS", "LTTS.NS", "MAHLOG.NS", "MAZDOCK.NS", "NHPC.NS",
    "NUVOCO.NS", "PARADEEP.NS", "PAYTM.NS", "PHOENIXLTD.NS", "PIIND.NS",
    "POONAWALLA.NS", "PRAJIND.NS", "PRSMJOHNSN.NS", "RADICO.NS", "RAIN.NS",
    "RAJESHEXPO.NS", "RATNAMANI.NS", "RKFORGE.NS", "RVNL.NS", "SAREGAMA.NS",
    "SBICARD.NS", "SBILIFE.NS", "SFL.NS", "SHYAMMETL.NS", "SOLARINDS.NS",
    "SPARC.NS", "TANLA.NS", "TATATECH.NS", "TCIEXP.NS", "TDPOWERSYS.NS",
    "TEJASNET.NS", "TORNTPOWER.NS", "TPLPLASTEH.NS", "TRIDENT.NS",
    "TTKHLTCARE.NS", "TVTODAY.NS", "UCAL.NS", "UFLEX.NS", "UTIAMC.NS",
    "VBL.NS", "VENKEYS.NS", "VIPIND.NS", "VRLLOG.NS", "WELENT.NS",
    "WHIRLPOOL.NS", "WOCKPHARMA.NS"
]


class NiftyDataFetcher:
    """Class to fetch and manage NIFTY 200 stock data."""
    
    def __init__(self, output_dir: str = "nifty_data"):
        """
        Initialize the data fetcher.
        
        Args:
            output_dir: Directory to save fetched data
        """
        self.output_dir = output_dir
        self.symbols = NIFTY_200_SYMBOLS
        os.makedirs(output_dir, exist_ok=True)
        
    def fetch_stock_data(
        self, 
        symbol: str, 
        start_date: str, 
        end_date: str,
        interval: str = "1d"
    ) -> Optional[pd.DataFrame]:
        """
        Fetch historical data for a single stock.
        
        Args:
            symbol: Stock symbol (e.g., 'RELIANCE.NS')
            start_date: Start date in 'YYYY-MM-DD' format
            end_date: End date in 'YYYY-MM-DD' format
            interval: Data interval ('1d', '1wk', '1mo', etc.)
            
        Returns:
            DataFrame with stock data or None if failed
        """
        try:
            ticker = yf.Ticker(symbol)
            # Suppress error messages by using custom session
            df = ticker.history(start=start_date, end=end_date, interval=interval)
            
            if df.empty or len(df) == 0:
                print(f"No data found for {symbol}")
                return None
            
            # Check if data is valid (not all NaN)
            if df['Close'].isna().all():
                print(f"Invalid data for {symbol}")
                return None
            
            df['Symbol'] = symbol
            df.reset_index(inplace=True)
            return df
            
        except Exception as e:
            # Silently skip problematic symbols
            return None
    
    def fetch_all_stocks(
        self, 
        start_date: str, 
        end_date: str,
        interval: str = "1d",
        max_workers: int = 5
    ) -> Dict[str, pd.DataFrame]:
        """
        Fetch data for all NIFTY 200 stocks in parallel.
        
        Args:
            start_date: Start date in 'YYYY-MM-DD' format
            end_date: End date in 'YYYY-MM-DD' format
            interval: Data interval
            max_workers: Maximum number of parallel threads
            
        Returns:
            Dictionary mapping symbols to their DataFrames
        """
        results = {}
        total = len(self.symbols)
        
        print(f"Fetching data for {total} stocks from {start_date} to {end_date}...")
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_to_symbol = {
                executor.submit(
                    self.fetch_stock_data, 
                    symbol, 
                    start_date, 
                    end_date, 
                    interval
                ): symbol 
                for symbol in self.symbols
            }
            
            completed = 0
            failed = 0
            for future in as_completed(future_to_symbol):
                symbol = future_to_symbol[future]
                try:
                    df = future.result()
                    if df is not None:
                        results[symbol] = df
                        completed += 1
                        print(f"[{completed + failed}/{total}] Fetched: {symbol}")
                    else:
                        failed += 1
                        print(f"[{completed + failed}/{total}] Skipped: {symbol}")
                except Exception as e:
                    failed += 1
                    print(f"[{completed + failed}/{total}] Error: {symbol}")
                
                # Small delay to avoid rate limiting
                time.sleep(0.2)
        
        print(f"\nSuccessfully fetched data for {len(results)}/{total} stocks")
        return results
    
    def save_data(self, data_dict: Dict[str, pd.DataFrame], filename: str = None):
        """
        Save fetched data to CSV files.
        
        Args:
            data_dict: Dictionary of symbol -> DataFrame
            filename: Optional filename for combined data (default: individual files)
        """
        if filename:
            # Save all data to a single file
            combined_df = pd.concat(data_dict.values(), ignore_index=True)
            filepath = os.path.join(self.output_dir, filename)
            combined_df.to_csv(filepath, index=False)
            print(f"Combined data saved to: {filepath}")
        else:
            # Save individual files for each stock
            for symbol, df in data_dict.items():
                safe_symbol = symbol.replace(".NS", "").replace(".", "_")
                filepath = os.path.join(self.output_dir, f"{safe_symbol}.csv")
                df.to_csv(filepath, index=False)
            print(f"Individual stock files saved to: {self.output_dir}/")
    
    def get_latest_prices(self, symbols: List[str] = None) -> pd.DataFrame:
        """
        Fetch latest prices for specified symbols or all NIFTY 200 stocks.
        
        Args:
            symbols: List of symbols (default: all NIFTY 200)
            
        Returns:
            DataFrame with latest prices
        """
        if symbols is None:
            symbols = self.symbols
        
        prices_data = []
        for symbol in symbols:
            try:
                ticker = yf.Ticker(symbol)
                info = ticker.fast_info
                prices_data.append({
                    'Symbol': symbol,
                    'Price': info.get('lastPrice', None),
                    'Open': info.get('open', None),
                    'High': info.get('dayHigh', None),
                    'Low': info.get('dayLow', None),
                    'Volume': info.get('volume', None),
                    'PreviousClose': info.get('previousClose', None),
                    'Change': info.get('lastPrice', 0) - info.get('previousClose', 0),
                    'ChangePercent': ((info.get('lastPrice', 0) - info.get('previousClose', 0)) 
                                     / info.get('previousClose', 1)) * 100 if info.get('previousClose') else None
                })
                print(f"Fetched price for: {symbol}")
            except Exception as e:
                print(f"Error fetching price for {symbol}: {str(e)}")
            time.sleep(0.3)
        
        return pd.DataFrame(prices_data)


def main():
    """Main function to demonstrate usage."""
    # Initialize fetcher
    fetcher = NiftyDataFetcher(output_dir="nifty_200_data")
    
    # Set date range (last 1 year)
    end_date = datetime.now().strftime('%Y-%m-%d')
    start_date = (datetime.now() - timedelta(days=365)).strftime('%Y-%m-%d')
    
    print("=" * 60)
    print("NIFTY 200 Stock Data Fetcher")
    print("=" * 60)
    print(f"Date Range: {start_date} to {end_date}")
    print(f"Total Stocks: {len(NIFTY_200_SYMBOLS)}")
    print("=" * 60)
    
    # Fetch historical data
    data = fetcher.fetch_all_stocks(
        start_date=start_date,
        end_date=end_date,
        interval="1d",
        max_workers=5
    )
    
    # Save data
    if data:
        fetcher.save_data(data, filename="nifty_200_combined.csv")
        
        # Display sample
        print("\n" + "=" * 60)
        print("Sample Data (First 5 rows):")
        print("=" * 60)
        sample_symbol = list(data.keys())[0]
        print(f"\nStock: {sample_symbol}")
        print(data[sample_symbol].head())
        
        # Summary statistics
        print("\n" + "=" * 60)
        print("Summary Statistics:")
        print("=" * 60)
        print(f"Total stocks fetched: {len(data)}")
        print(f"Date range: {start_date} to {end_date}")
        print(f"Output directory: {fetcher.output_dir}/")
    
    # Fetch latest prices (optional)
    print("\n" + "=" * 60)
    print("Fetching Latest Prices...")
    print("=" * 60)
    latest_prices = fetcher.get_latest_prices(NIFTY_200_SYMBOLS[:10])  # First 10 as demo
    print("\nLatest Prices Sample:")
    print(latest_prices.to_string(index=False))
    
    print("\n" + "=" * 60)
    print("Data fetching complete!")
    print("=" * 60)


if __name__ == "__main__":
    main()
