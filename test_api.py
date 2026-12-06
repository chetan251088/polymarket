"""Test script to check Polymarket API for beat price."""
import requests
import re

def main():
    # Try CLOB API for markets
    print("Fetching markets from CLOB API...")
    resp = requests.get('https://clob.polymarket.com/markets', timeout=30)
    
    if resp.status_code == 200:
        data = resp.json()
        print(f"Response type: {type(data)}")
        
        if isinstance(data, dict):
            print(f"Keys: {list(data.keys())[:10]}")
            markets = data.get('data', data.get('markets', []))
        else:
            markets = data
        
        print(f"Total markets: {len(markets) if isinstance(markets, list) else 'unknown'}")
        
        if isinstance(markets, list):
            # Find BTC Up/Down markets
            for m in markets[:50]:  # Check first 50
                q = m.get('question', '').lower()
                slug = m.get('market_slug', '').lower() if 'market_slug' in m else ''
                
                if 'up' in q and 'down' in q and ('btc' in q or 'bitcoin' in q):
                    print("\n" + "="*80)
                    print(f"Question: {m.get('question')}")
                    print(f"Slug: {slug}")
                    
                    # Look for price patterns in question
                    question = m.get('question', '')
                    prices = re.findall(r'[\d,]+\.\d{2}', question)
                    if prices:
                        print(f">>> Prices in question: {prices}")
                    
                    # Check all fields for price
                    for key, val in m.items():
                        if isinstance(val, str) and re.search(r'[\d,]+\.\d{2}', val):
                            print(f"  Field {key}: {val[:100]}")
    else:
        print(f"Error: {resp.status_code}")
        print(resp.text[:500])

if __name__ == "__main__":
    main()
