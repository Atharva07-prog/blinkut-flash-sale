from __future__ import annotations

import math
from typing import Any

# Representative sample of Blinkut's 20 hot festival drop SKUs
FESTIVAL_PRODUCTS: list[dict[str, Any]] = [
    {"id": "prod-diwali-lights", "name": "Smart LED Curtain Lights", "category": "Lighting", "price_cents": 79900, "flash_sale": True, "default_stock": 2500},
    {"id": "prod-sweets-box", "name": "Royal Kaju Katli Tin (1kg)", "category": "Sweets", "price_cents": 99900, "flash_sale": True, "default_stock": 2500},
    {"id": "prod-speaker-mini", "name": "Pulse Mini Bluetooth Speaker", "category": "Electronics", "price_cents": 149900, "flash_sale": True, "default_stock": 2500},
    {"id": "prod-airpods-case", "name": "Ceramic Earbuds Pro", "category": "Electronics", "price_cents": 299900, "flash_sale": True, "default_stock": 2500},
    {"id": "prod-gift-hamper", "name": "Festival Dry Fruit Hamper", "category": "Gifting", "price_cents": 129900, "flash_sale": True, "default_stock": 2500},
    {"id": "prod-brass-diya", "name": "Handcrafted Brass Diya Set (12)", "category": "Decor", "price_cents": 59900, "flash_sale": True, "default_stock": 2500},
    {"id": "prod-candle-duo", "name": "Sandalwood & Rose Candle Duo", "category": "Decor", "price_cents": 49900, "flash_sale": False, "default_stock": 2500},
    {"id": "prod-rangoli-kit", "name": "Organic Rangoli Powder Kit", "category": "Decor", "price_cents": 24900, "flash_sale": False, "default_stock": 2500},
    {"id": "prod-chocolate-box", "name": "Artisan Dark Truffle Box", "category": "Sweets", "price_cents": 69900, "flash_sale": True, "default_stock": 2500},
    {"id": "prod-kettle-steel", "name": "Rapid Boil Electric Kettle", "category": "Appliances", "price_cents": 119900, "flash_sale": True, "default_stock": 2500},
    {"id": "prod-mixer-compact", "name": "Compact Spice Grinder", "category": "Appliances", "price_cents": 159900, "flash_sale": False, "default_stock": 2500},
    {"id": "prod-tea-set", "name": "Porcelain Masala Chai Set", "category": "Kitchen", "price_cents": 189900, "flash_sale": False, "default_stock": 2500},
    {"id": "prod-powerbank-20k", "name": "FastCharge 20000mAh Power Bank", "category": "Electronics", "price_cents": 169900, "flash_sale": True, "default_stock": 2500},
    {"id": "prod-fairy-jar", "name": "Solar Fairy Mason Jar Pack", "category": "Lighting", "price_cents": 44900, "flash_sale": False, "default_stock": 2500},
    {"id": "prod-incense-box", "name": "Temple Incense Cones (100)", "category": "Pooja", "price_cents": 19900, "flash_sale": False, "default_stock": 2500},
    {"id": "prod-silver-coin", "name": "999 Silver Festival Coin (10g)", "category": "Gifting", "price_cents": 119900, "flash_sale": True, "default_stock": 2500},
    {"id": "prod-table-runner", "name": "Zari Embroidered Table Runner", "category": "Home", "price_cents": 89900, "flash_sale": False, "default_stock": 2500},
    {"id": "prod-copper-jug", "name": "Hammered Copper Carafe Set", "category": "Kitchen", "price_cents": 139900, "flash_sale": True, "default_stock": 2500},
    {"id": "prod-ghee-jar", "name": "A2 Bilona Cow Ghee (500ml)", "category": "Pantry", "price_cents": 84900, "flash_sale": False, "default_stock": 2500},
    {"id": "prod-party-pack", "name": "Festival Sparkling Drink Pack", "category": "Beverages", "price_cents": 39900, "flash_sale": True, "default_stock": 2500},
]

# Base city clusters for 500 dark stores (used for Bonus: nearest-store fulfillment!)
CITY_CLUSTERS = [
    ("Bengaluru", 12.9716, 77.5946),
    ("Mumbai", 19.0760, 72.8777),
    ("Delhi", 28.6139, 77.2090),
    ("Hyderabad", 17.3850, 78.4867),
    ("Pune", 18.5204, 73.8567),
]


def generate_stores(count: int = 12) -> list[dict[str, Any]]:
    stores: list[dict[str, Any]] = []
    for i in range(1, count + 1):
        city, base_lat, base_lon = CITY_CLUSTERS[(i - 1) % len(CITY_CLUSTERS)]
        # Deterministic small offset inside the city
        lat = base_lat + ((i % 7) - 3) * 0.018
        lon = base_lon + (((i // 2) % 7) - 3) * 0.018
        stores.append(
            {
                "id": f"store-{i:03d}",
                "name": f"Blinkut {city} Dark Store #{i:03d}",
                "city": city,
                "lat": round(lat, 5),
                "lon": round(lon, 5),
            }
        )
    return stores


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    return round(2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a)), 2)
