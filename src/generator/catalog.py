"""Master data: distribution centers, suppliers, products, retailers and promotions.

Each entity carries two kinds of fields:
- exported fields, written to the Raw layer (see `export()`);
- hidden behavior fields (prefixed with `b_`), used only by the simulation to create
  the patterns the pipeline must later discover (trends, churn, late payers...).
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass, field
from datetime import date, timedelta

from faker import Faker

# --- Geography -------------------------------------------------------------------------

# Distribution center -> (city, state, base probability of a late delivery).
# Long-distance and dense-traffic regions are deliberately worse.
DISTRIBUTION_CENTERS = {
    "DC01": ("Sao Paulo", "SP", 0.06),
    "DC02": ("Rio de Janeiro", "RJ", 0.11),
    "DC03": ("Belo Horizonte", "MG", 0.07),
    "DC04": ("Curitiba", "PR", 0.05),
    "DC05": ("Recife", "PE", 0.14),
    "DC06": ("Goiania", "GO", 0.17),
}

# State -> (region, distribution center, share of retailers).
STATES = {
    "SP": ("Sudeste", "DC01", 0.27),
    "RJ": ("Sudeste", "DC02", 0.12),
    "ES": ("Sudeste", "DC02", 0.02),
    "MG": ("Sudeste", "DC03", 0.11),
    "PR": ("Sul", "DC04", 0.06),
    "SC": ("Sul", "DC04", 0.05),
    "RS": ("Sul", "DC04", 0.07),
    "BA": ("Nordeste", "DC05", 0.07),
    "PE": ("Nordeste", "DC05", 0.05),
    "CE": ("Nordeste", "DC05", 0.05),
    "GO": ("Centro-Oeste", "DC06", 0.04),
    "DF": ("Centro-Oeste", "DC06", 0.03),
    "PA": ("Norte", "DC06", 0.03),
    "AM": ("Norte", "DC06", 0.03),
}

# --- Product categories ----------------------------------------------------------------

# category -> (owner: own/partner/both, price range per pack, pack size,
#              yearly trend mean, summer seasonality amplitude)
CATEGORIES = {
    "beer": ("both", (38.0, 95.0), 12, 0.02, 0.35),
    "soft_drink": ("own", (28.0, 55.0), 12, -0.06, 0.25),
    "water": ("own", (12.0, 28.0), 12, 0.04, 0.40),
    "energy_drink": ("partner", (65.0, 130.0), 6, 0.30, 0.10),
    "juice": ("partner", (30.0, 62.0), 6, 0.03, 0.15),
    "spirits": ("partner", (45.0, 160.0), 1, 0.00, -0.10),
    "wine": ("partner", (35.0, 120.0), 1, -0.02, -0.20),
    "snacks": ("partner", (15.0, 48.0), 10, 0.12, 0.00),
}

# How much each retailer type cares about each category (relative weights).
CATEGORY_PREFERENCE = {
    "bar": {"beer": 5.0, "spirits": 2.5, "soft_drink": 1.5, "energy_drink": 1.5,
            "snacks": 1.5, "water": 1.0, "juice": 0.3, "wine": 0.3},
    "restaurant": {"beer": 2.5, "soft_drink": 2.5, "water": 2.0, "juice": 1.5,
                   "wine": 2.0, "spirits": 0.8, "energy_drink": 0.3, "snacks": 0.3},
    "grocery": {"beer": 3.0, "soft_drink": 3.0, "water": 2.5, "snacks": 2.0,
                "juice": 1.5, "energy_drink": 1.2, "spirits": 1.0, "wine": 1.0},
}

# Beta(a, b) for affinity with partner brands: bars lean towards energy drinks and spirits,
# grocery stores stay mostly with own brands.
PARTNER_AFFINITY = {"bar": (5, 4), "restaurant": (3, 4), "grocery": (2, 6)}

RETAILER_TYPES = {
    # type -> (share, mean days between orders, mean items per order, quantity scale)
    "bar": (0.45, 3.15, 3.2, 1.0),
    "restaurant": (0.30, 4.15, 3.8, 1.4),
    "grocery": (0.25, 4.85, 5.5, 2.6),
}

CHANNELS = {"app": 0.70, "telesales": 0.15, "sales_rep": 0.15}

OWN_BRANDS = ["Aurora", "Serra Fina", "Brisa do Vale", "Rio Claro"]
PARTNER_PREFIX = ["Nativa", "Grao", "Ponto", "Raiz", "Maresia", "Solar", "Terra Boa",
                  "Bem Bom", "Cachoeira", "Alvorada", "Mandacaru", "Ipe", "Pampa",
                  "Cerrado", "Litoral", "Montanha", "Lua Cheia", "Sertao"]
PARTNER_SUFFIX = {"beer": "Cervejaria Artesanal", "energy_drink": "Energia",
                  "juice": "Sucos", "spirits": "Destilaria", "wine": "Vinicola",
                  "snacks": "Alimentos"}
PRODUCT_WORDS = ["Classic", "Premium", "Zero", "Gold", "Original", "Tropical", "Lemon",
                 "Red", "Extra", "Light", "Puro", "Intenso", "Leve", "Reserva", "Citrus"]


@dataclass
class DistributionCenter:
    distribution_center_id: str
    city: str
    state: str
    b_late_rate: float

    def export(self) -> dict:
        return {"distribution_center_id": self.distribution_center_id,
                "city": self.city, "state": self.state}


@dataclass
class Supplier:
    supplier_id: str
    name: str
    supplier_type: str  # own / partner
    category: str | None
    brand: str = ""
    b_late_factor: float = 1.0  # multiplies the late-delivery probability
    b_reliability: float = 1.0  # lower = more stock disruptions
    b_report_gap: float = 0.0  # chance of skipping the daily stock report

    def export(self) -> dict:
        return {"supplier_id": self.supplier_id, "name": self.name,
                "supplier_type": self.supplier_type}


@dataclass
class Product:
    product_id: str
    sku: str
    name: str
    category: str
    supplier_id: str
    is_own: bool
    list_price: float
    pack_size: int
    b_popularity: float = 1.0
    b_trend: float = 0.0  # yearly growth rate
    b_season: float = 0.0  # summer amplitude

    def export(self) -> dict:
        return {"product_id": self.product_id, "sku": self.sku, "name": self.name,
                "category": self.category, "supplier_id": self.supplier_id,
                "list_price": f"{self.list_price:.2f}", "pack_size": self.pack_size}


@dataclass
class Retailer:
    retailer_id: str
    cnpj: str
    name: str
    retailer_type: str
    state: str
    city: str
    signup_date: date
    credit_eligible: bool
    b_interval: float = 5.0
    b_channel: str = "app"
    b_partner_affinity: float = 0.3
    b_payer: str = "good"  # good / late / defaulter
    b_credit_share: float = 0.0
    b_churn_date: date | None = None
    b_promo_only: bool = False
    b_promo_sensitivity: float = 1.0
    # mutable simulation state
    active: bool = True
    open_credit: list = field(default_factory=list)  # (due_date, paid_date | None)
    recovering_until: date | None = None  # buys less for a while after paying late

    @property
    def distribution_center_id(self) -> str:
        return STATES[self.state][1]

    def export(self) -> dict:
        return {"retailer_id": self.retailer_id, "cnpj": self.cnpj, "name": self.name,
                "retailer_type": self.retailer_type, "state": self.state,
                "city": self.city, "signup_date": self.signup_date.isoformat(),
                "credit_eligible": self.credit_eligible}


@dataclass
class Promotion:
    promotion_id: str
    product_id: str
    discount_pct: float
    start_date: date
    end_date: date
    funded_by: str  # platform / partner
    b_lift: float = 2.0
    b_pull_forward: bool = False  # demand dips after the promotion ends

    def export(self) -> dict:
        return {"promotion_id": self.promotion_id, "product_id": self.product_id,
                "discount_pct": f"{self.discount_pct:.2f}",
                "start_date": self.start_date.isoformat(),
                "end_date": self.end_date.isoformat(), "funded_by": self.funded_by}


def weighted_choice(rng: random.Random, weights: dict):
    keys = list(weights)
    return rng.choices(keys, weights=[weights[k] for k in keys], k=1)[0]


def build_distribution_centers() -> dict[str, DistributionCenter]:
    return {dc: DistributionCenter(dc, city, state, late)
            for dc, (city, state, late) in DISTRIBUTION_CENTERS.items()}


def build_suppliers(rng: random.Random) -> list[Supplier]:
    suppliers = [Supplier(f"S{i + 1:03d}", f"{brand} Bebidas", "own", None, brand=brand)
                 for i, brand in enumerate(OWN_BRANDS)]
    used: set[str] = set()
    n = len(suppliers)
    # Several partners per partner-owned category, each with its own reliability.
    for category, suffix in PARTNER_SUFFIX.items():
        for _ in range(4 if category != "beer" else 5):
            while True:
                prefix = rng.choice(PARTNER_PREFIX)
                name = f"{prefix} {suffix}"
                if name not in used:
                    used.add(name)
                    break
            n += 1
            suppliers.append(Supplier(
                f"S{n:03d}", name, "partner", category, brand=prefix,
                b_late_factor=rng.choice([0.7, 1.0, 1.0, 1.4, 2.2]),
                b_reliability=rng.choice([0.6, 0.85, 1.0, 1.0]),
                b_report_gap=rng.choice([0.0, 0.0, 0.03, 0.12]),
            ))
    return suppliers


def build_products(rng: random.Random, suppliers: list[Supplier]) -> list[Product]:
    own = [s for s in suppliers if s.supplier_type == "own"]
    partners_by_cat: dict[str, list[Supplier]] = {}
    for s in suppliers:
        if s.supplier_type == "partner":
            partners_by_cat.setdefault(s.category, []).append(s)

    products: list[Product] = []
    names: set[str] = set()

    def add(category: str, supplier: Supplier, is_own: bool) -> None:
        _, (low, high), pack, trend, season = CATEGORIES[category]
        brand = supplier.brand
        while True:
            name = f"{brand} {rng.choice(PRODUCT_WORDS)} {rng.randint(1, 99)}"
            if name not in names:
                names.add(name)
                break
        pid = f"P{len(products) + 1:04d}"
        products.append(Product(
            product_id=pid, sku=f"SKU-{category[:3].upper()}-{len(products) + 1:05d}",
            name=name, category=category, supplier_id=supplier.supplier_id, is_own=is_own,
            list_price=round(rng.uniform(low, high), 2), pack_size=pack,
            # Pareto popularity: a few products sell a lot, most sell little.
            b_popularity=rng.paretovariate(1.6),
            b_trend=rng.gauss(trend, 0.08),
            b_season=season,
        ))

    for category, (owner, *_rest) in CATEGORIES.items():
        if owner in ("own", "both"):
            for _ in range(40 if category == "beer" else 25):
                add(category, rng.choice(own), True)
        if owner in ("partner", "both"):
            for supplier in partners_by_cat[category]:
                for _ in range(rng.randint(10, 16)):
                    add(category, supplier, False)
    return products


def build_retailers(rng: random.Random, fake: Faker, count: int,
                    start: date, end: date) -> list[Retailer]:
    span = (end - start).days
    state_weights = {uf: share for uf, (_, _, share) in STATES.items()}
    type_weights = {t: v[0] for t, v in RETAILER_TYPES.items()}
    retailers = []
    for i in range(count):
        rtype = weighted_choice(rng, type_weights)
        # 70% were already customers; the rest join during the period.
        if rng.random() < 0.7:
            signup = start - timedelta(days=rng.randint(30, 900))
        else:
            signup = start + timedelta(days=rng.randint(0, span - 30))
        first = fake.first_name()
        name = {"bar": f"Bar do {first}", "restaurant": f"Restaurante {fake.last_name()}",
                "grocery": f"Mercado {fake.last_name()}"}[rtype]
        payer = weighted_choice(rng, {"good": 0.78, "late": 0.16, "defaulter": 0.06})
        credit = rng.random() < {"bar": 0.45, "restaurant": 0.6, "grocery": 0.75}[rtype]
        churn = None
        if rng.random() < 0.18:
            churn = signup + timedelta(days=rng.randint(60, 500))
        mean_interval = RETAILER_TYPES[rtype][1]
        retailers.append(Retailer(
            retailer_id=f"R{i + 1:06d}", cnpj=fake.cnpj(), name=name, retailer_type=rtype,
            state=weighted_choice(rng, state_weights), city=fake.city(),
            signup_date=signup, credit_eligible=credit,
            b_interval=mean_interval * math.exp(rng.gauss(0, 0.45)),
            b_channel=weighted_choice(rng, CHANNELS),
            b_partner_affinity=min(0.9, max(0.05, rng.betavariate(*PARTNER_AFFINITY[rtype]))),
            b_payer=payer,
            b_credit_share=rng.uniform(0.3, 0.9) if credit else 0.0,
            b_churn_date=churn,
            b_promo_only=rng.random() < 0.04,
            b_promo_sensitivity=rng.choice([0.5, 1.0, 1.0, 1.5, 2.5]),
        ))
    return retailers


def build_promotions(rng: random.Random, products: list[Product], suppliers: list[Supplier],
                     start: date, end: date) -> list[Promotion]:
    promos = []
    day = start - timedelta(days=20)
    # About eight promotions start every month, on popular products more often.
    popular = sorted(products, key=lambda p: p.b_popularity, reverse=True)[:150]
    while day <= end:
        for _ in range(rng.randint(6, 10)):
            product = rng.choice(popular if rng.random() < 0.7 else products)
            begin = day + timedelta(days=rng.randint(0, 29))
            length = rng.randint(7, 21)
            funded = "platform" if product.is_own else (
                "partner" if rng.random() < 0.7 else "platform")
            promos.append(Promotion(
                promotion_id=f"PR{len(promos) + 1:05d}", product_id=product.product_id,
                discount_pct=rng.choice([5, 8, 10, 12, 15, 20, 25, 30]),
                start_date=begin, end_date=begin + timedelta(days=length - 1),
                funded_by=funded, b_lift=rng.uniform(1.2, 2.0),
                b_pull_forward=rng.random() < 0.5,
            ))
        day += timedelta(days=30)
    return promos
