"""Day-by-day simulation of the marketplace.

Every day the simulation:
1. receives stock replenishments and starts or ends supply disruptions;
2. decides which retailers order (frequency, weekday, season, churn, overdue credit);
3. builds each order from product demand (popularity, trend, season, promotions);
4. serves items from stock, logging shortfalls as fulfillment events;
5. schedules deliveries and payments, whose outcomes are written on the day they happen;
6. writes one file per entity for that day, plus the daily stock snapshot.

The patterns behind the business questions are created here on purpose, for example:
partner suppliers with worse delivery, retailers who stop buying, late payers who
then buy less, promotions that pull demand forward, and products that run out.
"""

from __future__ import annotations

import math
import random
import sys
from collections import defaultdict
from datetime import date, datetime, time, timedelta

from faker import Faker

from generator.catalog import (
    CATEGORY_PREFERENCE,
    CHANNELS,
    RETAILER_TYPES,
    Product,
    Promotion,
    Retailer,
    build_distribution_centers,
    build_products,
    build_promotions,
    build_retailers,
    build_suppliers,
)
from generator.config import GeneratorConfig
from generator.dirty import Dirtier
from generator.writers import RawWriter

WEEKDAY_FACTOR = [1.10, 1.00, 1.00, 1.15, 1.25, 0.60, 0.15]  # Monday .. Sunday
CHANNEL_QTY = {"app": 1.0, "telesales": 1.15, "sales_rep": 1.35}
WINDOWS = [(8, 12), (13, 18)]


def season_factor(day: date, amplitude: float) -> float:
    """Peaks in mid-January (Brazilian summer), lowest in mid-July."""
    angle = 2 * math.pi * (day.timetuple().tm_yday - 15) / 365.25
    factor = 1 + amplitude * math.cos(angle)
    if day.month == 12 and day.day >= 15:  # year-end parties
        factor *= 1.25
    return factor


class Simulation:
    def __init__(self, config: GeneratorConfig) -> None:
        self.cfg = config
        self.rng = random.Random(config.seed)
        # Errors use their own random stream: changing the dirty rate never changes
        # the underlying business data.
        self.dirt = Dirtier(random.Random(config.seed + 1), config.dirty_rate)
        fake = Faker("pt_BR")
        fake.seed_instance(config.seed)

        self.dcs = build_distribution_centers()
        self.suppliers = build_suppliers(self.rng)
        self.supplier_by_id = {s.supplier_id: s for s in self.suppliers}
        self.products = build_products(self.rng, self.suppliers)
        self.product_by_id = {p.product_id: p for p in self.products}
        self.own_products = [p for p in self.products if p.is_own]
        self.partner_products = [p for p in self.products if not p.is_own]
        self.retailers = build_retailers(self.rng, fake, config.retailers,
                                         config.start, config.end)
        self.promotions = build_promotions(self.rng, self.products, self.suppliers,
                                           config.start, config.end)
        self.promos_by_product: dict[str, list[Promotion]] = defaultdict(list)
        for promo in self.promotions:
            self.promos_by_product[promo.product_id].append(promo)

        # Stock: own brands per (distribution center, product); partners per product.
        self.stock: dict[tuple, int] = {}
        self.demand_avg: dict[tuple, float] = {}
        for dc in self.dcs:
            for p in self.own_products:
                self.stock[(dc, p.product_id)] = 300
                self.demand_avg[(dc, p.product_id)] = 5.0
        for p in self.partner_products:
            self.stock[(None, p.product_id)] = 600
            self.demand_avg[(None, p.product_id)] = 10.0
        self.incoming: dict[date, list[tuple[tuple, int]]] = defaultdict(list)
        self.on_order: dict[tuple, int] = defaultdict(int)
        self.disrupted_until: dict[str, date] = {}

        self.later_deliveries: dict[date, list[dict]] = defaultdict(list)
        self.later_payments: dict[date, list[dict]] = defaultdict(list)
        self.ids = defaultdict(int)
        self.counts: dict[str, int] = defaultdict(int)
        self.writer = RawWriter(config.output_dir)

    # --- helpers -----------------------------------------------------------------------

    def next_id(self, prefix: str, width: int = 9) -> str:
        self.ids[prefix] += 1
        return f"{prefix}{self.ids[prefix]:0{width}d}"

    def active_promo(self, product_id: str, day: date) -> Promotion | None:
        for promo in self.promos_by_product.get(product_id, ()):
            if promo.start_date <= day <= promo.end_date:
                return promo
        return None

    def promo_effect(self, product: Product, day: date) -> float:
        for promo in self.promos_by_product.get(product.product_id, ()):
            if promo.start_date <= day <= promo.end_date:
                return promo.b_lift
            length = (promo.end_date - promo.start_date).days + 1
            if promo.b_pull_forward and promo.end_date < day <= promo.end_date + timedelta(
                    days=length):
                return 0.45  # customers stocked up during the promotion
        return 1.0

    def product_weights(self, day: date) -> dict:
        """Cumulative demand weights per retailer type, for own and partner products."""
        years = (day - self.cfg.start).days / 365.25
        weights = {}
        for rtype, prefs in CATEGORY_PREFERENCE.items():
            for pool_name, pool in (("own", self.own_products),
                                    ("partner", self.partner_products)):
                cum, total = [], 0.0
                for p in pool:
                    total += (p.b_popularity * prefs[p.category]
                              * season_factor(day, p.b_season)
                              * (1 + p.b_trend) ** years
                              * self.promo_effect(p, day))
                    cum.append(total)
                weights[(rtype, pool_name)] = (pool, cum)
        return weights

    @staticmethod
    def has_overdue(retailer: Retailer, day: date) -> bool:
        still_open = []
        for due, paid in retailer.open_credit:
            if paid is not None and paid <= day:
                if paid > due:  # settled late: confidence takes a while to come back
                    retailer.recovering_until = paid + timedelta(days=45)
            else:
                still_open.append((due, paid))
        retailer.open_credit = still_open
        return any(due < day for due, _ in still_open)

    # --- stock -------------------------------------------------------------------------

    def start_of_day_stock(self, day: date) -> None:
        for key, qty in self.incoming.pop(day, []):
            self.stock[key] += qty
            self.on_order[key] -= qty
        # New supply disruptions: own brands rarely, unreliable partners more often.
        for p in self.products:
            reliability = 1.0 if p.is_own else self.supplier_by_id[p.supplier_id].b_reliability
            if p.product_id not in self.disrupted_until and self.rng.random() < (
                    0.0007 / reliability):
                self.disrupted_until[p.product_id] = day + timedelta(
                    days=self.rng.randint(7, 25))
        for pid in [pid for pid, until in self.disrupted_until.items() if until < day]:
            del self.disrupted_until[pid]

    def end_of_day_stock(self, day: date, demand: dict[tuple, int], emit: bool) -> None:
        snapshots = []
        for key, on_hand in self.stock.items():
            dc, pid = key
            self.demand_avg[key] = 0.85 * self.demand_avg[key] + 0.15 * demand.get(key, 0)
            avg = self.demand_avg[key]
            if (pid not in self.disrupted_until
                    and on_hand + self.on_order[key] < avg * 9):
                qty = max(24, round(avg * 21))
                lead = self.rng.randint(3, 6) if dc else self.rng.randint(4, 10)
                self.incoming[day + timedelta(days=lead)].append((key, qty))
                self.on_order[key] += qty
            if not emit:
                continue
            if dc is None:
                supplier = self.supplier_by_id[self.product_by_id[pid].supplier_id]
                if self.rng.random() < supplier.b_report_gap:
                    continue  # this partner did not send today's report
            snapshots.append({
                "snapshot_date": day.isoformat(),
                "product_id": pid,
                "distribution_center_id": dc,
                "stock_source": "own_dc" if dc else "partner_reported",
                "quantity_on_hand": self.dirt.negative(on_hand) if on_hand else 0,
            })
        if emit:
            self.emit("inventory_snapshots", snapshots, day)

    # --- orders ------------------------------------------------------------------------

    def wants_to_order(self, r: Retailer, day: date, promos_today: list[str]) -> str | None:
        """Return the order kind ('regular', 'promo_only', 'reactivation') or None."""
        if day < r.signup_date:
            return None
        if r.active and r.b_churn_date and day >= r.b_churn_date:
            r.active = False
        if not r.active:
            # Promotions are what brings inactive retailers back.
            chance = 0.0012 * r.b_promo_sensitivity * len(promos_today) / 8
            if promos_today and self.rng.random() < chance:
                r.active = True
                r.b_churn_date = None
                return "reactivation"
            return None
        prob = WEEKDAY_FACTOR[day.weekday()] * season_factor(day, 0.15) / r.b_interval
        if self.has_overdue(r, day):
            prob *= 0.35  # credit blocked: the retailer buys much less
        elif r.recovering_until and day <= r.recovering_until:
            prob *= 0.7
        if r.b_promo_only:
            if not promos_today:
                return None
            return "promo_only" if self.rng.random() < prob * 0.5 else None
        return "regular" if self.rng.random() < prob else None

    def pick_products(self, r: Retailer, kind: str, weights: dict,
                      promos_today: list[str]) -> list[Product]:
        mean_items = RETAILER_TYPES[r.retailer_type][2]
        n = max(1, min(15, round(self.rng.gammavariate(2.0, mean_items / 2))))
        chosen: list[Product] = []
        if kind in ("promo_only", "reactivation"):
            first = self.product_by_id[self.rng.choice(promos_today)]
            chosen.append(first)
            if kind == "promo_only":
                if self.rng.random() < 0.4:
                    chosen.append(self.product_by_id[self.rng.choice(promos_today)])
                n = 0
        for _ in range(n - len(chosen)):
            pool_name = "partner" if self.rng.random() < r.b_partner_affinity else "own"
            pool, cum = weights[(r.retailer_type, pool_name)]
            chosen.append(self.rng.choices(pool, cum_weights=cum, k=1)[0])
        unique = {p.product_id: p for p in chosen}
        return list(unique.values())

    def create_order(self, r: Retailer, day: date, kind: str, weights: dict,
                     promos_today: list[str], demand: dict, emit: bool, out: dict) -> None:
        start_hour = 10 if r.retailer_type == "bar" else 7
        ts = datetime.combine(day, time(self.rng.randint(start_hour, 19),
                                        self.rng.randint(0, 59), self.rng.randint(0, 59)))
        channel = r.b_channel if self.rng.random() < 0.8 else self.rng.choices(
            list(CHANNELS), weights=list(CHANNELS.values()))[0]
        order_id = self.next_id("O")
        dc = r.distribution_center_id
        qty_scale = RETAILER_TYPES[r.retailer_type][3] * CHANNEL_QTY[channel]

        items, shortfalls = [], []
        shipments: dict[str | None, float] = defaultdict(float)  # partner id/None -> value
        for product in self.pick_products(r, kind, weights, promos_today):
            promo = self.active_promo(product.product_id, day)
            qty = max(1, round(self.rng.lognormvariate(math.log(3 * qty_scale), 0.55)))
            if promo:
                qty = max(1, round(qty * (1 + 0.15 * r.b_promo_sensitivity)))
            price = product.list_price * (1 - promo.discount_pct / 100) if promo else (
                product.list_price)
            key = (dc, product.product_id) if product.is_own else (None, product.product_id)
            served = min(qty, max(self.stock[key], 0))
            self.stock[key] -= served
            demand[key] = demand.get(key, 0) + qty
            item_id = self.next_id("I", 10)
            items.append({
                "order_item_id": item_id, "order_id": order_id,
                "product_id": product.product_id,
                "quantity": self.dirt.negative(qty),
                "unit_price": f"{price:.2f}", "list_price": f"{product.list_price:.2f}",
                "promotion_id": promo.promotion_id if promo else None,
            })
            if served < qty:
                shortfalls.append({
                    "event_id": self.next_id("F"), "order_id": order_id,
                    "order_item_id": item_id, "product_id": product.product_id,
                    "distribution_center_id": dc if product.is_own else None,
                    "stock_source": "own_dc" if product.is_own else "partner",
                    "requested_quantity": qty, "fulfilled_quantity": served,
                    "reason": "out_of_stock",
                    "event_ts": (ts + timedelta(minutes=self.rng.randint(5, 90))).isoformat(),
                })
            if served:
                shipments[None if product.is_own else product.supplier_id] += served * price

        if not emit:
            return
        order = {"order_id": order_id, "retailer_id": r.retailer_id,
                 "order_ts": ts.isoformat(timespec="seconds"), "channel": channel,
                 "state": self.dirt.state(r.state), "distribution_center_id": dc}
        out["orders"].append(self.dirt.blank(order, ("channel",)))
        for item in items:
            out["order_items"].append(self.dirt.blank(item, ("unit_price",)))
        out["fulfillment_events"] += shortfalls
        self.schedule_deliveries(order_id, dc, day, ts, shipments, out)
        total = sum(shipments.values())
        if total > 0:
            self.schedule_payment(r, order_id, day, ts, total, out)

    def schedule_deliveries(self, order_id: str, dc: str, day: date, ts: datetime,
                            shipments: dict, out: dict) -> None:
        for supplier_id in shipments:
            partner = self.supplier_by_id[supplier_id] if supplier_id else None
            lead = self.rng.randint(2, 4) if partner else self.rng.randint(1, 2)
            scheduled = day + timedelta(days=lead)
            w_start, w_end = self.rng.choice(WINDOWS)
            start = datetime.combine(scheduled, time(w_start))
            end = datetime.combine(scheduled, time(w_end))
            base = {
                "delivery_id": self.next_id("D"), "order_id": order_id,
                "shipped_by": "partner" if partner else "platform",
                "supplier_id": supplier_id,
                "distribution_center_id": None if partner else dc,
                "scheduled_date": scheduled.isoformat(),
                "window_start": start.isoformat(timespec="seconds"),
                "window_end": end.isoformat(timespec="seconds"),
            }
            out["deliveries"].append({**base, "status": "scheduled", "delivered_at": None,
                                      "updated_at": ts.isoformat(timespec="seconds")})
            late_prob = self.dcs[dc].b_late_rate * (partner.b_late_factor if partner else 1)
            if scheduled.month == 12:
                late_prob *= 1.4
            roll = self.rng.random()
            if roll < 0.015:
                status, when = "failed", end + timedelta(hours=self.rng.uniform(0, 2))
                delivered = None
            elif roll < 0.015 + late_prob:
                status = "delivered"
                when = delivered = end + timedelta(hours=self.rng.uniform(0.3, 30))
            else:
                status = "delivered"
                span = (w_end - w_start) * 3600
                when = delivered = start + timedelta(seconds=self.rng.uniform(0, span - 600))
            final = {**base, "status": status, "delivered_at": self.dirt.timestamp(delivered),
                     "updated_at": when.isoformat(timespec="seconds")}
            if status == "delivered":
                final = self.dirt.blank(final, ("delivered_at",), 0.5)
            self.later_deliveries[when.date()].append(final)

    def schedule_payment(self, r: Retailer, order_id: str, day: date, ts: datetime,
                         total: float, out: dict) -> None:
        overdue = self.has_overdue(r, day)
        use_credit = (r.credit_eligible and not overdue
                      and self.rng.random() < r.b_credit_share)
        payment = {"payment_id": self.next_id("PY"), "order_id": order_id,
                   "retailer_id": r.retailer_id, "amount": self.dirt.amount(total)}
        if not use_credit:
            paid_at = ts + timedelta(minutes=self.rng.randint(1, 30))
            out["payments"].append({
                **payment, "method": self.rng.choice(["pix", "pix", "card", "boleto"]),
                "terms_days": 0, "due_date": day.isoformat(), "status": "paid",
                "paid_at": paid_at.isoformat(timespec="seconds"),
                "updated_at": paid_at.isoformat(timespec="seconds")})
            return
        terms = self.rng.choice([14, 28, 28, 45])
        due = day + timedelta(days=terms)
        payment |= {"method": "credit", "terms_days": terms, "due_date": due.isoformat()}
        out["payments"].append({**payment, "status": "open", "paid_at": None,
                                "updated_at": ts.isoformat(timespec="seconds")})
        if r.b_payer == "good":
            paid = due - timedelta(days=self.rng.randint(0, min(5, terms - 1)))
        elif r.b_payer == "late":
            paid = due + timedelta(days=self.rng.randint(1, 45))
        else:
            paid = None if self.rng.random() < 0.55 else due + timedelta(
                days=self.rng.randint(46, 150))
        r.open_credit.append((due, paid))
        if paid is not None:
            paid_at = datetime.combine(paid, time(self.rng.randint(8, 20),
                                                  self.rng.randint(0, 59)))
            self.later_payments[paid].append({
                **payment, "status": "paid", "paid_at": paid_at.isoformat(timespec="seconds"),
                "updated_at": paid_at.isoformat(timespec="seconds")})

    # --- main loop -----------------------------------------------------------------------

    def emit(self, entity: str, rows: list[dict], day: date | None = None) -> None:
        self.counts[entity] += len(rows)
        self.writer.write(entity, rows, day)

    def simulate_day(self, day: date, emit: bool) -> None:
        self.start_of_day_stock(day)
        weights = self.product_weights(day)
        promos_today = sorted({p.product_id for p in self.promotions
                               if p.start_date <= day <= p.end_date})
        out: dict[str, list[dict]] = defaultdict(list)
        demand: dict[tuple, int] = {}
        for r in self.retailers:
            kind = self.wants_to_order(r, day, promos_today)
            if kind:
                self.create_order(r, day, kind, weights, promos_today, demand, emit, out)
        self.end_of_day_stock(day, demand, emit)
        if not emit:
            return
        out["deliveries"] += self.later_deliveries.pop(day, [])
        out["payments"] += self.later_payments.pop(day, [])
        for entity in ("orders", "order_items", "fulfillment_events", "deliveries",
                       "payments"):
            factor = 0.0 if entity == "fulfillment_events" else 1.0
            self.emit(entity, self.dirt.duplicate(out[entity], factor), day)

    def write_master_data(self) -> None:
        self.emit("distribution_centers", [dc.export() for dc in self.dcs.values()])
        self.emit("suppliers", [s.export() for s in self.suppliers])
        self.emit("products", [p.export() for p in self.products])
        self.emit("promotions", [p.export() for p in self.promotions])
        retailers = []
        for r in self.retailers:
            row = r.export()
            row["state"] = self.dirt.state(row["state"])
            retailers.append(self.dirt.blank(row, ("cnpj",)))
        self.emit("retailers", self.dirt.duplicate(retailers))

    def run(self, progress: bool = True) -> dict[str, int]:
        day = self.cfg.start - timedelta(days=self.cfg.warmup_days)
        while day <= self.cfg.end:
            emit = day >= self.cfg.start
            self.simulate_day(day, emit)
            if progress and emit and day.day == 1:
                print(f"{day:%Y-%m}: {self.counts['orders']:,} orders so far",
                      file=sys.stderr)
            day += timedelta(days=1)
        self.write_master_data()
        return dict(self.counts)
