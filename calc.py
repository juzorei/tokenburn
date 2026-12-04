#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
calc.py — экономика слива квоты в Lucky Wheel / Blind Box.

Модель:
  spins = quota_spent / 500                      (1 спин за каждые 500 квоты)
  wheel EV = sum(p_i * prize_i)  по секторам
  blind boxes = spins * 0.05                      (5% на каждый спин, независимо)
  box EV    = sum(p_j * prize_j)  по пулу Blind Box
  return    = wheel_total + boxes_expected * box_EV

Вероятности секторов колеса в UI не показаны (outcome server-side),
поэтому они вынесены в аргумент --wheel. Дефолт — консервативная оценка
по видимым размерам секторов. Для «равных секторов» задай
--wheel 1000:1,direct:1,none:1,20:1,50:1,100:1
"""

import argparse

# Пул Blind Box — вероятности явно указаны в UI.
BOX_POOL = [
    # (name, prize, prob)
    ("100 Balance", 100, 0.30),
    ("200 Balance", 200, 0.25),
    ("500 Balance", 500, 0.15),
    ("1000 Balance", 1000, 0.06),
    ("3000 Balance", 3000, 0.01),
    ("200 Dedicated", 200, 0.12),
    ("500 Dedicated", 500, 0.08),
    ("1500 Dedicated", 1500, 0.03),
]

# Сектора колеса (name, quota_prize, prob). direct = «直建次数+1», prize 0 (не quota).
DEFAULT_WHEEL = [
    ("1000", 1000, 0.05),
    ("direct+1", 0, 0.05),
    ("none", 0, 0.30),
    ("20", 20, 0.25),
    ("50", 50, 0.20),
    ("100", 100, 0.15),
]

SPIN_COST = 500
BOX_CHANCE = 0.05


def parse_wheel(spec):
    if not spec:
        return DEFAULT_WHEEL
    out, total = [], 0.0
    for part in spec.split(","):
        name, prize, prob = part.split(":")
        prize, prob = float(prize), float(prob)
        out.append((name, prize, prob))
        total += prob
    if abs(total - 1.0) > 1e-6:
        # нормируем, если задали «веса» а не вероятности
        out = [(n, p, w / total) for n, p, w in out]
    return out


def calc(quota, wheel):
    spins = quota / SPIN_COST
    wheel_ev = sum(p * prize for _, prize, p in wheel)
    wheel_total = spins * wheel_ev
    general_prize = sum(p for n, _, p in wheel if n not in ("none",))  # any non-empty sector

    boxes_expected = spins * BOX_CHANCE
    p_at_least_one = 1 - (1 - BOX_CHANCE) ** max(0, int(spins))

    box_quota_ev = sum(pr * pb for name, pr, pb in BOX_POOL if "Dedicated" not in name)
    box_ded_ev = sum(pr * pb for name, pr, pb in BOX_POOL if "Dedicated" in name)
    box_total_quota = boxes_expected * box_quota_ev
    box_total_ded = boxes_expected * box_ded_ev

    return {
        "quota_spent": quota,
        "spins": spins,
        "wheel_ev_per_spin": wheel_ev,
        "wheel_total_quota": wheel_total,
        "chance_win_something_per_spin": general_prize,
        "direct_plus_expected": spins * next((p for n, _, p in wheel if n.startswith("direct")), 0),
        "boxes_expected": boxes_expected,
        "p_at_least_one_box": p_at_least_one,
        "box_ev_quota": box_quota_ev,
        "box_ev_dedicated": box_ded_ev,
        "box_total_quota": box_total_quota,
        "box_total_dedicated": box_total_ded,
        "return_quota": wheel_total + box_total_quota,
        "return_pct": (wheel_total + box_total_quota) / quota * 100 if quota else 0,
        "return_dedicated": box_total_ded,
    }


def main():
    ap = argparse.ArgumentParser(description="Lucky Wheel / Blind Box EV на слитую квоту")
    ap.add_argument("--quota", type=float, default=15000, help="сколько квоты слить (=$ баланса)")
    ap.add_argument("--wheel", default=None,
                    help="переопределить сектора: name:prize:prob,... (вероятности или веса)")
    a = ap.parse_args()
    r = calc(a.quota, parse_wheel(a.wheel))

    print("=" * 60)
    print(f"КВОТА К СЛИВУ: {r['quota_spent']:,.0f}  (~${r['quota_spent']:,.0f} баланса)")
    print(f"Спинов получено: {r['spins']:.0f}   (1 за каждые {SPIN_COST} квоты)")
    print("-" * 60)
    print(f"КОЛЕСО")
    print(f"  EV на спин:            {r['wheel_ev_per_spin']:.1f} quota")
    print(f"  Сектор 'что-то' шанс:  {r['chance_win_something_per_spin']*100:.0f}% на спин")
    print(f"  Всего колесо (EV):     {r['wheel_total_quota']:,.0f} quota")
    print(f"  '直建次数+1' ожидаемо:  {r['direct_plus_expected']:.1f} шт")
    print("-" * 60)
    print(f"BLIND BOX (5% на спин)")
    print(f"  Ожидаемо боксов:       {r['boxes_expected']:.2f}")
    print(f"  Шанс хотя бы 1 бокс:   {r['p_at_least_one_box']*100:.1f}%")
    print(f"  EV пула (Balance):     {r['box_ev_quota']:.0f} quota за бокс")
    print(f"  EV пула (Dedicated):   {r['box_ev_dedicated']:.0f} dedicated за бокс")
    print(f"  Всего от боксов:       {r['box_total_quota']:,.0f} quota + {r['box_total_dedicated']:,.0f} dedicated")
    print("=" * 60)
    print(f"ИТОГО ВОЗВРАТ (quota):   {r['return_quota']:,.0f}  ({r['return_pct']:.1f}% от слитого)")
    print(f"ИТОГО Dedicated:         {r['return_dedicated']:,.0f}")
    print(f"ЧИСТАЯ ПОТЕРЯ quota:     {r['quota_spent']-r['return_quota']:,.0f}")
    print("=" * 60)


if __name__ == "__main__":
    main()
