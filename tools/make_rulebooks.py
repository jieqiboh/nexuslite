#!/usr/bin/env python3
"""Generate the example rulebooks in rulebooks/ (needs openpyxl).

  toy_rules.xlsx      the worked example
  toy_rules_v2.xlsx   one stream row added, one removed (for the diff drill)
  toy_rules_bad.xlsx  rows that must fail validation
"""

import os
import sys

from openpyxl import Workbook

MARKET_HEADER = ["Ticker", "Field", "Topic", "Mode"]
COMPOSER_HEADER = ["Topic", "Formula"]

BASE = [
    ["USSFVF1 TRSO Curncy", "LAST_PRICE", "MKT.USSFVF1", "stream"],
    ["USSFVF2 TRSO Curncy", "LAST_PRICE", "MKT.USSFVF2", "stream"],
    ["USSFVF1 TRSO Curncy", "PX_YEST_CLOSE", "MKT.USSFVF1.YEST", "snapshot"],
]
SPREAD = ["CALC.SPREAD", "{{MKT.USSFVF2}} - {{MKT.USSFVF1}}"]

V2 = [
    BASE[0],
    ["USSFVF3 TRSO Curncy", "LAST_PRICE", "MKT.USSFVF3", "stream"],
    BASE[2],
]
V2_RECIPES = [["CALC.DAYCHG", "{{MKT.USSFVF1}} - {{MKT.USSFVF1.YEST}}"]]

BAD = [
    BASE[0],
    ["USSFVF1 TRSO Curncy", "LAST_PRICE", "MKT.DUP", "stream"],   # streamed twice
    ["USSFVF2 TRSO Curncy", "", "MKT.USSFVF2", "stream"],          # empty field
    ["USSFVF2 TRSO Curncy", "LAST_PRICE", "MKT.X", "weekly"],      # bad mode
]
BAD_RECIPES = [["CALC.BAD", "{{MKT.USSFVF1}} +"], ["CALC.MISSING", "{{NOPE}} * 2"]]


def write(path, market, composer):
    wb = Workbook()
    ws = wb.active
    ws.title = "Market"
    ws.append(MARKET_HEADER)
    for r in market:
        ws.append(r)
    wc = wb.create_sheet("Composer")
    wc.append(COMPOSER_HEADER)
    for r in composer:
        wc.append(r)
    wb.save(path)
    print("wrote", path)


def main(out="rulebooks"):
    os.makedirs(out, exist_ok=True)
    write(os.path.join(out, "toy_rules.xlsx"), BASE, [SPREAD])
    write(os.path.join(out, "toy_rules_v2.xlsx"), V2, V2_RECIPES)
    write(os.path.join(out, "toy_rules_bad.xlsx"), BAD, BAD_RECIPES)


if __name__ == "__main__":
    main(*sys.argv[1:])
