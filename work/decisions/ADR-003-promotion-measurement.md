# ADR-003: Measure each promotion against the four nearest same-weekday ordinary days, attribute sales by promotion code, and keep the open business rules visible as columns

- **Status:** Accepted (2026-12-16, by the decision owner) **as the measurement approach and documented method only**: the baseline of four comparable ordinary days, the attribution mechanics, and keeping every alternative visible as columns. Built and run on the full history (74 promotions).
  - **The business rules inside it are NOT approved.** Q13 (which statuses count as revenue), Q16 (what counts as promotion sales) and Q17 (whole category or hero product only) remain **unresolved working assumptions that need their business owners' confirmation** (Finance and Nana; Nana; Marketing).
  - The choice of comparable days is also still an open question for Nana.
  - If an owner decides differently, the method stays the same and the headline query changes. The table already holds the alternatives in separate columns.
- **Date:** 2026-12-14
- **Decision owner:** the data engineer (me) for how the measurement is built. The business rules inside it are **working assumptions, not confirmed**:
  - Q13: which statuses count as revenue (Finance defines it, Nana decides);
  - Q16: what counts as promotion sales (Nana);
  - Q17: whole category or hero product only (Marketing).

  See the open business decisions listed in `data_findings.md` ("Could not verify"). "Comparable ordinary days" is also an open question for Nana, not yet answered.

## Context

Nana must set next quarter's promotion budget. Marketing says flash sales pay for themselves; Finance says the discounts cost more than they bring in. The brief asks, for every promotion, for "views, cart adds, purchases, orders and revenue net of discount inside its window, compared with the same window on comparable ordinary days, so the lift is visible, not assumed".

What the data forces (dev scale, cohort_1, measured on `lake.kk` on 2026-12-14):

- **Two promotion shapes:** 74 promotions. 72 are two-hour flash sales on one category (4 categories, 10–40 % off). 2 are Black Fridays (whole store, 24 hours, 20 %). The baseline must therefore use the same hours and the same scope.
- **Growth:** orders per day rise from about 54 (October 2024) to about 98 (September 2026). A baseline taken only from earlier weeks is biased low and overstates lift.
- **Edges of the data:** orders start on 2024-10-01. The outline's candidate rule ("4 previous same weekdays, no promotion days") gives FS2410A and FS2410B **no baseline day at all**, and 26 promotions fewer than 4.
- **Codes:** 6,427 order lines carry a code. 6,204 carry a calendar promotion's code, all inside their own window and scope. 223 carry `FREEGIFT`, which is not in the calendar and has zero discount.
- **Uncoded sales in windows:** 1,081 in-scope lines in the windows carry no code (net 1,383,144.96).
- **No margin data:** product cost is not in the data, so profit cannot be computed.

## Decision

- **Table:** a new stage, `promotion_performance`, builds one row per promotion. It runs last in `--stage all`, and the whole table is replaced in one commit.
- **Funnel and sales:** each row has the funnel (views, add-to-carts, purchases) and the sales inside the window. The baseline is the average of the **4 nearest same-weekday ordinary days**:
  - searched alternately 1..8 weeks before and after the promotion;
  - same clock hours, same scope;
  - promotion days, days outside the order data and 12–13 July 2025 (the storefront migration cut-over: no order lines at all and almost no clickstream, consistent with the shop not trading; see `data_findings.md`, "Looked wrong") are excluded.
- **Lift:** shown only when exactly four baseline days exist. The baseline dates are stored on every row.
- **Attribution (Q16):** promotion sales = lines carrying the promotion's code in its window. Revenue is net of the Finance-corrected discount.
- **Business rules as columns:** the headlines follow the working assumptions: delivered lines (Q13), coded lines (Q16), the whole category (Q17). The alternatives are separate columns: pending, cancelled and returned net; in-scope uncoded net; hero-product net. The rule text is stored on every row and in the run log, labelled "WORKING ASSUMPTION".
- **No profit:** revenue lift and discount cost are separate columns. No profit figure is computed: there is no product cost data.
- **Break-even margin (added 2026-12-20).** Extra sales above the discount is not the test of whether a sale pays:
  only the margin on the extra sales is kept. With `m` the margin on the normal price, `D` the discount given and
  `S` the extra delivered sales after discount, the sale pays when `m × (S + D) > D`, so the break-even margin is
  `D / (S + D)`. `D` and `S` are both counted on delivered orders. By discount level (`evidence/task96_output.txt` §31):
  10 % off → 9 %, 15 % → 13 %, 20 % → 18 %, 25 % → 23 %, 30 % → 27 %, 40 % → 34 %; all 72 → 20 %. The promotion table's
  `promo_discount_ghs` counts every order, including cancelled and returned ones, so it must not be used for this.
  (Figures recorded in §23 did use it, and were 1 to 8 points higher.) Rough, because the ordinary days are taken as
  undiscounted and every extra sale is taken as new. Sales moved from other days would raise the margin needed.
- **Moved sales, checked (2026-12-20, `evidence/task96_output.txt` §28, margins redone in §31; script `experiments/moved_sales.py`).** For each of the 72 flash sales, delivered
  category sales for the rest of the day and the next 7 days were compared with matching days 2 to 4 weeks away, and the
  noise was measured by repeating this on 2,000 sets of fake sale dates.
  - **All sales:** about 1 % of the extra sales moved (95 % range −19 % to +21 %). Break-even stays 20 %; 24 % at the top
    of the range.
  - **10 % to 30 % off:** no sign (estimates from −11 % to +4 %; ranges are wide).
  - **40 % off:** 37 % moved (all kept orders: 61 %), which would raise break-even from 34 % to 45 % (56 %). Both ranges
    include zero and this is one of several levels tested, so it is a hint, not a proven effect. It also rests on few sales:
    8 of the 13 show any move, and without the largest two the share falls from 38 % to 13 % (kept: 61 % to 19 %).
  - **Limits:** one week only, so longer stock-ups and switching between categories are not seen; past dates, not a
    controlled test. Only a test that withholds a sale from some customers or cities would settle it.

## Alternatives considered

### Alternative A: Baseline from the 4 previous same weekdays only (the outline's candidate)

- **How it would work:** take the 4 weeks before each promotion, skipping promotion days.
- **Why it is attractive:** simple to explain; it uses only the past, like a forecast would.
- **Why rejected:** measured on this data, 2 promotions get no baseline and 26 fewer than 4. Steady growth biases every baseline low, which flatters Marketing's case.

### Alternative B: Every ordinary day of the month, same hours

- **How it would work:** average the same two hours over all non-promotion days of that month.
- **Why it is attractive:** more days, so less noise.
- **Why rejected:** it mixes weekdays. Weekday patterns are part of what the comparison must hold constant.

### Alternative C: A forecast model (for example seasonal regression)

- **How it would work:** predict "no-promotion" sales per window and compare.
- **Why it is attractive:** it can use trend and seasonality explicitly.
- **Why rejected:** it can't be explained to Nana in a memo, and it is more than the brief asks. Its error is hard to state for 74 windows.

### Alternative D: Attribute every in-scope sale in the window to the promotion

- **How it would work:** promotion sales = everything sold in the category during the window.
- **Why it is attractive:** it is like-for-like with the baseline (ordinary days have no codes).
- **Why rejected as the headline:** it counts shoppers who didn't use the offer (1,383,144.96 net, none discounted). It is kept as `window_net_ghs`, and the lift itself uses it, because the lift compares like with like.

### Alternative E: Hero product only (Q17)

- **How it would work:** measure only the advertised hero product.
- **Why rejected as the headline:** it would drop 55 % of coded promotion sales (non-hero 4,145,098.28 of 7,595,703.67). It is kept as `promo_net_hero_ghs`.

### Alternative F: Port Adwoa's Pandas script

- **Why rejected:** read, not run. On this history it would:
  - count event names that no longer exist after July 2025 (F-04);
  - double-count November 2025 (F-02) and the re-sent clickstream (F-03);
  - use the shifted app clock (F-08) and uncorrected discounts (F-09);
  - have no baseline at all.

## Consequences

- **What this buys (tested on the development copy; `evidence/task71_output.txt`; full-scale figures are in `data_findings.md` and `runtime_report.md`):**
  - **Full baselines:** all 74 promotions get 4 baseline days (72 with days on both sides; FS2410A and FS2410B from later days only; the furthest day is 35 days away).
  - **Totals tie out:** promotion net 7,595,703.67 equals the attributed order lines. The status columns sum to it, and hero + non-hero = coded.
  - **New equations:** 74 = 74, and 6,427 = 6,204 + 0 + 223.
  - **Independent recomputation:** FS2410A, FS2603A and BLACKFRI25 match on all 26 compared figures.
  - **Bad inputs stop the run:** an overlapping promotion and an unknown code each stop with exit 11 before the table is written.
  - **Business rules can change without a rebuild:** a different answer to Q13, Q16 or Q17 is a different column choice in Adwoa's query.
- **What this costs:**
  - **Run time:** 17.5 s of the 313 s dev rebuild (V2).
  - **Table width:** 53 columns.
  - **Noisy percentages:** four days per baseline is little data. The two-hour category windows have small baselines (median 1,402.42 GHS), so percentage lifts are huge and unstable (median +1,828 %). The absolute lift is the figure to read.
- **What it costs the client if I am wrong:**
  - **Q13:** if "revenue" should include pending orders, the delivered headline understates promotions. Black Friday 2024 is the extreme case. 177 of its 251 lines that day are still `pending` (401,601.77 net). This matches F-12: November 2024 was exported on 2024-12-02, three days after the sale, and was never re-exported. November 2025 was re-exported, so BLACKFRI25 has no pending lines. Black Friday 2024's delivered lift (development copy) is −25,444.16 (−22.95 %), against +280,163.86 (+132.67 %) for all statuses; at full scale it is −54.64 % against +45.93 % (`data_findings.md` F-12).
  - **Q16 or Q17:** if either goes the other way, the headline changes by the uncoded or non-hero amounts above. The columns already hold both.
  - **Profit:** "lift above the discount cost" is not profit. Without product cost, the memo must say the profitability question is unanswered.
- **What would make me revisit this:**
  - overlapping promotions (the stage stops today);
  - promotions longer than a day or crossing midnight (it stops);
  - Nana's decision on what counts as a comparable ordinary day;
  - product cost data arriving;
  - Finance answering Q13 for `pending` lines whose final status was never exported (F-12).

## What this survives

- **Re-runs:** a re-run, and the stage run alone (both identical, V6).
- **Changes upstream:** a Finance correction or a clock-rule change. The stage reads the corrected curated tables, and re-running it picks up the change.
- **A different answer to Q13, Q16 or Q17:** no rebuild needed.
- **A new promotion in the calendar:** it gets its own row and baseline, provided it doesn't overlap another.
- **Month reprocessing:** a month run recomputes the promotions whose windows or baseline days touch that month and updates them with `MERGE`; the others are recomputed and proved identical to the stored rows before writing (ADR-002 C-2). The inputs are read at each table's *current* snapshot, so a rolled-back input is never used (fixed 2026-12-16; `evidence/task96_output.txt` T4). For example, a February 2026 month run on the development copy updated 4 promotions, and "the other 70 recomputed and identical to the stored rows" (`evidence/task94_output.txt` §5).
