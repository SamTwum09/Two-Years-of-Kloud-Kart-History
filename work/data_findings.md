# Data findings — Kloud Kart

> **Full history (`cohort_1`, scale 1.0, generated 2026-12-15): 9,257 raw files, 113,236,843 rows.** Every count below was measured on the full history on 2026-12-16, read-only, from the verified full build `r20261216T022519Z-055be7` and the month run `r20261216T052549Z-246045` (`work/evidence/task93_output.txt`, Step M section).
>
> Problems were first **detected** on a 2 % development sample, and the codes in brackets (O1c, Y15, …) point to that profiling (`work/evidence/profile_dev_output.txt`, `profile_reference_dev_output.txt`, `review_decisions_dev_output.txt`). The raw files were re-verified unchanged after every profiling round (`raw_history_sha256.txt`).
>
> The handling described is **built and tested** unless it says otherwise. Rules that depend on a business decision are marked **working assumption**; the open questions are at the end. Findings are ordered by danger to Nana's promotion numbers.

## Summary

Kloud Kart's exports cover October 2024 to September 2026: 107.9 M clickstream rows, 5.3 M order-export lines, 1,200 products, 74 promotions and 1,891 Finance corrections. Most problems come from **two system changes** and **two re-deliveries**. Each one, left alone, would distort the promotion numbers:

| # | Problem | What it does to Nana's numbers if uncaught |
|---|---|---|
| F-02 | November 2025 orders exported twice (220,811 lines) | November revenue doubles; the history overstated by 275.7 M GHS (+4.3 %) |
| F-08 | App order clock one hour fast, March 2025 – April 2026 (724,621 orders) | 36,406 promotion lines appear *after* their flash sale ended; 632 orders land in the wrong month |
| F-12 | Order status frozen at export day; only November 2025 refreshed | 11 % of order value is still "pending"; Black Friday 2024 shows −55 % instead of +46 % |
| F-01 | Clickstream prices switch from cedis to pesewas in July 2025 | post-switch prices 100 times too high |
| F-04 | Event names change in July 2025 | no views or cart adds counted after July 2025 |
| F-09 / F-10 | One flash sale's app orders recorded with no discount; Finance's list has duplicates and unmatchable refunds | FS2603A sales overstated by 347,582.51 GHS; duplicates would double-apply 230.00 GHS |
| F-05 | Customer ids change format | 256,905 customers counted twice |
| F-03 | One clickstream file re-sent (429,495 events) | the funnel for 9–12 February 2026 is inflated |
| F-06, F-07 | No timezone on old events; thousands of tiny files | no effect if handled; slow reads |

**Clean:** products and promotions (unique keys, no gaps, no overlapping promotions; every product referenced by orders and events exists).

**Looked wrong but isn't:** gift lines at zero price, products "sold before launch", discounts a cent below the percentage, the December peak, and the 12–13 July 2025 gap.

## Reconciliation

Every raw row is accounted for. These are the equations the pipeline itself writes to `reconciliation_log` on every run, all **balanced** in the verified full build:

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Raw clickstream rows (both layouts, all 26 months) | 107,923,388 | | measured by the pipeline; matches an independent count |
| − exact duplicate events (F-03) | 107,493,893 in `events` | −429,495 | `duplicate_event_identical`: all from the one re-sent file; kept in `rejected_rows` |
| − missing required field / unconvertible price | 107,493,893 | 0 | `null_required_field`, `price_unconvertible`: none found |
| Raw order-export lines (25 exports) | 5,310,290 | | measured by the pipeline |
| − unparseable customer id / missing required field | 5,310,290 in `order_line_exports` | 0 | `customer_id_unparseable`, `null_required_field`: none found; every export copy kept |
| − copies superseded by the later re-export (F-02) | 5,089,479 in `order_lines` | −220,811 | November 2025 re-sent on 2026-01-05; the latest copy wins; the superseded copies stay in `order_line_exports` |
| Raw Finance corrections | 1,891 | | measured; all in `correction_list` |
| − exact duplicate rows (F-10) | 1,889 | −2 | `duplicate_correction_identical`: identical repeat, not applied |
| − corrections matching no order line (F-10) | 1,884 applied | −5 | `correction_no_matching_order_line`: "customer complaint refund", 8-digit order ids; quarantined, never applied |
| Raw products / promotions | 1,200 / 74 | 0 | no duplicates, no unparseable values; all curated |
| Promotions → `promotion_performance` | 74 | 0 | one row per calendar promotion |
| Promotion-coded order lines | 325,297 | | lines carrying any promo code |
| − code not in the promotion calendar | 314,524 attributed | −10,773 | `FREEGIFT` gift lines (see "Looked wrong") |
| − outside the promotion's window or category | 314,524 | 0 | none, on the corrected order time (F-08) |

Also balanced:
- clickstream per month, for all 26 months (raw = events + rejects, checked against an independent count);
- in the single-month run for December 2025: 6,785,351 events, 321,352 order lines.

## Findings, ranked by risk

### F-02: November 2025 order export re-sent on 2026-01-05 — Severity: High

- **What it is:** the `export_date=2026-01-05` file repeats all **220,811** lines of the 2025-12-02 export (November's orders). Only `exported_at` and, on 31,012 lines, `status` differ.
- **How I detected it:** I checked which exports each order line appears in, then compared the copies column by column (O4c–O4g, F7). At full scale, the status changes are:
  - pending → delivered: 28,123;
  - pending → cancelled: 1,751;
  - pending → returned: 1,138;
  - none backwards.
- **Scale:** one file; 220,811 repeated order lines (all of November 2025), 31,012 of them with a changed status.
- **Effect on the client's number:** loading both copies doubles November 2025 and overstates the whole history's net order value by **275,704,413.43 GHS** (6,634,943,758.11 against 6,359,239,344.68, +4.3 %). Keeping the *old* copy instead would count 2,889 later-cancelled or returned lines as sales.
- **What I did about it:** for each line `(order_id, line_no)`, the latest `exported_at` wins in `order_lines`; every copy is kept in `order_line_exports`; the status change is kept (`status_first_exported`, `export_copies`). Reconciled: 5,310,290 = 5,089,479 + 220,811.
- **Working assumption (Q9):** "latest export wins".
- **Residual risk:** the cause is inferred; it looks like a status refresh.

### F-08: App order timestamps one hour ahead, March 2025 – April 2026 — Severity: High

- **What it is:** for every app order from 2025-03-01 to 2026-04-30, `order_ts` is **+61 minutes** after the clickstream `purchase` event for the same order. In every other month, and for web and WhatsApp orders in all months, the gap is +1 minute (Y15–Y17).
- **Scale:**
  - **1,274,179 lines in 724,621 orders:** 58.2 % of all 1,244,873 app orders;
  - **1,100 lines in 632 orders** (830,633.79 GHS) belong to the previous month once corrected.
- **How I detected it:**
  1. Promo-coded lines falling *after* their 2-hour window, all within 60 minutes of the end, all on the app (M12, M13, Y4).
  2. App orders thin in a sale's first hour and spilling an hour past its end, while web orders are even (Y11).
  3. The order-vs-event comparison confirms it to the minute.
  4. Shifting *all* coded lines doesn't help, so the windows themselves are read correctly as UTC (Y6).
- **Validation (T1–T17):**
  - It is the same purchase: same customer, same products, one event per line.
  - The offset is exactly one hour: after removing 3,600 s, the residual delay matches every unaffected channel.
  - It doesn't follow daylight saving, so a UK or EU clock is ruled out.
  - Every app version is affected inside the period and none outside it.
  - Kloud Kart's own monthly exports filed the 00:xx lines of the 1st in the *previous* month, which confirms the corrected time.
- **Effect on the client's number:**
  - on the recorded time, **36,406 coded lines** (314,524 − 278,118) fall outside their promotion;
  - on the corrected time, **all 314,524** fall inside;
  - month totals shift by the 1,100 lines above;
  - app evenings look busier than they were.
- **What I did about it:** the raw `order_ts` is kept; `order_ts_utc` holds the corrected time, with the flag `clock_corrected`, for app lines in [2025-03-01, 2026-05-01). The setting is recorded on each snapshot, and `--clock-correction off` is available.
- **Boundary (full history only):** 118 app lines are stamped 2026-05-01 00:00–00:59. Kloud Kart filed **76** in April's export and **42** in May's, and the two groups can't be told apart by time. Rule applied (decision by the decision owner; `evidence/task92_output.txt`): follow Kloud Kart's own filing, so the 76 are corrected to 30 April and the 42 kept. The start boundary is clean.
- **Working assumption (Q14):** apply the correction.
- **Residual risk:** the cause is unconfirmed (a fixed UTC+1 clock fits). The correction assumes the clickstream clock is right; web orders and the export filing agree with it.

### F-12: Order status is a snapshot taken at export time — Severity: High (for the headline number)

- **What it is:**
  - Each monthly export records status *as of the export day*, and only November 2025 was ever refreshed (F-02).
  - Every `pending` line was at most **6 days** old when exported (median 4).
  - No status ever moved backwards.
  - 119,342 orders contain lines with different statuses.
- **How I detected it:** I compared each line's status with its order and export dates, and across the export copies of November 2025 (F-02). The results are the facts above: pending lines are recent at export time, only the refreshed month has none, and statuses only move forward.
- **Scale:** net value after Finance's corrections, 6,358,891,762.17 GHS in total:

  | Status | Lines | Net GHS | Share |
  |---|---|---|---|
  | delivered | 4,104,608 | 5,123,983,770.54 | 80.6 % |
  | pending | 554,092 | 698,419,786.24 | 11.0 % |
  | cancelled | 272,342 | 350,866,649.98 | 5.5 % |
  | returned | 158,437 | 185,621,555.41 | 2.9 % |

  - "Delivered only" and "everything ordered" differ by 19.4 % of all value.
  - November 2025, the refreshed month, has **no** pending lines.
- **Effect on the client's number (Black Friday 2024):** It fell on 29 November, was exported on 2 December and never refreshed. **9,217 of that day's 13,104 lines (10.4 M GHS, 70 %) are still pending.** On the delivered-only headline its lift is **−54.64 %**; on all statuses it is **+45.93 %**. Black Friday 2025 sits in the refreshed month: +63.97 % delivered.
- **What I did about it:** status is kept per line, with the status history from every export copy. `promotion_performance` keeps every status in its own column, so the revenue rule changes a query, not the table.
- **Working assumption (Q13):** headline = delivered lines.
- **Residual risk:** 11 % of order value has an unknown final outcome everywhere except November 2025.

### F-01: Clickstream prices switched from cedis to pesewas — Severity: High

- **What it is:** the old layout (`year=/month=`, events to 2025-07-12) has `price_ghs` (double). The new layout (`ingest_date=`, from 2025-07-13) has `price_pesewas` (integer). 1 GHS = 100 pesewas.
- **How I detected it:** the median ratio of event price to catalogue list price is 1.0 in the old layout and 100.0 in the new one (O1c/O1d).
- **Scale:** 67,641,369 priced new-layout events.
- **Effect on the client's number:** adding the raw columns together inflates post-switch values **100-fold**.
- **What I did about it:** one `price_ghs` decimal column, using `price_pesewas / 100` for the new layout; each layout is read with its own explicit schema; the raw value and unit are kept (`price_raw`, `price_raw_unit`).
- **Verified at full scale:** the median ratio to list price is **1.0 in every one of the 26 months**, in both layouts (33,128,007 + 67,641,369 priced events). So the unit change happens exactly at the layout change, which resolves the earlier residual risk.
- **Residual risk:** low. The conversion is checked against the catalogue in every month.

### F-04: Event-type names changed with the new storefront — Severity: High

- **What it is:** `page_view` → `view` and `cart_add` → `add_to_cart`; `purchase`, `search` and `wishlist` are unchanged (F4).
- **How I detected it:** I listed the distinct `event_type` values in each layout and compared them (F4).
- **Scale:** 35,338,244 old-layout rows, including 26,462,803 `page_view` and 3,610,649 `cart_add`.
- **Effect on the client's number:** a funnel filtered on `view` shows no views before July 2025. Adwoa's current script, which filters on the old names, misses every view and cart add after it.
- **What I did about it:** an explicit mapping, with the raw name kept in `event_type_raw`; an unmapped type stops the job. Funnels before and after July 2025 are therefore comparable.
- **Residual risk:** low.

### F-09: App orders in one flash sale recorded with no discount — Severity: Medium

- **What it is:** **1,884 app lines** with promo code `FS2603A` (25 % off, Fashion, 17 March 2026) have `discount_ghs = 0` (gross 1,390,310.15 GHS). Web and WhatsApp lines of the same sale were discounted. **No other promotion or channel has a single zero-discount coded line** (measured at full scale).
- **How I detected it:** I compared the recorded discount with `gross × discount %` (Y10, M15, M19).
- **Scale:** 1,884 order lines in one promotion and one channel, gross 1,390,310.15 GHS.
- **Effect on the client's number:** without corrections, FS2603A sales are overstated by **347,582.51 GHS** across all orders (307,125.81 on delivered orders):
  - 307,125.81 on 1,693 delivered or pending lines;
  - 40,456.70 on 191 cancelled or returned lines.
- **What I did about it:** Finance's list covers **all 1,884**. They are applied by one `MERGE` after the uncorrected version is tagged, so time travel shows the before and after. Checked at full scale on `lake.kk` (`evidence/task96_output.txt` §11): the tagged and current versions differ in exactly these 1,884 lines, net 347,582.51 lower.
- **Residual risk:** low. Coverage is complete.

### F-10: Finance corrections: duplicates and unmatched refunds — Severity: Medium

- **What it is:** 1,891 rows, all raised on 2026-09-18, all parseable.
  - 1,886 rows ("promo discount not recorded on app orders") match **1,884** order lines. Two rows are identical repeats.
  - 5 rows ("customer complaint refund", 1,136.00 GHS in total) reference `KK-91950602` … `KK-97820888`. Real order numbers have 7 digits; these have 8, and nothing matches (C5–C8b).
- **How I detected it:** I matched every correction row to an order line, and checked it for repeats, value ranges and the order-id format (C5–C8b).
- **Scale:** 1,891 rows: 1,884 applied, 2 identical repeats, 5 unmatched (1,136.00 GHS).
- **Checks passed:**
  - no negative values;
  - no correction above the line's gross;
  - every matched correction increases the discount.
- **Effect on the client's number:**
  - summing the corrections instead of "setting" them would double-apply 230.00 GHS;
  - treating the refunds as discounts would change their meaning.
- **What I did about it:**
  - corrections are "set the discount to X", so duplicates are harmless;
  - identical duplicates are flagged (2);
  - a conflicting duplicate or a value above gross stops the run before writing;
  - unmatched rows are quarantined, reason `correction_no_matching_order_line` (5, never applied);
  - reconciled: 1,891 = 1,884 + 2 + 5.
- **Working assumption (Q15):** the refund rows stay quarantined and are reported separately.
- **Residual risk:** whether the 8-digit ids come from another system or are mistyped can't be answered from the data.

### F-05: Order `customer_id` changed from number to prefixed text — Severity: Medium

- **What it is:** int64 (`100001`) up to the 2025-07-02 export, then text (`C0100001`) from 2025-08-02.
- **How I detected it:** schema and pattern checks; the customers match the clickstream in both eras (O3a–O3h).
- **Scale:** **256,905 customers** appear in both formats.
- **Effect on the client's number:** customer counts double-count them, joins fail, and a plain cast stops the job.
- **What I did about it:** a canonical bigint `customer_id`, with the raw value kept. Unparseable values would go to `rejected_rows` (`customer_id_unparseable`): 0 at full scale. The job stops if a file's format doesn't fit its export date.
- **Residual risk:** "same person" is an inference, though a strong one.

### F-03: Clickstream file re-sent with 429,495 duplicate events — Severity: Medium

- **What it is:** `ingest_date=2026-02-16/part-00001-resend.parquet` re-sends **429,495** events from 9–12 February 2026, all exact copies.
- **How I detected it:** I counted rows per `event_id` and compared the content of repeated ids. Every repeat is an exact copy.
- **Scale:** 429,495 events, 0.4 % of the 107,923,388 raw clickstream rows. Measured at full scale: every rejected duplicate comes from this one file, and all belong to February 2026.
- **Effect on the client's number:** inflates views, cart adds and purchases for those days, including any promotion in them.
- **What I did about it:** deduplicate on `event_id`; same-id rows with different content stop the job. The copies are kept in `rejected_rows`. Single-month reprocessing of February reads ingest folders up to 7 days past the month, so it sees and removes them too.
- **Residual risk:** low.

### F-06: Old clickstream timestamps have no timezone; promotions are in "local" time — Severity: Low

- **What it is:** old `event_ts` is `timestamp_ntz`, new is UTC (O1). Promotion times are text labelled *local* (M7).
- **How I detected it:**
  - the hour-of-day profiles of the two layouts match;
  - reading the windows as UTC fits best (Y6);
  - with corrected app times, all 314,524 coded lines fall inside their window.
- **Scale:** every old-layout event (35,338,244 rows, up to 2025-07-12) and all 74 promotion windows.
- **Effect on the client's number:** none if handled explicitly; Ghana is UTC+0 with no daylight saving. An accidental one-hour shift would misattribute half of every 2-hour flash sale.
- **What I did about it:** explicit parsing; an explicit Africa/Accra → UTC conversion; the session timezone pinned to UTC.
- **Residual risk:** low.

### F-07: Thousands of tiny clickstream files — Severity: Low (data); performance concern

- **What it is:** the new layout arrives as **9,199 files** (median 1,339 rows; 15-minute files at first), the old as 30 monthly files of about 1.5 M rows.
- **How I detected it:** an inventory of the raw folders: files and rows per file, per layout.
- **Scale:** 9,229 clickstream files, 9,199 of them small (raw file metadata, `task93_output.txt` "ADR-005 fact check"; the curated `events` table draws rows from 9,198 of them, because the February 2026 resend file holds only duplicates of earlier rows, F-03).
- **Effect on the client's number:** none on correctness. It slows reading and makes the work uneven (ADR-005).
- **What I did about it:** the curated `events` table holds far fewer, larger files than the raw clickstream: 37 monthly files after the first full build. Since the mid-lab layout change it uses daily files, 732 after the K4 full rebuild (ADR-004). Measured in `runtime_report.md` and ADR-004.
- **Residual risk:** none for the numbers; reading speed only (ADR-005).

### F-11 (handling note): keeping the original and the corrected values side by side

The curated order lines keep:
- `discount_ghs_original` (as exported, never overwritten);
- `discount_ghs` (corrected, or the original);
- `is_corrected`, `corrected_on` and `correction_reason`. The reason column was added mid-lab, without rewriting history.

The corrections are their own table, with a match status. They are applied in one atomic write after a tag, so `VERSION AS OF` shows revenue both ways.

**How the money is calculated:**
- `discount_ghs` is the total discount for the line;
- line net = `quantity × unit_price_ghs − discount_ghs`, to the cent;
- example with a correction, `KK-1039413/3`: 2 × 459.99 = 919.98 gross; original discount 0.00; corrected 230.00 (25 %); net 689.98 GHS.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| **10,773** order lines at 0.00 GHS with promo code `FREEGIFT`, which isn't in the calendar | unknown code, zero price | Every zero-price line is a `FREEGIFT` line and vice versa. They sit beside a normal paid line in the same order (Y1, Y2): gift items adding 0.00 to revenue. Reconciled as "not a calendar promotion". *Their cost isn't in the data.* |
| **403** order lines dated before the product's `launched_on` | products sold before they existed | All 403 are `FREEGIFT` lines at 0.00; **no paid line precedes its launch** (full scale). Plausibly samples of upcoming products. |
| **5,602** coded lines whose discount is 0.01 GHS **below** `gross × %` | looks like a pricing bug | Every one is a half-cent case: 12.30 × 15 % = 1.845, recorded 1.84. The order system rounds half-cents to the even cent ("banker's rounding"). All other 307,038 coded lines match to the cent. Net values come from the recorded discount, so nothing changes. |
| Flash-sale lines on products that aren't the `hero_product_id` | the promotion names one hero product | 153,874 coded lines on 1,197 products in the promoted category got the full discount, alongside 134,826 lines on 48 hero products. The promotion applies to the **category**. *Working assumption Q17.* |
| Black Friday has category `ALL` | not a catalogue category | A deliberate store-wide wildcard: 10,792 (2024) and 15,032 (2025) coded lines across all 4 categories. |
| The 2026-01-02 export has 321,352 lines | about 52 % more than the months around it | December orders: the holiday peak. December 2024 is also high (237,261), and clickstream volume rises in proportion. |
| Almost no clickstream on 12–13 July 2025 | two missing days | 258 and 87 events (session edges around the switch-over) against 233,231 on 11 July. After the clock correction, **no order lines on 12 or 13 July** at all. This is consistent with the shop being closed for the migration cut-over (not confirmed by the business), so the two days are excluded from promotion baselines. |
| 470 events on 1 October 2026 | the history ends in September | Sessions continuing past midnight, up to 00:25. |
| 113 events on 30 September 2024 | the history starts in October | 25 sessions continuing past midnight into 1 October; no order before 2024-10-01. |
| Old-layout folders `year=Y/month=M` hold events from the end of the previous month | the wrong month | Folders are **arrival** months. Events are grouped by their own time, and a month rebuild reads folders M and M+1. |
| New-layout events in `ingest_date` folders up to 3 days after the event | filed under the wrong day | Normal delivery lag. A month rebuild reads the month plus 7 days; an event outside that window stops the run. |
| **6,724,517** events (6.3 %) with no product or category | incomplete events | Every one is a `search`, and every search has no product. Kept; left out of category funnels. |
| Products, promotions: duplicates, blanks, bad dates or prices? | reference data is often messy | None: 1,200 unique products, prices 3.10–9,349.99 GHS; 74 unique promotions, all parseable, no overlapping windows. |

## Could not verify

**Open business decisions, handled as documented working assumptions.** The stakeholders can't be consulted, so each is applied as stated, with its effect shown. Each is listed below with what it affects.
1. **Q13, revenue statuses:** delivered only (F-12). Counting all statuses instead would change Black Friday 2024 from −55 % to +46 %.
2. **Q14, app clock:** corrected (F-08).
3. **Q15, refund rows:** quarantined, never treated as discounts (F-10).
4. **Q9, re-exports:** latest copy wins (F-02).
5. **Q16, attribution:** promotion sales = lines carrying the code in the window (314,524 lines, 393,943,799.56 GHS net, all statuses). Separately, **91,727,696.77 GHS** of in-scope sales inside the windows carry no code, and are shown alongside, never added.
6. **Q17, scope:** the whole category, not only the hero product.

**Data questions still open:**
- Clickstream `purchase` events often show a lower price than the order line (Y8). The event price looks like a displayed price. Revenue comes only from order lines; the reason is unconfirmed.
- `app_version` is empty on 45.2 % of new-layout events (32,641,734 of 72,155,649), and the old layout has no app version.
- Zero-price clickstream events: 17,953 old and 31,435 new. On the order side, zero prices are fully explained by `FREEGIFT`; on the event side they aren't.
- No product cost data. "Profitable" can only mean revenue net of discounts, not margin.

**How revenue and the funnel connect:**
- Revenue comes from order lines only: latest copy, corrected discount, the status rule.
- The clickstream measures the funnel: views → cart → purchase.
- At full scale there are **5,089,479 purchase events for 5,089,479 order lines, and 2,894,210 orders on each side**, so the two sources connect through `order_id`. Event prices are never summed as revenue.
