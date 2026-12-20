# Memo to Nana

**From:** Samuel Twum, data engineering

**Date:** 20 December 2026

**Subject:** What two years of promotions did, and what to rely on for the budget

## The short answer

**Plan next quarter's flash sales at 20 % off or less, where your margin on the normal price is above 20 %.**

| Discount | 10 % | 15 % | 20 % | 25 % | 30 % | 40 % |
|---|---|---|---|---|---|---|
| **Pays, on average, if your margin is above** | 9 % | 13 % | 18 % | 23 % | 27 % | 34 % |

Across all 72, **84.0 million cedis** of discount brought **344.6 million** of extra sales (both on delivered orders): worthwhile overall only above a margin of **20 %**.

**Were those sales new, or only bought early?** The week after shows **no sign of moved sales** overall, though up to a fifth could be (20 % would become 24 %). **At 40 % off there is a hint, not proof:** the margin needed could be 45 %, not 34 %, but two of the 13 sales cause most of it.

## What I found

- **Flash sales lift sales** (72 two-hour sales, Oct 2024 – Sep 2026) to **about 18 times** an ordinary day's at those hours. Each cedi of discount brought **10.4 cedis** of extra sales at 10 % off, **2.0** at 40 %.
- **Black Friday 2025 added 7.0 million cedis** of delivered sales, **64 %** above four ordinary Fridays.
- **Black Friday 2024 only looks like a loss:** 70 % of its order lines still await delivery. All orders: **46 % above** ordinary Fridays; delivered only: 55 % below.
- **What Finance's corrections changed:** one sale only (March 2026 Fashion, 25 % off), where 1,884 lines had no discount recorded. On delivered orders its discount rises from 306,360 to **613,486 cedis**, so its sales are **307,126 lower**, and it needs a margin of about 22 % to pay. Two repeated corrections and five unmatched refunds were set aside.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| One trusted, corrected history | Done: every row accounted for | Row-count checks |
| Promotion results | Done: 74 promotions | Promotion table |
| Corrections, before and after | Done: original kept | Written decision note |
| Rebuild a month, or everything | 7–9 and 23–30 min (targets **missed**) | Measurement report |
| Extra: no two updates at once | Done; hand edits not blocked | Improvement note |

## What I recommend

1. **You don't need to pay for a cluster** (several computers working together). One ordinary computer rebuilds two years in 23–30 minutes. Twice the data took 70 minutes (earlier, slower version); three times ran out of memory at the last step, and I have not yet tried a fix.
2. **Replace Adwoa's current report; a bigger laptop won't save it.** It fails beyond three weeks of data.
3. **Get each category's margin from Finance** before fixing the calendar; no flash sale where it is under 9 %. These are past dates, not a controlled test: next quarter, run one sale in some cities and not others.
4. **Agree with Finance what counts as revenue** (delivered only, or all orders): it reverses the Black Friday 2024 answer. A fresh copy of the order records would settle it.

## What I could not stand behind

- **Profit:** no product costs were available. **Recovery after a failed overnight update:** only rehearsed by me so far.
- **Assumed, to confirm:** revenue = delivered orders (you, Finance); a promotion sale uses its code (you); the whole category counts (Marketing).
- **The "ordinary days"** are my method, not yet agreed. **118 phone-app order lines** near 1 May 2026 have uncertain times.
