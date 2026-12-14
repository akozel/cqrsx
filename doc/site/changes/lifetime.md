---
aside: false
pageClass: wide
---

# Lifetime before change

Before a part changes, one question decides how: **how long does it live?** A release replaces the code. What
the code wrote lives on, and its **lifetime** says what the next release owes it.

<Lifetimes />

## What release 1 left

The database of the box office holds three of the four lifetimes when release 2 starts. Nothing of one call is
stored.

<ReleaseLeft />

## Four steps

Nothing is migrated: no script rewrites the database for a release. Whatever is stored changes in four steps:

1. **Find** what is stored of the part, and for how long.
2. **Add** the new shape beside the old one, with a sample of the old shape in the tests.
3. **Release**: stop the old code and start the new. The engine does not start over what the new code cannot
   read.
4. **Remove** the old shape in a later release, when nothing holds it any more. An old version of an event never
   leaves.

One rule the engine cannot check: **a new meaning gets a new name**. The price in cents is `price_cents`, never
`price` in another unit: stored JSON of one shape cannot say which meaning it holds.

Every chapter of this part answers the same questions for its part: what stays after a release, which changes
are free, what the change looks like in code, and when the old shape leaves.
